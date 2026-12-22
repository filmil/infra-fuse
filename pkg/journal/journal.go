// SPDX-License-Identifier: Apache-2.0

// Package journal persists FUSE server node, handle, and dirty-cache tables
// in an append-only, CRC-32C-framed binary log backed by a file (typically a
// Linux memfd held open by a supervisor process).
package journal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sort"

	"github.com/filmil/infra-fuse/third_party/fuse"
)

const (
	journalMagic      = "infjnl01"
	journalHeaderSize = 4096
	journalStartOff   = 8
	maxRecordSize     = 1 << 20 // 1 MiB ceiling; larger values indicate damage.

	compactMinRecords = 1024
	compactFactor     = 4
)

// Record tags.
const (
	recNode       byte = 1
	recForget     byte = 2
	recHandle     byte = 3
	recRelease    byte = 4
	recPath       byte = 5
	recMapped     byte = 6
	recGen        byte = 7
	recDirtyCache byte = 8
	recClearCache byte = 9
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// NodeRecord describes a kernel-referenced FUSE node persisted in the journal.
type NodeRecord struct {
	// Inode is the stable filesystem inode number exposed to the kernel.
	Inode uint64
	// Gen is the FUSE generation number paired with the kernel NodeID.
	Gen uint64
	// Refs is the kernel lookup reference count.
	Refs uint64
	// Mode holds the os.FileMode bits for the node.
	Mode uint32
	// Path is the logical path within the filesystem ("/" or "" for root).
	Path string
	// RemoteID is an optional backend identifier (such as a Drive file ID).
	RemoteID string
	// Mapped reports whether path lookups currently resolve to this node.
	Mapped bool
}

// HandleRecord describes an open FUSE file handle persisted in the journal.
type HandleRecord struct {
	// Node is the kernel NodeID owning the handle.
	Node fuse.NodeID
	// Flags stores the fuse.OpenFlags value used to open the handle.
	Flags uint32
}

// DirtyCacheRecord describes a local cache file holding unuploaded writes
// associated with a FUSE node.
type DirtyCacheRecord struct {
	// Seq is an optional backend version or sequence number for writeback.
	Seq int64
	// Path is the local filesystem path to the dirty cache file.
	Path string
	// RemoteID is the backend object identifier for writeback.
	RemoteID string
	// Meta holds optional opaque daemon-specific metadata (e.g. encryption keys).
	Meta []byte
}

// State is the full in-memory snapshot replayed from a journal.
type State struct {
	// Nodes maps live kernel NodeIDs to their persisted metadata.
	Nodes map[fuse.NodeID]NodeRecord
	// Handles maps live kernel HandleIDs to their persisted metadata.
	Handles map[fuse.HandleID]HandleRecord
	// DirtyCaches maps kernel NodeIDs with unuploaded writes to their cache files.
	DirtyCaches map[fuse.NodeID]DirtyCacheRecord
	// MaxGen is the highest node generation ever recorded in the journal.
	MaxGen uint64
}

// NewState allocates an empty State with initialized maps.
func NewState() State {
	return State{
		Nodes:       make(map[fuse.NodeID]NodeRecord),
		Handles:     make(map[fuse.HandleID]HandleRecord),
		DirtyCaches: make(map[fuse.NodeID]DirtyCacheRecord),
	}
}

// Journal appends FUSE table mutations to a backing file and compacts old
// records with hole punching. Callers must serialize concurrent calls.
type Journal struct {
	f          *os.File
	start, end int64
	records    int
	live       State
	err        error
}

// Open opens or initializes a journal on f. If f is empty, Open writes a fresh
// header and returns an empty State. Otherwise Open replays valid records from
// the live start offset, punches any uncollected prefix hole, truncates any
// damaged tail, and returns the recovered State.
func Open(f *os.File) (*Journal, State, error) {
	if f == nil {
		return nil, State{}, errors.New("journal: nil file")
	}
	j := &Journal{f: f, live: NewState()}
	info, err := f.Stat()
	if err != nil {
		return nil, State{}, err
	}
	if info.Size() == 0 {
		var hdr [journalHeaderSize]byte
		copy(hdr[:], journalMagic)
		binary.LittleEndian.PutUint64(hdr[journalStartOff:], journalHeaderSize)
		if _, err := f.WriteAt(hdr[:], 0); err != nil {
			return nil, State{}, err
		}
		j.start, j.end = journalHeaderSize, journalHeaderSize
		return j, j.copyState(), nil
	}

	var hdr [journalStartOff + 8]byte
	if _, err := f.ReadAt(hdr[:], 0); err != nil {
		return nil, State{}, fmt.Errorf("journal header: %w", err)
	}
	if string(hdr[:len(journalMagic)]) != journalMagic {
		return nil, State{}, errors.New("journal: bad magic")
	}
	j.start = int64(binary.LittleEndian.Uint64(hdr[journalStartOff:]))
	if j.start < journalHeaderSize || j.start > info.Size() {
		return nil, State{}, fmt.Errorf("journal: bad start offset %d", j.start)
	}

	off := j.start
	for {
		payload, next, ok := readRecord(f, off)
		if !ok || applyRecord(&j.live, payload) != nil {
			break
		}
		off = next
		j.records++
	}
	j.end = off
	if j.start > journalHeaderSize {
		_ = punchHole(f, journalHeaderSize, j.start-journalHeaderSize)
	}
	if off < info.Size() {
		if err := f.Truncate(off); err != nil {
			return nil, State{}, err
		}
	}
	return j, j.copyState(), nil
}

// Err returns the first sticky write error encountered by the journal, if any.
func (j *Journal) Err() error {
	if j == nil {
		return nil
	}
	return j.err
}

// PutNode records a new or updated kernel node entry for id.
func (j *Journal) PutNode(id fuse.NodeID, n NodeRecord) {
	j.append(encodeNode(id, n))
}

// ForgetNode records that the kernel forgot node id.
func (j *Journal) ForgetNode(id fuse.NodeID) {
	j.append(encodeIDs(recForget, uint64(id)))
}

// LiveHandle reports whether the journal currently holds handle id.
func (j *Journal) LiveHandle(id fuse.HandleID) (HandleRecord, bool) {
	if j == nil {
		return HandleRecord{}, false
	}
	h, ok := j.live.Handles[id]
	return h, ok
}

// HasDirtyCache reports whether the journal currently records a dirty cache
// file for node id.
func (j *Journal) HasDirtyCache(id fuse.NodeID) bool {
	if j == nil {
		return false
	}
	_, ok := j.live.DirtyCaches[id]
	return ok
}

// PutHandle records an open file handle id.
func (j *Journal) PutHandle(id fuse.HandleID, h HandleRecord) {
	j.append(encodeIDs(recHandle, uint64(id), uint64(h.Node), uint64(h.Flags)))
}

// ReleaseHandle records that the kernel released file handle id.
func (j *Journal) ReleaseHandle(id fuse.HandleID) {
	j.append(encodeIDs(recRelease, uint64(id)))
}

// SetPath records a renamed path for node id.
func (j *Journal) SetPath(id fuse.NodeID, p string) {
	b := encodeIDs(recPath, uint64(id))
	b = appendString(b, p)
	j.append(b)
}

// SetMapped records whether path lookups resolve to node id.
func (j *Journal) SetMapped(id fuse.NodeID, mapped bool) {
	j.append(encodeIDs(recMapped, uint64(id), boolToUint(mapped)))
}

// PutDirtyCache records a dirty local cache file for node id.
func (j *Journal) PutDirtyCache(id fuse.NodeID, c DirtyCacheRecord) {
	j.append(encodeDirtyCache(id, c))
}

// DropDirtyCache clears any dirty cache file record for node id.
func (j *Journal) DropDirtyCache(id fuse.NodeID) {
	j.append(encodeIDs(recClearCache, uint64(id)))
}

func (j *Journal) copyState() State {
	st := NewState()
	for id, n := range j.live.Nodes {
		st.Nodes[id] = n
	}
	for id, h := range j.live.Handles {
		st.Handles[id] = h
	}
	for id, c := range j.live.DirtyCaches {
		c.Meta = append([]byte(nil), c.Meta...)
		st.DirtyCaches[id] = c
	}
	st.MaxGen = j.live.MaxGen
	return st
}

func (j *Journal) append(payload []byte) {
	if len(payload) > maxRecordSize {
		j.fail(fmt.Errorf("journal: record of %d bytes exceeds limit", len(payload)))
		return
	}
	if err := applyRecord(&j.live, payload); err != nil {
		panic(err)
	}
	j.writeAll(appendRecord(nil, payload), 1)
	if j.records > compactMinRecords && j.records > compactFactor*j.liveRecords() {
		j.compact()
	}
}

func (j *Journal) writeAll(recs []byte, n int) {
	if j.err != nil {
		return
	}
	if _, err := j.f.WriteAt(recs, j.end); err != nil {
		j.fail(err)
		return
	}
	j.end += int64(len(recs))
	j.records += n
}

func (j *Journal) fail(err error) {
	if j.err == nil {
		j.err = err
	}
}

func (j *Journal) liveRecords() int {
	return 1 + len(j.live.Nodes) + len(j.live.Handles) + len(j.live.DirtyCaches)
}

func (j *Journal) compact() {
	if j.err != nil {
		return
	}
	newStart := j.writeSnapshot()
	if j.err != nil {
		return
	}
	var ptr [8]byte
	binary.LittleEndian.PutUint64(ptr[:], uint64(newStart))
	if _, err := j.f.WriteAt(ptr[:], journalStartOff); err != nil {
		j.fail(err)
		return
	}
	_ = punchHole(j.f, j.start, newStart-j.start)
	j.start = newStart
}

func (j *Journal) writeSnapshot() int64 {
	newStart := j.end
	buf := appendRecord(nil, encodeIDs(recGen, j.live.MaxGen))
	n := 1

	nids := make([]fuse.NodeID, 0, len(j.live.Nodes))
	for id := range j.live.Nodes {
		nids = append(nids, id)
	}
	sort.Slice(nids, func(a, b int) bool { return nids[a] < nids[b] })
	for _, id := range nids {
		buf = appendRecord(buf, encodeNode(id, j.live.Nodes[id]))
		n++
	}

	hids := make([]fuse.HandleID, 0, len(j.live.Handles))
	for id := range j.live.Handles {
		hids = append(hids, id)
	}
	sort.Slice(hids, func(a, b int) bool { return hids[a] < hids[b] })
	for _, id := range hids {
		h := j.live.Handles[id]
		buf = appendRecord(buf, encodeIDs(recHandle, uint64(id), uint64(h.Node), uint64(h.Flags)))
		n++
	}

	cids := make([]fuse.NodeID, 0, len(j.live.DirtyCaches))
	for id := range j.live.DirtyCaches {
		cids = append(cids, id)
	}
	sort.Slice(cids, func(a, b int) bool { return cids[a] < cids[b] })
	for _, id := range cids {
		buf = appendRecord(buf, encodeDirtyCache(id, j.live.DirtyCaches[id]))
		n++
	}

	before := j.records
	j.writeAll(buf, n)
	if j.err == nil {
		j.records -= before
	}
	return newStart
}

func readRecord(f io.ReaderAt, off int64) (payload []byte, next int64, ok bool) {
	var hdr [8]byte
	if _, err := f.ReadAt(hdr[:], off); err != nil {
		return nil, 0, false
	}
	n := binary.LittleEndian.Uint32(hdr[0:])
	if n == 0 || n > maxRecordSize {
		return nil, 0, false
	}
	payload = make([]byte, n)
	if _, err := f.ReadAt(payload, off+8); err != nil {
		return nil, 0, false
	}
	if crc32.Checksum(payload, crcTable) != binary.LittleEndian.Uint32(hdr[4:]) {
		return nil, 0, false
	}
	return payload, off + 8 + int64(n), true
}

func appendRecord(buf, payload []byte) []byte {
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:], crc32.Checksum(payload, crcTable))
	buf = append(buf, hdr[:]...)
	return append(buf, payload...)
}

func boolToUint(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

func encodeIDs(t byte, ids ...uint64) []byte {
	b := []byte{t}
	for _, id := range ids {
		b = binary.AppendUvarint(b, id)
	}
	return b
}

func appendString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

func encodeNode(id fuse.NodeID, n NodeRecord) []byte {
	b := encodeIDs(recNode, uint64(id), n.Inode, n.Gen, n.Refs, uint64(n.Mode), boolToUint(n.Mapped))
	b = appendString(b, n.Path)
	return appendString(b, n.RemoteID)
}

func encodeDirtyCache(id fuse.NodeID, c DirtyCacheRecord) []byte {
	b := encodeIDs(recDirtyCache, uint64(id))
	b = binary.AppendVarint(b, c.Seq)
	b = appendString(b, c.Path)
	b = appendString(b, c.RemoteID)
	b = binary.AppendUvarint(b, uint64(len(c.Meta)))
	return append(b, c.Meta...)
}

func applyRecord(st *State, payload []byte) error {
	if len(payload) == 0 {
		return errors.New("journal: empty record")
	}
	d := decoder{b: payload[1:]}
	var apply func()
	switch payload[0] {
	case recNode:
		id := fuse.NodeID(d.uvarint())
		n := NodeRecord{
			Inode:    d.uvarint(),
			Gen:      d.uvarint(),
			Refs:     d.uvarint(),
			Mode:     uint32(d.uvarint()),
			Mapped:   d.uvarint() != 0,
			Path:     d.str(),
			RemoteID: d.str(),
		}
		apply = func() {
			st.Nodes[id] = n
			if n.Gen > st.MaxGen {
				st.MaxGen = n.Gen
			}
		}
	case recForget:
		id := fuse.NodeID(d.uvarint())
		apply = func() {
			delete(st.Nodes, id)
			delete(st.DirtyCaches, id)
		}
	case recHandle:
		id := fuse.HandleID(d.uvarint())
		h := HandleRecord{Node: fuse.NodeID(d.uvarint()), Flags: uint32(d.uvarint())}
		apply = func() { st.Handles[id] = h }
	case recRelease:
		id := fuse.HandleID(d.uvarint())
		apply = func() { delete(st.Handles, id) }
	case recPath:
		id := fuse.NodeID(d.uvarint())
		p := d.str()
		apply = func() {
			if n, ok := st.Nodes[id]; ok {
				n.Path = p
				st.Nodes[id] = n
			}
		}
	case recMapped:
		id := fuse.NodeID(d.uvarint())
		mapped := d.uvarint() != 0
		apply = func() {
			if n, ok := st.Nodes[id]; ok {
				n.Mapped = mapped
				st.Nodes[id] = n
			}
		}
	case recDirtyCache:
		id := fuse.NodeID(d.uvarint())
		c := DirtyCacheRecord{
			Seq:      d.varint(),
			Path:     d.str(),
			RemoteID: d.str(),
			Meta:     []byte(d.str()),
		}
		apply = func() {
			if _, ok := st.Nodes[id]; ok {
				st.DirtyCaches[id] = c
			}
		}
	case recClearCache:
		id := fuse.NodeID(d.uvarint())
		apply = func() { delete(st.DirtyCaches, id) }
	case recGen:
		gen := d.uvarint()
		apply = func() {
			if gen > st.MaxGen {
				st.MaxGen = gen
			}
		}
	default:
		return fmt.Errorf("journal: unknown record type %d", payload[0])
	}
	if d.err == nil && len(d.b) != 0 {
		d.err = errors.New("journal: trailing bytes in record")
	}
	if d.err != nil {
		return d.err
	}
	apply()
	return nil
}

type decoder struct {
	b   []byte
	err error
}

func (d *decoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.err = errors.New("journal: bad uvarint")
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) varint() int64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Varint(d.b)
	if n <= 0 {
		d.err = errors.New("journal: bad varint")
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) str() string {
	n := d.uvarint()
	if d.err != nil {
		return ""
	}
	if n > uint64(len(d.b)) {
		d.err = errors.New("journal: string past end of record")
		return ""
	}
	s := string(d.b[:n])
	d.b = d.b[n:]
	return s
}
