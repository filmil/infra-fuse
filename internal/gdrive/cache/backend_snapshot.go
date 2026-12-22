// SPDX-License-Identifier: Apache-2.0

package cache

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const (
	snapshotMagic            = "GDFSNA01"
	snapshotWALCompactTarget = 512
)

func init() {
	RegisterBackend(BackendSnapshot, newSnapshotBackend)
}

// snapshotBackend implements BackendSnapshot (Option B): hot in-memory Go maps
// persisted through an atomic CRC32-verified gob snapshot (cache.snap) plus an
// append-only CRC32-framed binary WAL (cache.wal).
type snapshotBackend struct {
	idx      *memIndex
	inMemory bool
	snapPath string
	walPath  string

	flushMu   sync.Mutex
	walFile   *os.File
	walOps    int
	lastFlush flushStats
}

func newSnapshotBackend(opts Options) (MetadataBackend, error) {
	b := &snapshotBackend{
		idx:      newMemIndex(opts.CacheDir),
		inMemory: opts.InMemory,
		snapPath: filepath.Join(opts.CacheDir, "cache.snap"),
		walPath:  filepath.Join(opts.CacheDir, "cache.wal"),
	}
	if err := b.loadFromDisk(); err != nil {
		return nil, err
	}
	return b, nil
}

func (b *snapshotBackend) Name() string { return BackendSnapshot }

func (b *snapshotBackend) loadFromDisk() error {
	b.idx.mu.Lock()
	defer b.idx.mu.Unlock()

	if data, err := os.ReadFile(b.snapPath); err == nil {
		snap, err := decodeSnapshot(data)
		if err != nil {
			return fmt.Errorf("cache: reading snapshot %s: %w", b.snapPath, err)
		}
		b.idx.loadSnapshotLocked(snap)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("cache: opening snapshot %s: %w", b.snapPath, err)
	}

	if err := b.replayWALLocked(); err != nil {
		return fmt.Errorf("cache: replaying WAL %s: %w", b.walPath, err)
	}
	b.idx.recoverInFlightStatesLocked()
	return nil
}

func (b *snapshotBackend) replayWALLocked() error {
	f, err := os.OpenFile(b.walPath, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	b.walFile = f

	var validOffset int64
	header := make([]byte, 8)
	for {
		_, err := io.ReadFull(f, header)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			// Truncated header from a crash mid-append; drop torn tail.
			if truncErr := f.Truncate(validOffset); truncErr != nil {
				return truncErr
			}
			break
		}
		payloadLen := binary.BigEndian.Uint32(header[0:4])
		wantCRC := binary.BigEndian.Uint32(header[4:8])
		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(f, payload); err != nil {
			// Truncated payload from a crash mid-append; drop torn tail.
			if truncErr := f.Truncate(validOffset); truncErr != nil {
				return truncErr
			}
			break
		}
		if crc32.ChecksumIEEE(payload) != wantCRC {
			// Corrupted trailing frame; stop replay and truncate tail.
			if truncErr := f.Truncate(validOffset); truncErr != nil {
				return truncErr
			}
			break
		}
		var delta deltaBatch
		if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&delta); err != nil {
			if truncErr := f.Truncate(validOffset); truncErr != nil {
				return truncErr
			}
			break
		}
		b.idx.applyDeltaLocked(delta)
		validOffset += 8 + int64(payloadLen)
		b.walOps += deltaOpCount(delta)
	}
	_, err = f.Seek(validOffset, io.SeekStart)
	return err
}

func deltaOpCount(d deltaBatch) int {
	n := len(d.UpsertedResources) + len(d.DeletedResourceIDs) + len(d.UpsertedUploads) + len(d.DeletedUploadIDs)
	if d.FlushMeta {
		n++
	}
	if n == 0 {
		return 1
	}
	return n
}

func encodeSnapshot(snap snapshotData) ([]byte, error) {
	var payload bytes.Buffer
	if err := gob.NewEncoder(&payload).Encode(snap); err != nil {
		return nil, err
	}
	out := make([]byte, len(snapshotMagic)+4+payload.Len())
	copy(out, snapshotMagic)
	binary.BigEndian.PutUint32(out[len(snapshotMagic):len(snapshotMagic)+4], crc32.ChecksumIEEE(payload.Bytes()))
	copy(out[len(snapshotMagic)+4:], payload.Bytes())
	return out, nil
}

func decodeSnapshot(raw []byte) (snapshotData, error) {
	minLen := len(snapshotMagic) + 4
	if len(raw) < minLen {
		return snapshotData{}, errors.New("snapshot truncated")
	}
	if string(raw[:len(snapshotMagic)]) != snapshotMagic {
		return snapshotData{}, errors.New("invalid snapshot magic")
	}
	wantCRC := binary.BigEndian.Uint32(raw[len(snapshotMagic):minLen])
	payload := raw[minLen:]
	if crc32.ChecksumIEEE(payload) != wantCRC {
		return snapshotData{}, errors.New("snapshot checksum mismatch")
	}
	var snap snapshotData
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&snap); err != nil {
		return snapshotData{}, err
	}
	return snap, nil
}

func (b *snapshotBackend) writeSnapshotLocked(snap snapshotData) error {
	encoded, err := encodeSnapshot(snap)
	if err != nil {
		return err
	}
	tmpPath := b.snapPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(encoded); err != nil {
		f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, b.snapPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if b.walFile != nil && b.walOps > 0 {
		if err := b.walFile.Truncate(0); err != nil {
			return err
		}
		if _, err := b.walFile.Seek(0, io.SeekStart); err != nil {
			return err
		}
		if err := b.walFile.Sync(); err != nil {
			return err
		}
	}
	b.walOps = 0
	return nil
}

func (b *snapshotBackend) appendWALLocked(delta deltaBatch) error {
	if b.walFile == nil {
		f, err := os.OpenFile(b.walPath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o600)
		if err != nil {
			return err
		}
		b.walFile = f
	}
	var payload bytes.Buffer
	if err := gob.NewEncoder(&payload).Encode(delta); err != nil {
		return err
	}
	frame := make([]byte, 8+payload.Len())
	binary.BigEndian.PutUint32(frame[0:4], uint32(payload.Len()))
	binary.BigEndian.PutUint32(frame[4:8], crc32.ChecksumIEEE(payload.Bytes()))
	copy(frame[8:], payload.Bytes())
	if _, err := b.walFile.Write(frame); err != nil {
		return err
	}
	if err := b.walFile.Sync(); err != nil {
		return err
	}
	b.walOps += deltaOpCount(delta)
	return nil
}

func (b *snapshotBackend) Flush() error {
	b.flushMu.Lock()
	defer b.flushMu.Unlock()

	delta, ok := b.idx.takeDelta()
	if !ok {
		return nil
	}
	if delta.Cleared || b.walOps+deltaOpCount(delta) >= snapshotWALCompactTarget {
		snap := b.idx.fullSnapshotAndClearPending()
		if err := b.writeSnapshotLocked(snap); err != nil {
			b.idx.requeueDelta(delta)
			return err
		}
	} else {
		if err := b.appendWALLocked(delta); err != nil {
			b.idx.requeueDelta(delta)
			return err
		}
	}
	b.lastFlush = flushStats{
		txCount:           b.lastFlush.txCount + 1,
		cleared:           delta.Cleared,
		upsertedResources: len(delta.UpsertedResources),
		deletedResources:  len(delta.DeletedResourceIDs),
		flushedMetadata:   delta.FlushMeta,
		upsertedUploads:   len(delta.UpsertedUploads),
		deletedUploads:    len(delta.DeletedUploadIDs),
	}
	return nil
}

func (b *snapshotBackend) Close() error {
	b.idx.setCleanShutdown(true)
	b.flushMu.Lock()
	defer b.flushMu.Unlock()

	var writeErr error
	if b.walOps > 0 || b.idx.hasPendingChanges() {
		snap := b.idx.fullSnapshotAndClearPending()
		writeErr = b.writeSnapshotLocked(snap)
	}
	var closeErr error
	if b.walFile != nil {
		closeErr = b.walFile.Close()
		b.walFile = nil
	}
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

func (b *snapshotBackend) ClearMetadata() error {
	b.idx.clearAll()
	return b.Flush()
}

func (b *snapshotBackend) CheckCleanShutdown() bool { return b.idx.checkCleanShutdown() }

func (b *snapshotBackend) SetCleanShutdown(clean bool) error {
	b.idx.setCleanShutdown(clean)
	return b.Flush()
}

func (b *snapshotBackend) SelectMetadata() *Metadata { return b.idx.selectMetadata() }

func (b *snapshotBackend) InsertMetadata(m Metadata) error {
	b.idx.insertMetadata(m)
	if !b.inMemory {
		return b.Flush()
	}
	return nil
}

func (b *snapshotBackend) UpdateCacheSize(deltaBytes int64) int64 {
	return b.idx.updateCacheSize(deltaBytes)
}

func (b *snapshotBackend) SetCacheSize(total int64) { b.idx.setCacheSize(total) }

func (b *snapshotBackend) SelectByPath(path string, trashed bool) *Resource {
	return b.idx.selectByPath(path, trashed)
}

func (b *snapshotBackend) SelectByID(id int64) *Resource { return b.idx.selectByID(id) }

func (b *snapshotBackend) SelectByRemoteID(remoteID string) []*Resource {
	return b.idx.selectByRemoteID(remoteID)
}

func (b *snapshotBackend) SelectFirstByRemoteID(remoteID string) *Resource {
	return b.idx.selectFirstByRemoteID(remoteID)
}

func (b *snapshotBackend) SelectByParent(parentPath string, trashed bool) []*Resource {
	return b.idx.selectByParent(parentPath, trashed)
}

func (b *snapshotBackend) InsertResource(r *Resource) (*Resource, error) {
	out := b.idx.insertResource(r)
	if !b.inMemory {
		if err := b.Flush(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (b *snapshotBackend) UpdateResource(r *Resource) error {
	b.idx.updateResource(r)
	if !b.inMemory {
		return b.Flush()
	}
	return nil
}

func (b *snapshotBackend) UpdateResourceState(id int64, state ResourceState) error {
	b.idx.updateResourceState(id, state)
	if !b.inMemory {
		return b.Flush()
	}
	return nil
}

func (b *snapshotBackend) CompareAndSwapState(id int64, expected, next ResourceState) bool {
	return b.idx.compareAndSwapState(id, expected, next)
}

func (b *snapshotBackend) UpdateResourceStateAndSize(id int64, state ResourceState, size int64) error {
	b.idx.updateResourceStateAndSize(id, state, size)
	if !b.inMemory {
		return b.Flush()
	}
	return nil
}

func (b *snapshotBackend) ReplaceDirectoryChildren(parentPath string, trashed bool, resources []*Resource) ([]*Resource, error) {
	inserted := b.idx.replaceDirectoryChildren(parentPath, trashed, resources)
	if !b.inMemory {
		if err := b.Flush(); err != nil {
			return nil, err
		}
	}
	return inserted, nil
}

func (b *snapshotBackend) DeleteResource(id int64) error {
	b.idx.deleteResource(id)
	if !b.inMemory {
		return b.Flush()
	}
	return nil
}

func (b *snapshotBackend) DeleteNotFound(path string, trashed bool) {
	b.idx.deleteNotFound(path, trashed)
}

func (b *snapshotBackend) DeleteDescendants(dirPath string, trashed bool) {
	b.idx.deleteDescendants(dirPath, trashed)
}

func (b *snapshotBackend) TouchAllResources(now float64) { b.idx.touchAllResources(now) }
func (b *snapshotBackend) InvalidateAllResources()       { b.idx.invalidateAllResources() }
func (b *snapshotBackend) InvalidatePath(path string, trashed bool) {
	b.idx.invalidatePath(path, trashed)
}
func (b *snapshotBackend) SelectNextFolderToFetch() *Resource { return b.idx.selectNextFolderToFetch() }

func (b *snapshotBackend) EvictSynchronized(maxCacheBytes, deltaBytes int64, removeFile EvictFileFunc) (int, int64) {
	return b.idx.evictSynchronized(maxCacheBytes, deltaBytes, removeFile)
}

func (b *snapshotBackend) EnqueueUpload(resourceID int64, now float64) (*UploadEntry, error) {
	e, created := b.idx.enqueueUpload(resourceID, now)
	if created && !b.inMemory {
		if err := b.Flush(); err != nil {
			return nil, err
		}
	}
	return e, nil
}

func (b *snapshotBackend) ClaimNextUpload() *UploadEntry { return b.idx.claimNextUpload() }
func (b *snapshotBackend) ResetUploadEntry(id int64)     { b.idx.resetUploadEntry(id) }
func (b *snapshotBackend) DeleteUploadEntry(id int64)    { b.idx.deleteUploadEntry(id) }
func (b *snapshotBackend) UploadQueueLength() int        { return b.idx.uploadQueueLength() }
func (b *snapshotBackend) ResourceCount() int            { return b.idx.resourceCount() }
