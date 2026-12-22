// SPDX-License-Identifier: Apache-2.0

package journal

import (
	"bytes"
	"os"
	"testing"

	"github.com/filmil/infra-fuse/third_party/fuse"
)

func openTempFile(t *testing.T) *os.File {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "journal-*")
	if err != nil {
		t.Fatalf("CreateTemp: %v", err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}

func TestOpenReplayAndMutations(t *testing.T) {
	f := openTempFile(t)
	j, st, err := Open(f)
	if err != nil {
		t.Fatalf("Open fresh: %v", err)
	}
	if len(st.Nodes) != 0 || len(st.Handles) != 0 || len(st.DirtyCaches) != 0 {
		t.Fatalf("fresh state not empty: %+v", st)
	}

	j.PutNode(2, NodeRecord{
		Inode:    100,
		Gen:      3,
		Refs:     1,
		Mode:     0o644,
		Path:     "/docs/readme.txt",
		RemoteID: "drive-id-1",
		Mapped:   true,
	})
	j.PutHandle(7, HandleRecord{Node: 2, Flags: uint32(fuse.OpenReadWrite)})
	j.PutDirtyCache(2, DirtyCacheRecord{
		Seq:      42,
		Path:     "/cache/drive-id-1",
		RemoteID: "drive-id-1",
		Meta:     []byte("meta-payload"),
	})
	j.SetPath(2, "/docs/renamed.txt")
	j.SetMapped(2, false)
	if err := j.Err(); err != nil {
		t.Fatalf("journal write error: %v", err)
	}

	_, replayed, err := Open(f)
	if err != nil {
		t.Fatalf("Open replay: %v", err)
	}
	if replayed.MaxGen != 3 {
		t.Fatalf("MaxGen = %d, want 3", replayed.MaxGen)
	}
	n, ok := replayed.Nodes[2]
	if !ok {
		t.Fatalf("missing node 2 in replay")
	}
	if n.Path != "/docs/renamed.txt" || n.Mapped || n.RemoteID != "drive-id-1" || n.Inode != 100 {
		t.Fatalf("unexpected replayed node: %+v", n)
	}
	h, ok := replayed.Handles[7]
	if !ok || h.Node != 2 || h.Flags != uint32(fuse.OpenReadWrite) {
		t.Fatalf("unexpected replayed handle: %+v (ok=%v)", h, ok)
	}
	dc, ok := replayed.DirtyCaches[2]
	if !ok || dc.Seq != 42 || dc.Path != "/cache/drive-id-1" || !bytes.Equal(dc.Meta, []byte("meta-payload")) {
		t.Fatalf("unexpected replayed dirty cache: %+v (ok=%v)", dc, ok)
	}
}

func TestDamagedTailTruncated(t *testing.T) {
	f := openTempFile(t)
	j, _, err := Open(f)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	j.PutNode(2, NodeRecord{Inode: 10, Gen: 1, Refs: 1, Path: "/a", Mapped: true})
	goodEnd := j.end
	// Append corrupt garbage simulating a crash mid-write.
	if _, err := f.WriteAt([]byte{0xff, 0x00, 0x00, 0x00, 0xde, 0xad, 0xbe, 0xef, 0x01}, goodEnd); err != nil {
		t.Fatalf("WriteAt garbage: %v", err)
	}

	j2, st, err := Open(f)
	if err != nil {
		t.Fatalf("Open after corruption: %v", err)
	}
	if len(st.Nodes) != 1 || st.Nodes[2].Path != "/a" {
		t.Fatalf("unexpected state after tail repair: %+v", st)
	}
	if j2.end != goodEnd {
		t.Fatalf("end = %d, want %d", j2.end, goodEnd)
	}
	// Subsequent writes must still replay cleanly.
	j2.PutNode(3, NodeRecord{Inode: 11, Gen: 2, Refs: 1, Path: "/b", Mapped: true})
	_, st2, err := Open(f)
	if err != nil {
		t.Fatalf("Open second replay: %v", err)
	}
	if len(st2.Nodes) != 2 {
		t.Fatalf("got %d nodes, want 2", len(st2.Nodes))
	}
}

func TestCompactionPreservesLiveState(t *testing.T) {
	f := openTempFile(t)
	j, _, err := Open(f)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	j.PutNode(2, NodeRecord{Inode: 2, Gen: 5, Refs: 1, Path: "/keep", RemoteID: "keep-id", Mapped: true})
	for i := 0; i < compactMinRecords+200; i++ {
		id := fuse.NodeID(10 + (i % 5))
		j.PutNode(id, NodeRecord{Inode: uint64(i + 100), Gen: uint64(i + 1), Refs: 1, Path: "/churn", Mapped: true})
		j.ForgetNode(id)
	}
	if j.start <= journalHeaderSize {
		t.Fatalf("expected compaction to advance start beyond %d, got %d", journalHeaderSize, j.start)
	}

	_, st, err := Open(f)
	if err != nil {
		t.Fatalf("Open after compaction: %v", err)
	}
	if len(st.Nodes) != 1 || st.Nodes[2].RemoteID != "keep-id" {
		t.Fatalf("unexpected state after compaction: %+v", st.Nodes)
	}
	if st.MaxGen < uint64(compactMinRecords+200) {
		t.Fatalf("MaxGen = %d, expected >= %d", st.MaxGen, compactMinRecords+200)
	}
}
