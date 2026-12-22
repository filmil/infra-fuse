// SPDX-License-Identifier: Apache-2.0

package cache

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

func TestStorePersistenceAndIndexing(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{
		CacheDir:         dir,
		BusyTimeoutMS:    5000,
		InMemory:         true,
		FlushIntervalSec: 60,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := st.InsertMetadata(Metadata{
		DisplayName:       "Filip",
		StorageQuotaLimit: 1000,
		StorageQuotaUsage: 250,
		StartPageToken:    "tok-1",
		LastUpdate:        100,
		CleanShutdown:     false,
	}); err != nil {
		t.Fatalf("InsertMetadata: %v", err)
	}

	ins, err := st.InsertResource(&Resource{
		RemoteID:   "file-1",
		Name:       "hello.txt",
		MimeType:   "text/plain",
		Size:       11,
		HasSize:    true,
		ParentPath: "/",
		Path:       "/hello.txt",
		State:      StateSynchronized,
		LastUpdate: 100,
	})
	if err != nil {
		t.Fatalf("InsertResource: %v", err)
	}
	if ins.ID == 0 {
		t.Fatalf("expected non-zero ID")
	}

	if got := st.SelectByPath("/hello.txt", false); got == nil || got.RemoteID != "file-1" {
		t.Fatalf("SelectByPath = %+v, want file-1", got)
	}
	if kids := st.SelectByParent("/", false); len(kids) != 1 || kids[0].RemoteID != "file-1" {
		t.Fatalf("SelectByParent = %+v, want 1 child", kids)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen from SQLite and verify everything persisted including clean_shutdown.
	st2, err := Open(Options{CacheDir: dir, InMemory: true})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer st2.Close()

	if !st2.CheckCleanShutdown() {
		t.Fatalf("expected clean_shutdown = true after Close")
	}
	if m := st2.SelectMetadata(); m == nil || m.StartPageToken != "tok-1" {
		t.Fatalf("reopened metadata = %+v", m)
	}
	if got := st2.SelectByPath("/hello.txt", false); got == nil || got.Size != 11 {
		t.Fatalf("reopened resource = %+v", got)
	}
}

func TestShrinkCacheLRUEviction(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{CacheDir: dir, InMemory: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	payload := make([]byte, 1024)
	for i, spec := range []struct {
		id  string
		upd float64
	}{
		{"old-file", 10},
		{"new-file", 20},
	} {
		if err := os.WriteFile(st.ContentPath(spec.id), payload, 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := st.InsertResource(&Resource{
			RemoteID:   spec.id,
			Name:       spec.id,
			MimeType:   "application/octet-stream",
			Size:       int64(len(payload)),
			HasSize:    true,
			ParentPath: "/",
			Path:       "/" + spec.id,
			State:      StateSynchronized,
			LastUpdate: spec.upd + float64(i),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	_ = st.InsertMetadata(Metadata{CacheSize: 2048})

	evicted, freed := st.ShrinkCache(1024, 0)
	if evicted != 1 || freed != 1024 {
		t.Fatalf("ShrinkCache = (%d, %d), want (1, 1024)", evicted, freed)
	}
	if _, err := os.Stat(st.ContentPath("old-file")); !os.IsNotExist(err) {
		t.Fatalf("old-file should have been evicted from disk")
	}
	if _, err := os.Stat(st.ContentPath("new-file")); err != nil {
		t.Fatalf("new-file should still exist on disk: %v", err)
	}
	if r := st.SelectByPath("/old-file", false); r.State != StateToDownload {
		t.Fatalf("evicted resource state = %s, want ToDownload", r.State)
	}
}

func TestVerifyCachedMD5(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{CacheDir: dir, InMemory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	data := []byte("cached content check")
	sum := md5.Sum(data)
	if err := os.WriteFile(st.ContentPath("rid-1"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	res := &Resource{RemoteID: "rid-1", MD5Checksum: hex.EncodeToString(sum[:])}
	if !st.VerifyCachedMD5(res) {
		t.Fatalf("expected MD5 match")
	}
	res.MD5Checksum = "00000000000000000000000000000000"
	if st.VerifyCachedMD5(res) {
		t.Fatalf("expected MD5 mismatch")
	}
}

func TestMemoryBuffersStreamingReadAheadAndWriteFlush(t *testing.T) {
	const blockSize = 128 * 1024
	totalSize := int64(blockSize * 3)
	fullData := make([]byte, totalSize)
	for i := range fullData {
		fullData[i] = byte(i % 251)
	}

	var fetchCalls atomic.Int32
	fetcher := func(_ context.Context, _ string, offset, length int64) ([]byte, error) {
		fetchCalls.Add(1)
		end := offset + length
		if end > int64(len(fullData)) {
			end = int64(len(fullData))
		}
		out := make([]byte, end-offset)
		copy(out, fullData[offset:end])
		return out, nil
	}

	mb := NewMemoryBuffers(blockSize, blockSize*4, 2, false)
	defer mb.Close()

	buf := make([]byte, 4096)
	n, err := mb.ReadAt(context.Background(), "big-1", totalSize, buf, 0, fetcher)
	if err != nil || n != len(buf) {
		t.Fatalf("ReadAt = (%d, %v), want (%d, nil)", n, err, len(buf))
	}
	for i := range buf {
		if buf[i] != fullData[i] {
			t.Fatalf("byte %d = %d, want %d", i, buf[i], fullData[i])
		}
	}

	// Second read from same block should hit memory without extra fetch.
	before := fetchCalls.Load()
	n, err = mb.ReadAt(context.Background(), "big-1", totalSize, buf, 4096, fetcher)
	if err != nil || n != len(buf) {
		t.Fatalf("second ReadAt = (%d, %v)", n, err)
	}
	mb.Close()
	if fetchCalls.Load() > 3 || before == 0 {
		t.Fatalf("unexpected fetch count: before=%d after=%d", before, fetchCalls.Load())
	}

	// Test buffered writes and flush to disk.
	mb2 := NewMemoryBuffers(blockSize, blockSize*2, 0, false)
	defer mb2.Close()
	cachePath := filepath.Join(t.TempDir(), "write-1")
	if _, err := mb2.WriteAt("write-1", cachePath, []byte("hello world"), 0); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := mb2.FlushFile("write-1", cachePath); err != nil {
		t.Fatalf("FlushFile: %v", err)
	}
	got, err := os.ReadFile(cachePath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if string(got) != "hello world" {
		t.Fatalf("flushed data = %q, want %q", string(got), "hello world")
	}
}

func TestXattrsAndExportLinksSerialization(t *testing.T) {
	attrs := map[string]string{"user.foo": "bar:baz;1"}
	encoded := RenderXattrs(attrs)
	parsed := ParseXattrs(encoded)
	if parsed["user.foo"] != "bar:baz;1" {
		t.Fatalf("xattr round-trip failed: %q -> %+v", encoded, parsed)
	}

	links := map[string]string{"application/pdf": "https://example.com/export?format=pdf"}
	encLinks := SerializeExportLinks(links)
	decLinks := ParseExportLinks(encLinks)
	if decLinks["application/pdf"] != links["application/pdf"] {
		t.Fatalf("export links round-trip failed: %q -> %+v", encLinks, decLinks)
	}
}

func TestIncrementalFlushOnlyWritesChangedRows(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{CacheDir: dir, InMemory: true, FlushIntervalSec: 300})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := st.InsertMetadata(Metadata{DisplayName: "User", StartPageToken: "tok-1"}); err != nil {
		t.Fatalf("InsertMetadata: %v", err)
	}
	const total = 200
	var ids []int64
	for i := 0; i < total; i++ {
		ins, err := st.InsertResource(&Resource{
			RemoteID:   fmt.Sprintf("rid-%d", i),
			Name:       fmt.Sprintf("file-%d.txt", i),
			MimeType:   "text/plain",
			Size:       int64(i),
			HasSize:    true,
			ParentPath: "/",
			Path:       fmt.Sprintf("/file-%d.txt", i),
			State:      StateSynchronized,
			LastUpdate: float64(i),
		})
		if err != nil {
			t.Fatalf("InsertResource(%d): %v", i, err)
		}
		ids = append(ids, ins.ID)
	}
	u1, err := st.EnqueueUpload(ids[0], 10)
	if err != nil {
		t.Fatalf("EnqueueUpload(1): %v", err)
	}
	if _, err := st.EnqueueUpload(ids[1], 11); err != nil {
		t.Fatalf("EnqueueUpload(2): %v", err)
	}

	if err := st.Flush(); err != nil {
		t.Fatalf("initial Flush: %v", err)
	}
	got := st.flushSnapshotStats()
	if got.txCount != 1 || got.upsertedResources != total || got.deletedResources != 0 || !got.flushedMetadata || got.upsertedUploads != 2 || got.deletedUploads != 0 {
		t.Fatalf("initial flush stats = %+v", got)
	}

	// Clean Flush must not run a SQLite transaction.
	if err := st.Flush(); err != nil {
		t.Fatalf("clean Flush: %v", err)
	}
	if got2 := st.flushSnapshotStats(); got2.txCount != 1 {
		t.Fatalf("clean Flush incremented txCount: %+v", got2)
	}

	// Single resource state update must upsert only that 1 row.
	if err := st.UpdateResourceState(ids[5], StateToDownload); err != nil {
		t.Fatalf("UpdateResourceState: %v", err)
	}
	if err := st.Flush(); err != nil {
		t.Fatalf("single update Flush: %v", err)
	}
	got = st.flushSnapshotStats()
	if got.txCount != 2 || got.upsertedResources != 1 || got.deletedResources != 0 || got.flushedMetadata || got.upsertedUploads != 0 || got.deletedUploads != 0 {
		t.Fatalf("single update flush stats = %+v", got)
	}

	// Single resource delete must delete only that 1 row.
	if err := st.DeleteResource(ids[6]); err != nil {
		t.Fatalf("DeleteResource: %v", err)
	}
	if err := st.Flush(); err != nil {
		t.Fatalf("single delete Flush: %v", err)
	}
	got = st.flushSnapshotStats()
	if got.txCount != 3 || got.upsertedResources != 0 || got.deletedResources != 1 {
		t.Fatalf("single delete flush stats = %+v", got)
	}

	// Replacing a path with a new resource ID must delete the old ID and upsert the new one.
	if _, err := st.InsertResource(&Resource{
		RemoteID:   "rid-replaced",
		Name:       "file-7.txt",
		MimeType:   "text/plain",
		Size:       999,
		HasSize:    true,
		ParentPath: "/",
		Path:       "/file-7.txt",
		State:      StateSynchronized,
		LastUpdate: 500,
	}); err != nil {
		t.Fatalf("InsertResource(replace): %v", err)
	}
	if err := st.Flush(); err != nil {
		t.Fatalf("path replace Flush: %v", err)
	}
	got = st.flushSnapshotStats()
	if got.upsertedResources != 1 || got.deletedResources != 1 {
		t.Fatalf("path replace flush stats = %+v", got)
	}

	// Deleting an upload entry must only touch upload_queue.
	st.DeleteUploadEntry(u1.ID)
	if err := st.Flush(); err != nil {
		t.Fatalf("upload delete Flush: %v", err)
	}
	got = st.flushSnapshotStats()
	if got.upsertedResources != 0 || got.deletedResources != 0 || got.upsertedUploads != 0 || got.deletedUploads != 1 {
		t.Fatalf("upload delete flush stats = %+v", got)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen from SQLite and verify exact incremental state persisted.
	st2, err := Open(Options{CacheDir: dir, InMemory: true})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer st2.Close()

	if st2.ResourceCount() != total-1 {
		t.Fatalf("reopened ResourceCount = %d, want %d", st2.ResourceCount(), total-1)
	}
	if r := st2.SelectByPath("/file-5.txt", false); r == nil || r.State != StateToDownload {
		t.Fatalf("reopened /file-5.txt = %+v, want StateToDownload", r)
	}
	if r := st2.SelectByPath("/file-6.txt", false); r != nil {
		t.Fatalf("reopened /file-6.txt = %+v, want nil", r)
	}
	if r := st2.SelectByPath("/file-7.txt", false); r == nil || r.RemoteID != "rid-replaced" || r.Size != 999 {
		t.Fatalf("reopened /file-7.txt = %+v, want rid-replaced size=999", r)
	}
	if st2.UploadQueueLength() != 1 {
		t.Fatalf("reopened UploadQueueLength = %d, want 1", st2.UploadQueueLength())
	}

	// Verify Clear wipes SQLite and allows subsequent incremental inserts.
	if err := st2.Clear(); err != nil {
		t.Fatalf("Clear: %v", err)
	}
	if _, err := st2.InsertResource(&Resource{
		RemoteID:   "post-clear",
		Name:       "after.txt",
		MimeType:   "text/plain",
		ParentPath: "/",
		Path:       "/after.txt",
		State:      StateSynchronized,
	}); err != nil {
		t.Fatalf("InsertResource(post-clear): %v", err)
	}
	if err := st2.Close(); err != nil {
		t.Fatalf("Close(st2): %v", err)
	}

	st3, err := Open(Options{CacheDir: dir, InMemory: true})
	if err != nil {
		t.Fatalf("Reopen(st3): %v", err)
	}
	defer st3.Close()
	if st3.ResourceCount() != 1 || st3.SelectByPath("/after.txt", false) == nil {
		t.Fatalf("post-clear reopened count=%d after=%+v", st3.ResourceCount(), st3.SelectByPath("/after.txt", false))
	}
}

func TestIncrementalFlushWriteThroughAndDirectoryReplace(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{CacheDir: dir, InMemory: false})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	for i := 0; i < 20; i++ {
		if _, err := st.InsertResource(&Resource{
			RemoteID:   fmt.Sprintf("wt-%d", i),
			Name:       fmt.Sprintf("f-%d", i),
			MimeType:   "text/plain",
			ParentPath: "/dir",
			Path:       fmt.Sprintf("/dir/f-%d", i),
			State:      StateSynchronized,
		}); err != nil {
			t.Fatalf("InsertResource(%d): %v", i, err)
		}
	}
	if got := st.flushSnapshotStats(); got.upsertedResources != 1 {
		t.Fatalf("write-through single insert upserted %d rows, want 1", got.upsertedResources)
	}

	// Replace /dir children with 2 new entries; old 20 should be deleted incrementally.
	_, err = st.ReplaceDirectoryChildren("/dir", false, []*Resource{
		{RemoteID: "new-a", Name: "a", MimeType: "text/plain", ParentPath: "/dir", Path: "/dir/a", State: StateToDownload},
		{RemoteID: "new-b", Name: "b", MimeType: "text/plain", ParentPath: "/dir", Path: "/dir/b", State: StateToDownload},
	})
	if err != nil {
		t.Fatalf("ReplaceDirectoryChildren: %v", err)
	}
	if got := st.flushSnapshotStats(); got.deletedResources != 20 || got.upsertedResources != 2 {
		t.Fatalf("ReplaceDirectoryChildren flush stats = %+v, want deleted=20 upserted=2", got)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st2, err := Open(Options{CacheDir: dir, InMemory: true})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer st2.Close()
	kids := st2.SelectByParent("/dir", false)
	if len(kids) != 2 || kids[0].RemoteID != "new-a" || kids[1].RemoteID != "new-b" {
		t.Fatalf("reopened /dir children = %+v, want [new-a new-b]", kids)
	}
}

func TestIncrementalFlushConcurrentMutations(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(Options{CacheDir: dir, InMemory: true, FlushIntervalSec: 300})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	var wg sync.WaitGroup
	const workers = 4
	const perWorker = 50
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				ins, err := st.InsertResource(&Resource{
					RemoteID:   fmt.Sprintf("w%d-%d", w, i),
					Name:       fmt.Sprintf("w%d-%d", w, i),
					MimeType:   "text/plain",
					ParentPath: "/",
					Path:       fmt.Sprintf("/w%d-%d", w, i),
					State:      StateToDownload,
				})
				if err != nil {
					t.Errorf("InsertResource: %v", err)
					return
				}
				if i%3 == 0 {
					_ = st.UpdateResourceState(ins.ID, StateSynchronized)
				}
				if i%5 == 0 {
					_ = st.DeleteResource(ins.ID)
				}
				if i%10 == 0 {
					if err := st.Flush(); err != nil {
						t.Errorf("Flush: %v", err)
						return
					}
				}
			}
		}()
	}
	wg.Wait()

	wantCount := st.ResourceCount()
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st2, err := Open(Options{CacheDir: dir, InMemory: true})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer st2.Close()
	if st2.ResourceCount() != wantCount {
		t.Fatalf("reopened ResourceCount = %d, want %d", st2.ResourceCount(), wantCount)
	}
}

func BenchmarkIncrementalFlushSingleUpdate(b *testing.B) {
	dir := b.TempDir()
	st, err := Open(Options{CacheDir: dir, InMemory: true, FlushIntervalSec: 3600})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer st.Close()

	var targetID int64
	for i := 0; i < 5000; i++ {
		ins, err := st.InsertResource(&Resource{
			RemoteID:   fmt.Sprintf("bench-%d", i),
			Name:       fmt.Sprintf("bench-%d.txt", i),
			MimeType:   "text/plain",
			Size:       int64(i),
			HasSize:    true,
			ParentPath: "/",
			Path:       fmt.Sprintf("/bench-%d.txt", i),
			State:      StateSynchronized,
			LastUpdate: float64(i),
		})
		if err != nil {
			b.Fatalf("InsertResource: %v", err)
		}
		if i == 0 {
			targetID = ins.ID
		}
	}
	if err := st.Flush(); err != nil {
		b.Fatalf("initial Flush: %v", err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		state := StateToDownload
		if i%2 == 0 {
			state = StateSynchronized
		}
		if err := st.UpdateResourceState(targetID, state); err != nil {
			b.Fatalf("UpdateResourceState: %v", err)
		}
		if err := st.Flush(); err != nil {
			b.Fatalf("Flush: %v", err)
		}
	}
}
