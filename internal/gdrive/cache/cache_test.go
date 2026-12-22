// SPDX-License-Identifier: Apache-2.0

package cache

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"os"
	"path/filepath"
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
