// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"context"
	"os"
	"path"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/filmil/infra-fuse/internal/gdrive/cache"
	"github.com/filmil/infra-fuse/internal/gdrive/config"
	"github.com/filmil/infra-fuse/internal/gdrive/driveapi"
)

func newTestEngine(t *testing.T, tweak func(*config.Config)) (*Engine, *driveapi.FakeClient) {
	t.Helper()
	cfg := config.Default(false)
	cfg.CacheDirectory = t.TempDir()
	cfg.MetadataCacheTime = 300
	if tweak != nil {
		tweak(cfg)
	}
	store, err := cache.Open(cache.Options{
		CacheDir:         cfg.CacheDirectory,
		BusyTimeoutMS:    cfg.SQLite3BusyTimeout,
		InMemory:         cfg.MetadataMemoryCache,
		FlushIntervalSec: cfg.MetadataMemoryCacheSavingInterval,
	})
	if err != nil {
		t.Fatalf("cache.Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	mb := cache.NewMemoryBuffers(cfg.MemoryBufferSize, cfg.MaxMemoryCacheSize, cfg.ReadAheadBuffers, false)
	t.Cleanup(func() { mb.Close() })

	fake := driveapi.NewFakeClient()
	eng := NewEngine(EngineOptions{
		Config:     cfg,
		Store:      store,
		MemBuf:     mb,
		Client:     fake,
		Mountpoint: "/mnt/gdrive",
	})
	return eng, fake
}

func TestEngineCRUDAndCacheHits(t *testing.T) {
	ctx := context.Background()
	eng, fake := newTestEngine(t, nil)

	fake.SeedFile(&driveapi.File{
		ID:       "f-hello",
		Name:     "hello.txt",
		MimeType: "text/plain",
		Parents:  []string{"root"},
	}, []byte("hello from drive"))

	// First ReadDir populates cache.
	entries, err := eng.ReadDir(ctx, "/")
	if err != nil {
		t.Fatalf("ReadDir(/): %v", err)
	}
	if len(entries) != 1 || entries[0].Path != "/hello.txt" {
		t.Fatalf("ReadDir(/) = %+v, want [/hello.txt]", entries)
	}
	listCalls1, _ := fake.Stats()

	// Second ReadDir and GetResource must hit hot in-memory cache with 0 API calls.
	if _, err := eng.ReadDir(ctx, "/"); err != nil {
		t.Fatalf("cached ReadDir: %v", err)
	}
	res, err := eng.GetResource(ctx, "/hello.txt")
	if err != nil {
		t.Fatalf("cached GetResource: %v", err)
	}
	listCalls2, _ := fake.Stats()
	if listCalls2 != listCalls1 {
		t.Fatalf("expected 0 extra ListFiles calls on cache hit, got %d -> %d", listCalls1, listCalls2)
	}

	// First read downloads once; second read hits disk cache with 0 downloads.
	buf := make([]byte, 64)
	n, err := eng.ReadFile(ctx, res, buf, 0)
	if err != nil || string(buf[:n]) != "hello from drive" {
		t.Fatalf("ReadFile = (%q, %v)", string(buf[:n]), err)
	}
	_, dl1 := fake.Stats()
	n, err = eng.ReadFile(ctx, res, buf, 0)
	if err != nil || string(buf[:n]) != "hello from drive" {
		t.Fatalf("second ReadFile = (%q, %v)", string(buf[:n]), err)
	}
	_, dl2 := fake.Stats()
	if dl2 != dl1 {
		t.Fatalf("expected 0 extra Download calls on disk cache hit, got %d -> %d", dl1, dl2)
	}

	// Create, write, upload, verify remote bytes.
	created, err := eng.CreateNode(ctx, "/", "notes.txt", 0o644, false)
	if err != nil {
		t.Fatalf("CreateNode: %v", err)
	}
	if _, err := eng.WriteFile(ctx, created, []byte("go fuse daemon"), 0); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := eng.UploadIfDirty(ctx, created.ID); err != nil {
		t.Fatalf("UploadIfDirty: %v", err)
	}
	remoteBytes, ok := fake.Content(created.RemoteID)
	if !ok || string(remoteBytes) != "go fuse daemon" {
		t.Fatalf("remote content = (%q, %v), want %q", string(remoteBytes), ok, "go fuse daemon")
	}

	// Truncate and upload.
	if err := eng.TruncateFile(ctx, created, 7); err != nil {
		t.Fatalf("TruncateFile: %v", err)
	}
	if err := eng.UploadIfDirty(ctx, created.ID); err != nil {
		t.Fatalf("UploadIfDirty after truncate: %v", err)
	}
	remoteBytes, _ = fake.Content(created.RemoteID)
	if string(remoteBytes) != "go fuse" {
		t.Fatalf("truncated remote content = %q, want %q", string(remoteBytes), "go fuse")
	}

	// Mkdir + Rename move + Rmdir non-empty check + Unlink + Rmdir.
	if _, err := eng.CreateNode(ctx, "/", "sub", 0o755, true); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := eng.Rename(ctx, "/notes.txt", "/sub/moved.txt"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if _, err := eng.GetResource(ctx, "/sub/moved.txt"); err != nil {
		t.Fatalf("GetResource(/sub/moved.txt): %v", err)
	}
	if err := eng.Remove(ctx, "/sub", true); err != syscall.ENOTEMPTY {
		t.Fatalf("Remove non-empty dir err = %v, want ENOTEMPTY", err)
	}
	if err := eng.Remove(ctx, "/sub/moved.txt", false); err != nil {
		t.Fatalf("Unlink: %v", err)
	}
	if err := eng.Remove(ctx, "/sub", true); err != nil {
		t.Fatalf("Rmdir empty: %v", err)
	}
}

func TestEngineMetadataChangesReplay(t *testing.T) {
	ctx := context.Background()
	eng, fake := newTestEngine(t, func(c *config.Config) {
		c.MetadataCacheTime = 0 // force change poll on every RefreshMetadata
	})

	f1 := fake.SeedFile(&driveapi.File{
		ID:       "f-1",
		Name:     "doc.txt",
		MimeType: "text/plain",
		Parents:  []string{"root"},
	}, []byte("v1"))

	if _, err := eng.ReadDir(ctx, "/"); err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	res, err := eng.GetResource(ctx, "/doc.txt")
	if err != nil {
		t.Fatalf("GetResource: %v", err)
	}
	buf := make([]byte, 16)
	n, _ := eng.ReadFile(ctx, res, buf, 0)
	if string(buf[:n]) != "v1" {
		t.Fatalf("got %q, want v1", string(buf[:n]))
	}

	// Mutate remotely via Drive API; next metadata refresh replays the change.
	if _, err := fake.UploadContent(ctx, f1.ID, strings.NewReader("v2-updated"), 10, "text/plain", "", nil); err != nil {
		t.Fatalf("remote UploadContent: %v", err)
	}
	// Ensure cache expiry ticks past 0s.
	time.Sleep(5 * time.Millisecond)
	res2, err := eng.GetResource(ctx, "/doc.txt")
	if err != nil {
		t.Fatalf("GetResource after remote change: %v", err)
	}
	n, err = eng.ReadFile(ctx, res2, buf, 0)
	if err != nil || string(buf[:n]) != "v2-updated" {
		t.Fatalf("ReadFile after remote change = (%q, %v), want v2-updated", string(buf[:n]), err)
	}
}

func TestEngineGoogleDocsDesktopAndExport(t *testing.T) {
	ctx := context.Background()
	eng, fake := newTestEngine(t, func(c *config.Config) {
		c.DocumentFormat = "desktop"
		c.SpreadsheetFormat = "xlsx"
	})

	fake.SeedFile(&driveapi.File{
		ID:          "gdoc-1",
		Name:        "Design Doc",
		MimeType:    "application/vnd.google-apps.document",
		Parents:     []string{"root"},
		WebViewLink: "https://docs.google.com/document/d/gdoc-1/edit",
	}, nil)
	fake.SeedFile(&driveapi.File{
		ID:       "gsheet-1",
		Name:     "Budget",
		MimeType: "application/vnd.google-apps.spreadsheet",
		Parents:  []string{"root"},
	}, nil)
	fake.SeedExport("gsheet-1", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", []byte("PK-xlsx-bytes"))

	if _, err := eng.ReadDir(ctx, "/"); err != nil {
		t.Fatalf("ReadDir: %v", err)
	}

	docRes, err := eng.GetResource(ctx, "/Design Doc.desktop")
	if err != nil {
		t.Fatalf("GetResource(Design Doc.desktop): %v", err)
	}
	buf := make([]byte, 512)
	n, err := eng.ReadFile(ctx, docRes, buf, 0)
	if err != nil || !strings.Contains(string(buf[:n]), "URL=https://docs.google.com/document/d/gdoc-1/edit") {
		t.Fatalf("desktop entry = %q, err=%v", string(buf[:n]), err)
	}

	sheetRes, err := eng.GetResource(ctx, "/Budget.xlsx")
	if err != nil {
		t.Fatalf("GetResource(Budget.xlsx): %v", err)
	}
	n, err = eng.ReadFile(ctx, sheetRes, buf, 0)
	if err != nil || string(buf[:n]) != "PK-xlsx-bytes" {
		t.Fatalf("sheet export = %q, err=%v", string(buf[:n]), err)
	}
}

func TestEngineDuplicateFilenameDisambiguation(t *testing.T) {
	ctx := context.Background()
	eng, fake := newTestEngine(t, nil)

	fake.SeedFile(&driveapi.File{
		ID:                "id-alpha",
		Name:              "dup.txt",
		FullFileExtension: "txt",
		MimeType:          "text/plain",
		Parents:           []string{"root"},
	}, []byte("a"))
	fake.SeedFile(&driveapi.File{
		ID:                "id-beta",
		Name:              "dup.txt",
		FullFileExtension: "txt",
		MimeType:          "text/plain",
		Parents:           []string{"root"},
	}, []byte("b"))

	kids, err := eng.ReadDir(ctx, "/")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(kids) != 2 {
		t.Fatalf("got %d entries, want 2", len(kids))
	}
	if kids[0].Path == kids[1].Path {
		t.Fatalf("duplicate paths not disambiguated: %q", kids[0].Path)
	}
	for _, k := range kids {
		if !strings.HasSuffix(path.Base(k.Path), ".txt") {
			t.Errorf("expected .txt extension preserved in %q", k.Path)
		}
	}
}

func TestEngineXattrsChmodSymlinkAndMvKeepTarget(t *testing.T) {
	ctx := context.Background()
	eng, fake := newTestEngine(t, func(c *config.Config) {
		c.MvKeepTarget = true
	})

	f1, err := eng.CreateNode(ctx, "/", "src.txt", 0o644, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.WriteFile(ctx, f1, []byte("new-payload"), 0); err != nil {
		t.Fatal(err)
	}
	if err := eng.UploadIfDirty(ctx, f1.ID); err != nil {
		t.Fatal(err)
	}

	f2, err := eng.CreateNode(ctx, "/", "dst.txt", 0o644, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Chmod(ctx, f2, 0o600); err != nil {
		t.Fatalf("Chmod: %v", err)
	}
	if err := eng.Setxattr(ctx, f2, "user.tag", []byte("v1"), 0); err != nil {
		t.Fatalf("Setxattr: %v", err)
	}
	val, err := eng.Getxattr(f2, "user.tag")
	if err != nil || string(val) != "v1" {
		t.Fatalf("Getxattr = (%q, %v), want v1", string(val), err)
	}
	if err := eng.Removexattr(ctx, f2, "user.tag"); err != nil {
		t.Fatalf("Removexattr: %v", err)
	}

	// Symlink to external path uses appProperty "l".
	linkRes, err := eng.Symlink(ctx, "/", "ext-link", "/etc/hosts")
	if err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	target, err := eng.Readlink(ctx, linkRes)
	if err != nil || target != "/etc/hosts" {
		t.Fatalf("Readlink = (%q, %v), want /etc/hosts", target, err)
	}

	// Rename with mv_keep_target keeps dst.txt's remote ID while overwriting content.
	dstRemoteID := f2.RemoteID
	if err := eng.Rename(ctx, "/src.txt", "/dst.txt"); err != nil {
		t.Fatalf("Rename mv_keep_target: %v", err)
	}
	gotBytes, _ := fake.Content(dstRemoteID)
	if string(gotBytes) != "new-payload" {
		t.Fatalf("dst content after mv_keep_target = %q, want new-payload", string(gotBytes))
	}
}

func TestEngineStreamingLargeFile(t *testing.T) {
	ctx := context.Background()
	eng, fake := newTestEngine(t, func(c *config.Config) {
		c.StreamLargeFiles = true
		c.LargeFileThresholdMB = 0 // treat any >0 byte file as large
		c.MemoryBufferSize = 128 * 1024
		c.MaxMemoryCacheSize = 512 * 1024
		c.ReadAheadBuffers = 1
	})

	data := make([]byte, 300*1024)
	for i := range data {
		data[i] = byte(i % 239)
	}
	fake.SeedFile(&driveapi.File{
		ID:       "big-stream",
		Name:     "video.bin",
		MimeType: "application/octet-stream",
		Parents:  []string{"root"},
	}, data)

	if _, err := eng.ReadDir(ctx, "/"); err != nil {
		t.Fatal(err)
	}
	res, err := eng.GetResource(ctx, "/video.bin")
	if err != nil {
		t.Fatal(err)
	}

	out := make([]byte, 8192)
	n, err := eng.ReadFile(ctx, res, out, 150*1024)
	if err != nil || n != len(out) {
		t.Fatalf("streaming ReadFile = (%d, %v)", n, err)
	}
	for i := range out {
		if out[i] != data[150*1024+i] {
			t.Fatalf("mismatch at %d: got %d want %d", i, out[i], data[150*1024+i])
		}
	}
	// Streamed file must not be downloaded into the disk cache.
	if _, err := os.Stat(eng.Store().ContentPath("big-stream")); !os.IsNotExist(err) {
		t.Fatalf("streamed large file should not be cached on disk")
	}
}
