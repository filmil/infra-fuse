// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"context"
	"io"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/filmil/infra-fuse/internal/gdrive/cache"
	davclient "github.com/filmil/infra-fuse/internal/webdav/client"
	"github.com/filmil/infra-fuse/internal/webdav/config"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

type fakeDAVClient struct {
	mu    sync.Mutex
	files map[string][]byte
	dirs  map[string]bool
}

func newFakeDAVClient() *fakeDAVClient {
	return &fakeDAVClient{
		files: map[string][]byte{"/hello.txt": []byte("hello webdav")},
		dirs:  map[string]bool{"/": true, "/sub": true},
	}
}

func (f *fakeDAVClient) Probe(_ context.Context) error { return nil }

func (f *fakeDAVClient) Stat(_ context.Context, relPath string) (*davclient.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := path.Clean("/" + relPath)
	if f.dirs[p] {
		return &davclient.Entry{Name: path.Base(p), Path: p, IsDir: true, ModTime: time.Now().UTC()}, nil
	}
	if data, ok := f.files[p]; ok {
		return &davclient.Entry{Name: path.Base(p), Path: p, Size: int64(len(data)), ModTime: time.Now().UTC()}, nil
	}
	return nil, davclient.ErrNotFound
}

func (f *fakeDAVClient) ListDir(_ context.Context, relPath string) ([]davclient.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := path.Clean("/" + relPath)
	if !f.dirs[p] {
		return nil, davclient.ErrNotFound
	}
	var out []davclient.Entry
	for d := range f.dirs {
		if d != p && path.Dir(d) == p {
			out = append(out, davclient.Entry{Name: path.Base(d), Path: d, IsDir: true, ModTime: time.Now().UTC()})
		}
	}
	for fp, data := range f.files {
		if path.Dir(fp) == p {
			out = append(out, davclient.Entry{Name: path.Base(fp), Path: fp, Size: int64(len(data)), ModTime: time.Now().UTC()})
		}
	}
	return out, nil
}

func (f *fakeDAVClient) Download(_ context.Context, relPath string, dst io.Writer) (int64, error) {
	f.mu.Lock()
	data, ok := f.files[path.Clean("/"+relPath)]
	f.mu.Unlock()
	if !ok {
		return 0, davclient.ErrNotFound
	}
	n, err := dst.Write(data)
	return int64(n), err
}

func (f *fakeDAVClient) DownloadRange(_ context.Context, relPath string, start, end int64) ([]byte, error) {
	f.mu.Lock()
	data, ok := f.files[path.Clean("/"+relPath)]
	f.mu.Unlock()
	if !ok {
		return nil, davclient.ErrNotFound
	}
	if start >= int64(len(data)) {
		return nil, nil
	}
	if end >= int64(len(data)) {
		end = int64(len(data)) - 1
	}
	cp := make([]byte, end-start+1)
	copy(cp, data[start:end+1])
	return cp, nil
}

func (f *fakeDAVClient) Upload(_ context.Context, relPath string, r io.Reader, _ int64) error {
	payload, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	f.mu.Lock()
	f.files[path.Clean("/"+relPath)] = payload
	f.mu.Unlock()
	return nil
}

func (f *fakeDAVClient) Mkdir(_ context.Context, relPath string) error {
	f.mu.Lock()
	f.dirs[path.Clean("/"+relPath)] = true
	f.mu.Unlock()
	return nil
}

func (f *fakeDAVClient) Delete(_ context.Context, relPath string) error {
	f.mu.Lock()
	p := path.Clean("/" + relPath)
	delete(f.files, p)
	delete(f.dirs, p)
	f.mu.Unlock()
	return nil
}

func (f *fakeDAVClient) Move(_ context.Context, fromPath, toPath string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	from := path.Clean("/" + fromPath)
	to := path.Clean("/" + toPath)
	data, ok := f.files[from]
	if !ok {
		return davclient.ErrNotFound
	}
	delete(f.files, from)
	f.files[to] = data
	return nil
}

func TestWebDAVEngineCRUDAndStatus(t *testing.T) {
	cacheDir := t.TempDir()
	store, err := cache.Open(cache.Options{CacheDir: cacheDir, Backend: cache.BackendSnapshot})
	if err != nil {
		t.Fatal(err)
	}
	fake := newFakeDAVClient()
	mcfg := &config.MountConfig{
		Name:                 "nas",
		MountSubdir:          "home-nas",
		URL:                  "https://nas.local/dav",
		CacheDir:             cacheDir,
		MetadataCacheTimeSec: 30,
		MetadataCacheBackend: cache.BackendSnapshot,
		MaxCacheSizeMB:       16,
	}
	eng := NewEngine(EngineOptions{Mount: mcfg, Store: store, Client: fake})
	defer eng.Shutdown()

	ctx := context.Background()
	entries, err := eng.ReadDir(ctx, "/")
	if err != nil || len(entries) != 2 {
		t.Fatalf("ReadDir(/) = (%d, %v), want 2", len(entries), err)
	}
	got, err := eng.ReadFile(ctx, "/hello.txt", 0, 64)
	if err != nil || string(got) != "hello webdav" {
		t.Fatalf("ReadFile = (%q, %v)", string(got), err)
	}
	if _, err := eng.Mkdir(ctx, "/notes"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if _, err := eng.CreateFile(ctx, "/notes/a.txt"); err != nil {
		t.Fatalf("CreateFile: %v", err)
	}
	if _, _, err := eng.WriteFile(ctx, "/notes/a.txt", 0, []byte("written to dav")); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := eng.FlushFile(ctx, "/notes/a.txt"); err != nil {
		t.Fatalf("FlushFile: %v", err)
	}
	if string(fake.files["/notes/a.txt"]) != "written to dav" {
		t.Fatalf("remote content = %q", string(fake.files["/notes/a.txt"]))
	}
	if err := eng.Rename(ctx, "/notes/a.txt", "/notes/b.txt"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if err := eng.Remove(ctx, "/notes/b.txt"); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	ffs := NewMultiFuseFS(MultiOptions{
		Mountpoint:      "/home/user/w",
		FuseControlPath: "/sys/fs/fuse/connections/88",
		CacheDir:        "/var/cache/infra-fuse/webdav",
		Mounts:          []EndpointMount{{Label: "home-nas", URL: mcfg.URL, Engine: eng, CacheDir: cacheDir}},
		Supervised:      true,
	})
	root, _ := ffs.Root()
	statusDir, err := root.(*fuseNode).Lookup(ctx, ".status")
	if err != nil {
		t.Fatal(err)
	}
	daemonNode, err := statusDir.(*fuseNode).Lookup(ctx, "daemon")
	if err != nil {
		t.Fatal(err)
	}
	h, err := daemonNode.(*fuseNode).Open(ctx, &fuse.OpenRequest{Flags: fuse.OpenReadOnly}, &fuse.OpenResponse{})
	if err != nil {
		t.Fatal(err)
	}
	var resp fuse.ReadResponse
	if err := h.(*fuseHandle).Read(ctx, &fuse.ReadRequest{Size: 4096}, &resp); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(resp.Data), "fuse_control_path: /sys/fs/fuse/connections/88") ||
		!strings.Contains(string(resp.Data), "cache_dir: /var/cache/infra-fuse/webdav") {
		t.Fatalf("daemon status missing fuse_control_path or cache_dir:\n%s", string(resp.Data))
	}
}
