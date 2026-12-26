// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"context"
	"fmt"
	"io"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/filmil/infra-fuse/internal/dropbox/api"
	"github.com/filmil/infra-fuse/internal/dropbox/config"
	"github.com/filmil/infra-fuse/internal/gdrive/cache"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

type fakeDropboxClient struct {
	mu      sync.Mutex
	files   map[string][]byte
	folders map[string]bool
	nextID  int
}

func newFakeDropboxClient() *fakeDropboxClient {
	return &fakeDropboxClient{
		files: map[string][]byte{
			"/hello.txt":      []byte("hello dropbox"),
			"/docs/guide.txt": []byte("0123456789abcdefghijklmnopqrstuvwxyz"),
		},
		folders: map[string]bool{
			"":      true,
			"/docs": true,
		},
	}
}

func (f *fakeDropboxClient) GetCurrentAccount(_ context.Context) (*api.AccountInfo, error) {
	return &api.AccountInfo{AccountID: "dbid:1", Email: "user@example.com"}, nil
}

func (f *fakeDropboxClient) ListFolder(_ context.Context, remotePath string, _ bool) (*api.ListFolderResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := strings.TrimRight(remotePath, "/")
	if !f.folders[p] {
		return nil, api.ErrNotFound
	}
	var entries []api.Entry
	now := time.Now().UTC()
	for folder := range f.folders {
		if folder == "" || folder == p {
			continue
		}
		if parentOf(folder) == p {
			entries = append(entries, api.Entry{
				Tag: "folder", ID: "id:" + folder, Name: path.Base(folder),
				PathLower: strings.ToLower(folder), PathDisplay: folder, ServerModified: now,
			})
		}
	}
	for file, data := range f.files {
		if parentOf(file) == p {
			entries = append(entries, api.Entry{
				Tag: "file", ID: "id:" + file, Name: path.Base(file),
				PathLower: strings.ToLower(file), PathDisplay: file, Size: int64(len(data)), ServerModified: now,
			})
		}
	}
	return &api.ListFolderResult{Entries: entries, Cursor: "cur-1"}, nil
}

func (f *fakeDropboxClient) ListFolderContinue(_ context.Context, cursor string) (*api.ListFolderResult, error) {
	return &api.ListFolderResult{Cursor: cursor}, nil
}

func (f *fakeDropboxClient) GetMetadata(_ context.Context, remotePath string) (*api.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := strings.TrimRight(remotePath, "/")
	if f.folders[p] {
		return &api.Entry{
			Tag: "folder", ID: "id:" + p, Name: path.Base(p),
			PathLower: strings.ToLower(p), PathDisplay: p, ServerModified: time.Now().UTC(),
		}, nil
	}
	if data, ok := f.files[p]; ok {
		return &api.Entry{
			Tag: "file", ID: "id:" + p, Name: path.Base(p),
			PathLower: strings.ToLower(p), PathDisplay: p, Size: int64(len(data)), ServerModified: time.Now().UTC(),
		}, nil
	}
	return nil, api.ErrNotFound
}

func (f *fakeDropboxClient) Download(_ context.Context, remotePath string, dst io.Writer) (int64, error) {
	f.mu.Lock()
	data, ok := f.files[strings.TrimRight(remotePath, "/")]
	f.mu.Unlock()
	if !ok {
		return 0, api.ErrNotFound
	}
	n, err := dst.Write(data)
	return int64(n), err
}

func (f *fakeDropboxClient) DownloadRange(_ context.Context, remotePath string, start, end int64) ([]byte, error) {
	f.mu.Lock()
	data, ok := f.files[strings.TrimRight(remotePath, "/")]
	f.mu.Unlock()
	if !ok {
		return nil, api.ErrNotFound
	}
	if start >= int64(len(data)) {
		return nil, nil
	}
	if end >= int64(len(data)) {
		end = int64(len(data)) - 1
	}
	out := make([]byte, end-start+1)
	copy(out, data[start:end+1])
	return out, nil
}

func (f *fakeDropboxClient) Upload(_ context.Context, remotePath string, r io.Reader, _ int64) (*api.Entry, error) {
	payload, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	p := strings.TrimRight(remotePath, "/")
	f.nextID++
	f.files[p] = payload
	return &api.Entry{
		Tag: "file", ID: fmt.Sprintf("id:%s-%d", p, f.nextID), Name: path.Base(p),
		PathLower: strings.ToLower(p), PathDisplay: p, Size: int64(len(payload)), ServerModified: time.Now().UTC(),
	}, nil
}

func (f *fakeDropboxClient) CreateFolder(_ context.Context, remotePath string) (*api.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := strings.TrimRight(remotePath, "/")
	f.folders[p] = true
	return &api.Entry{
		Tag: "folder", ID: "id:" + p, Name: path.Base(p),
		PathLower: strings.ToLower(p), PathDisplay: p, ServerModified: time.Now().UTC(),
	}, nil
}

func (f *fakeDropboxClient) Delete(_ context.Context, remotePath string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	p := strings.TrimRight(remotePath, "/")
	delete(f.files, p)
	delete(f.folders, p)
	return nil
}

func (f *fakeDropboxClient) Move(_ context.Context, fromPath, toPath string) (*api.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	from := strings.TrimRight(fromPath, "/")
	to := strings.TrimRight(toPath, "/")
	data, ok := f.files[from]
	if !ok {
		return nil, api.ErrNotFound
	}
	delete(f.files, from)
	f.files[to] = data
	return &api.Entry{
		Tag: "file", ID: "id:" + to, Name: path.Base(to),
		PathLower: strings.ToLower(to), PathDisplay: to, Size: int64(len(data)), ServerModified: time.Now().UTC(),
	}, nil
}

func parentOf(p string) string {
	d := path.Dir(p)
	if d == "/" || d == "." {
		return ""
	}
	return d
}

func TestDropboxEngineAllSharedCacheBackends(t *testing.T) {
	for _, backend := range []string{cache.BackendSQLite, cache.BackendSnapshot, cache.BackendSQLiteLRU} {
		t.Run(backend, func(t *testing.T) {
			cacheDir := t.TempDir()
			store, err := cache.Open(cache.Options{
				CacheDir:      cacheDir,
				Backend:       backend,
				InMemory:      true,
				LRUMaxEntries: 1000,
			})
			if err != nil {
				t.Fatalf("cache.Open(%s): %v", backend, err)
			}
			fake := newFakeDropboxClient()
			acct := &config.AccountConfig{
				Name:                 "personal",
				CacheDir:             cacheDir,
				MetadataCacheTimeSec: 60,
				MetadataCacheBackend: backend,
				MaxCacheSizeMB:       16,
				MemoryBufferSize:     128 * 1024,
				MaxMemoryCacheSize:   512 * 1024,
				ReadAheadBuffers:     2,
			}
			eng := NewEngine(EngineOptions{
				Account: acct,
				Store:   store,
				MemBuf:  cache.NewMemoryBuffers(acct.MemoryBufferSize, acct.MaxMemoryCacheSize, acct.ReadAheadBuffers, false),
				Client:  fake,
			})
			defer eng.Shutdown()

			ctx := context.Background()
			entries, err := eng.ReadDir(ctx, "/")
			if err != nil || len(entries) != 2 {
				t.Fatalf("ReadDir(/) = (%d, %v), want 2 entries", len(entries), err)
			}
			got, err := eng.ReadFile(ctx, "/hello.txt", 0, 64)
			if err != nil || string(got) != "hello dropbox" {
				t.Fatalf("ReadFile = (%q, %v)", string(got), err)
			}
			if _, err := eng.Mkdir(ctx, "/work"); err != nil {
				t.Fatalf("Mkdir: %v", err)
			}
			if _, err := eng.CreateFile(ctx, "/work/note.txt"); err != nil {
				t.Fatalf("CreateFile: %v", err)
			}
			if _, _, err := eng.WriteFile(ctx, "/work/note.txt", 0, []byte("saved to dropbox")); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			if err := eng.FlushFile(ctx, "/work/note.txt"); err != nil {
				t.Fatalf("FlushFile: %v", err)
			}
			if string(fake.files["/work/note.txt"]) != "saved to dropbox" {
				t.Fatalf("remote file content = %q", string(fake.files["/work/note.txt"]))
			}
			if err := eng.Rename(ctx, "/work/note.txt", "/work/renamed.txt"); err != nil {
				t.Fatalf("Rename: %v", err)
			}
			if err := eng.Remove(ctx, "/work/renamed.txt"); err != nil {
				t.Fatalf("Remove: %v", err)
			}
			st := eng.StatusSnapshot()
			if st.CacheBackend != backend {
				t.Errorf("StatusSnapshot.CacheBackend = %q, want %q", st.CacheBackend, backend)
			}
		})
	}
}

func TestMultiFuseFSSyntheticRootAndStatus(t *testing.T) {
	cacheDir := t.TempDir()
	store, err := cache.Open(cache.Options{CacheDir: cacheDir, Backend: cache.BackendSnapshot})
	if err != nil {
		t.Fatal(err)
	}
	acct := &config.AccountConfig{
		Name:                 "personal",
		MountSubdir:          "my-dropbox",
		CacheDir:             cacheDir,
		MetadataCacheTimeSec: 60,
		MetadataCacheBackend: cache.BackendSnapshot,
		MaxCacheSizeMB:       16,
	}
	eng := NewEngine(EngineOptions{Account: acct, Store: store, Client: newFakeDropboxClient()})
	defer eng.Shutdown()

	ffs := NewMultiFuseFS(MultiOptions{
		Mountpoint:      "/home/user/d",
		FuseControlPath: "/sys/fs/fuse/connections/77",
		CacheDir:        "/var/cache/infra-fuse/dropbox",
		Accounts:        []AccountMount{{Label: "my-dropbox", Engine: eng, CacheDir: cacheDir}},
		Supervised:      true,
		HangTimeout:     time.Minute,
	})

	ctx := context.Background()
	root, _ := ffs.Root()
	rootNode := root.(*fuseNode)
	dirents, err := rootNode.ReadDirAll(ctx)
	if err != nil {
		t.Fatalf("ReadDirAll(/): %v", err)
	}
	names := make(map[string]bool)
	for _, d := range dirents {
		names[d.Name] = true
	}
	for _, want := range []string{".status", "README.md", "AGENTS.md", "my-dropbox"} {
		if !names[want] {
			t.Errorf("root missing %q (got %v)", want, names)
		}
	}

	statusDir, err := rootNode.Lookup(ctx, ".status")
	if err != nil {
		t.Fatalf("Lookup(.status): %v", err)
	}
	daemonNode, err := statusDir.(*fuseNode).Lookup(ctx, "daemon")
	if err != nil {
		t.Fatalf("Lookup(daemon): %v", err)
	}
	h, err := daemonNode.(*fuseNode).Open(ctx, &fuse.OpenRequest{Flags: fuse.OpenReadOnly}, &fuse.OpenResponse{})
	if err != nil {
		t.Fatalf("Open(daemon): %v", err)
	}
	var resp fuse.ReadResponse
	if err := h.(*fuseHandle).Read(ctx, &fuse.ReadRequest{Size: 4096}, &resp); err != nil {
		t.Fatalf("Read(daemon): %v", err)
	}
	if !strings.Contains(string(resp.Data), "fuse_control_path: /sys/fs/fuse/connections/77") ||
		!strings.Contains(string(resp.Data), "cache_dir: /var/cache/infra-fuse/dropbox") {
		t.Fatalf("daemon status missing fuse_control_path or cache_dir:\n%s", string(resp.Data))
	}
}
