// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"context"
	"io"
	"path"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	cloudclient "github.com/filmil/infra-fuse/internal/cloud/client"
	"github.com/filmil/infra-fuse/internal/cloud/config"
	"github.com/filmil/infra-fuse/internal/gdrive/cache"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

type fakeObjectStore struct {
	mu      sync.Mutex
	buckets map[string]map[string][]byte
}

func newFakeObjectStore() *fakeObjectStore {
	return &fakeObjectStore{
		buckets: map[string]map[string][]byte{
			"assets": {
				"hello.txt":      []byte("hello cloud object"),
				"dir/nested.txt": []byte("nested value"),
			},
		},
	}
}

func (f *fakeObjectStore) ListBuckets(_ context.Context) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for b := range f.buckets {
		out = append(out, b)
	}
	sort.Strings(out)
	return out, nil
}

func (f *fakeObjectStore) ListObjects(_ context.Context, bucket, prefix string) (*cloudclient.ListResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	objs, ok := f.buckets[bucket]
	if !ok {
		return nil, cloudclient.ErrNotFound
	}
	res := &cloudclient.ListResult{}
	seenDirs := make(map[string]bool)
	for k, v := range objs {
		if !strings.HasPrefix(k, prefix) || k == prefix {
			continue
		}
		rest := strings.TrimPrefix(k, prefix)
		if idx := strings.IndexByte(rest, '/'); idx >= 0 {
			d := rest[:idx]
			if d != "" && !seenDirs[d] {
				seenDirs[d] = true
				res.Dirs = append(res.Dirs, d)
			}
			continue
		}
		res.Objects = append(res.Objects, cloudclient.ObjectInfo{
			Key: k, Name: path.Base(k), Size: int64(len(v)), ModTime: time.Now().UTC(),
		})
	}
	return res, nil
}

func (f *fakeObjectStore) StatObject(_ context.Context, bucket, key string) (*cloudclient.ObjectInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	objs, ok := f.buckets[bucket]
	if !ok {
		return nil, cloudclient.ErrNotFound
	}
	data, ok := objs[key]
	if !ok {
		return nil, cloudclient.ErrNotFound
	}
	return &cloudclient.ObjectInfo{
		Key: key, Name: path.Base(key), IsDir: strings.HasSuffix(key, "/"), Size: int64(len(data)), ModTime: time.Now().UTC(),
	}, nil
}

func (f *fakeObjectStore) GetObject(_ context.Context, bucket, key string, dst io.Writer) (int64, error) {
	f.mu.Lock()
	data, ok := f.buckets[bucket][key]
	f.mu.Unlock()
	if !ok {
		return 0, cloudclient.ErrNotFound
	}
	n, err := dst.Write(data)
	return int64(n), err
}

func (f *fakeObjectStore) GetObjectRange(_ context.Context, bucket, key string, start, end int64) ([]byte, error) {
	f.mu.Lock()
	data, ok := f.buckets[bucket][key]
	f.mu.Unlock()
	if !ok {
		return nil, cloudclient.ErrNotFound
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

func (f *fakeObjectStore) PutObject(_ context.Context, bucket, key string, r io.Reader, _ int64) error {
	payload, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	f.mu.Lock()
	if f.buckets[bucket] == nil {
		f.buckets[bucket] = make(map[string][]byte)
	}
	f.buckets[bucket][key] = payload
	f.mu.Unlock()
	return nil
}

func (f *fakeObjectStore) DeleteObject(_ context.Context, bucket, key string) error {
	f.mu.Lock()
	delete(f.buckets[bucket], key)
	f.mu.Unlock()
	return nil
}

func (f *fakeObjectStore) CopyObject(_ context.Context, bucket, srcKey, dstKey string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, ok := f.buckets[bucket][srcKey]
	if !ok {
		return cloudclient.ErrNotFound
	}
	f.buckets[bucket][dstKey] = append([]byte(nil), data...)
	return nil
}

func TestCloudEngineBucketsCRUDStreamingAndWritebackLimit(t *testing.T) {
	cacheDir := t.TempDir()
	store, err := cache.Open(cache.Options{CacheDir: cacheDir, Backend: cache.BackendSnapshot})
	if err != nil {
		t.Fatal(err)
	}
	fake := newFakeObjectStore()
	prof := &config.ProfileConfig{
		Name:                 "r2prod",
		MountSubdir:          "r2",
		Provider:             config.ProviderR2,
		Endpoint:             "https://r2.example.com",
		CacheDir:             cacheDir,
		MetadataCacheTimeSec: 60,
		MetadataCacheBackend: cache.BackendSnapshot,
		MaxCacheSizeMB:       16,
		MaxWritebackCacheMB:  1,
		StreamLargeFiles:     true,
		LargeFileThresholdMB: 16,
		MemoryBufferSize:     128 * 1024,
		MaxMemoryCacheSize:   512 * 1024,
		ReadAheadBuffers:     2,
	}
	eng := NewEngine(EngineOptions{
		Profile: prof,
		Store:   store,
		MemBuf:  cache.NewMemoryBuffers(prof.MemoryBufferSize, prof.MaxMemoryCacheSize, prof.ReadAheadBuffers, false),
		Client:  fake,
	})
	defer eng.Shutdown()

	ctx := context.Background()
	buckets, err := eng.ReadDir(ctx, "/")
	if err != nil || len(buckets) != 1 || buckets[0].Name != "assets" {
		t.Fatalf("ReadDir(/) = (%+v, %v)", buckets, err)
	}
	entries, err := eng.ReadDir(ctx, "/assets")
	if err != nil || len(entries) != 2 {
		t.Fatalf("ReadDir(/assets) = (%d, %v), want 2", len(entries), err)
	}
	got, err := eng.ReadFile(ctx, "/assets/hello.txt", 0, 64)
	if err != nil || string(got) != "hello cloud object" {
		t.Fatalf("ReadFile = (%q, %v)", string(got), err)
	}
	if _, err := eng.CreateFile(ctx, "/assets/new.txt"); err != nil {
		t.Fatalf("CreateFile: %v", err)
	}
	if _, _, err := eng.WriteFile(ctx, "/assets/new.txt", 0, []byte("uploaded object")); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := eng.FlushFile(ctx, "/assets/new.txt"); err != nil {
		t.Fatalf("FlushFile: %v", err)
	}
	if string(fake.buckets["assets"]["new.txt"]) != "uploaded object" {
		t.Fatalf("remote object = %q", string(fake.buckets["assets"]["new.txt"]))
	}
	// Exceeding MaxWritebackCacheMB (1 MiB) returns ENOSPC.
	if _, _, err := eng.WriteFile(ctx, "/assets/new.txt", 2*1024*1024, []byte("x")); err != syscall.ENOSPC {
		t.Fatalf("expected ENOSPC when exceeding write-back limit, got %v", err)
	}
	if err := eng.Rename(ctx, "/assets/new.txt", "/assets/renamed.txt"); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if err := eng.Remove(ctx, "/assets/renamed.txt", false); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	ffs := NewMultiFuseFS(MultiOptions{
		Mountpoint:      "/home/user/cloud",
		FuseControlPath: "/sys/fs/fuse/connections/99",
		CacheDir:        "/var/cache/infra-fuse/cloud",
		Profiles:        []ProfileMount{{Label: "r2", Provider: "r2", Endpoint: prof.Endpoint, Engine: eng, CacheDir: cacheDir}},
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
	if !strings.Contains(string(resp.Data), "fuse_control_path: /sys/fs/fuse/connections/99") ||
		!strings.Contains(string(resp.Data), "cache_dir: /var/cache/infra-fuse/cloud") {
		t.Fatalf("daemon status missing fuse_control_path or cache_dir:\n%s", string(resp.Data))
	}
}
