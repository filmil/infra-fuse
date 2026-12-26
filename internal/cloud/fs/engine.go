// SPDX-License-Identifier: Apache-2.0

// Package fs implements the fortified multi-profile object-storage FUSE
// filesystem for cloud-fuse (<mountpoint>/<profile>/<bucket>/<key>), reusing
// infra-fuse's swappable metadata cache, bounded LRU disk cache, and streaming
// MemoryBuffers with HTTP Range read-ahead.
package fs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	cloudclient "github.com/filmil/infra-fuse/internal/cloud/client"
	"github.com/filmil/infra-fuse/internal/cloud/config"
	"github.com/filmil/infra-fuse/internal/gdrive/cache"
	"github.com/golang/glog"
)

// ProfileStatus summarizes live runtime, cache, and write-back metrics for one profile.
type ProfileStatus struct {
	Name            string
	MountSubdir     string
	Provider        string
	Endpoint        string
	State           string
	ReadOnly        bool
	Buckets         []string
	ConfigPath      string
	CacheDir        string
	CacheBackend    string
	MetadataEntries int
	DiskCacheBytes  int64
	WritebackBytes  int64
	LastSync        time.Time
	LastError       string
}

// EngineOptions configures one cloud-fuse profile engine.
type EngineOptions struct {
	Profile *config.ProfileConfig
	Store   *cache.Store
	MemBuf  *cache.MemoryBuffers
	Client  cloudclient.ObjectStore
}

// Engine coordinates object-storage calls, shared metadata caching, bounded
// LRU read caching, streaming MemoryBuffers, and bounded write-back uploads
// for one cloud profile.
type Engine struct {
	profile *config.ProfileConfig
	store   *cache.Store
	memBuf  *cache.MemoryBuffers
	client  cloudclient.ObjectStore

	mu             sync.Mutex
	buckets        []string
	bucketsFetched time.Time
	dirtySizes     map[string]int64 // logicalPath -> dirty bytes
	writebackBytes int64
	lastSync       time.Time
	lastErr        string
	state          string
	closed         bool
}

// NewEngine constructs an Engine for a single cloud storage profile.
func NewEngine(opts EngineOptions) *Engine {
	e := &Engine{
		profile:    opts.Profile,
		store:      opts.Store,
		memBuf:     opts.MemBuf,
		client:     opts.Client,
		dirtySizes: make(map[string]int64),
		state:      "ready",
	}
	if len(opts.Profile.Buckets) > 0 {
		e.buckets = append([]string(nil), opts.Profile.Buckets...)
		sort.Strings(e.buckets)
	}
	return e
}

// Shutdown closes streaming buffers and flushes/closes the shared cache store.
func (e *Engine) Shutdown() {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.closed = true
	e.mu.Unlock()

	if e.memBuf != nil {
		e.memBuf.Close()
	}
	if e.store != nil {
		_ = e.store.Close()
	}
}

// StatusSnapshot returns profile status and cache metrics without network I/O.
func (e *Engine) StatusSnapshot() ProfileStatus {
	e.mu.Lock()
	st := e.state
	buckets := append([]string(nil), e.buckets...)
	wb := e.writebackBytes
	lastSync := e.lastSync
	lastErr := e.lastErr
	e.mu.Unlock()

	var diskBytes int64
	if m := e.store.SelectMetadata(); m != nil {
		diskBytes = m.CacheSize
	}
	return ProfileStatus{
		Name:            e.profile.Name,
		MountSubdir:     e.profile.EffectiveMountDir(),
		Provider:        e.profile.Provider,
		Endpoint:        e.profile.Endpoint,
		State:           st,
		ReadOnly:        e.profile.ReadOnly,
		Buckets:         buckets,
		ConfigPath:      e.profile.ConfigPath,
		CacheDir:        e.profile.CacheDir,
		CacheBackend:    e.store.BackendName(),
		MetadataEntries: e.store.ResourceCount(),
		DiskCacheBytes:  diskBytes,
		WritebackBytes:  wb,
		LastSync:        lastSync,
		LastError:       lastErr,
	}
}

func (e *Engine) recordOK() {
	e.mu.Lock()
	e.state = "ready"
	e.lastErr = ""
	e.lastSync = time.Now().UTC()
	e.mu.Unlock()
}

func (e *Engine) recordErr(err error) {
	if err == nil {
		return
	}
	e.mu.Lock()
	e.lastErr = err.Error()
	e.state = "degraded"
	e.mu.Unlock()
}

func (e *Engine) isFresh(r *cache.Resource) bool {
	if r.State == cache.StateToUpload || r.State == cache.StateUploading {
		return true
	}
	ttl := time.Duration(e.profile.MetadataCacheTimeSec) * time.Second
	if ttl <= 0 {
		return false
	}
	return time.Since(time.Unix(int64(r.LastUpdate), 0)) < ttl
}

// ListBuckets returns configured buckets or discovers them via the provider API.
func (e *Engine) ListBuckets(ctx context.Context) ([]string, error) {
	if len(e.profile.Buckets) > 0 {
		out := append([]string(nil), e.profile.Buckets...)
		sort.Strings(out)
		return out, nil
	}
	ttl := time.Duration(e.profile.MetadataCacheTimeSec) * time.Second
	e.mu.Lock()
	if len(e.buckets) > 0 && time.Since(e.bucketsFetched) < ttl {
		out := append([]string(nil), e.buckets...)
		e.mu.Unlock()
		return out, nil
	}
	e.mu.Unlock()

	listed, err := e.client.ListBuckets(ctx)
	if err != nil {
		e.recordErr(err)
		return nil, syscall.EIO
	}
	sort.Strings(listed)
	e.mu.Lock()
	e.buckets = append([]string(nil), listed...)
	e.bucketsFetched = time.Now()
	e.mu.Unlock()
	e.recordOK()
	return listed, nil
}

// splitBucketPath splits a profile-relative path ("/bucket/a/b") into
// (bucket, key). For "/" returns ("", ""); for "/bucket" returns ("bucket", "").
func splitBucketPath(relPath string) (string, string) {
	clean := strings.TrimPrefix(path.Clean("/"+relPath), "/")
	if clean == "" {
		return "", ""
	}
	b, k, _ := strings.Cut(clean, "/")
	return b, k
}

func cacheKey(relPath string) string {
	sum := sha256.Sum256([]byte(relPath))
	return "cld-" + hex.EncodeToString(sum[:12])
}

func (e *Engine) contentFilePath(r *cache.Resource) string {
	key := r.RemoteID
	if key == "" {
		key = cacheKey(r.Path)
	}
	return e.store.ContentPath(key)
}

// GetAttr returns metadata for a profile-relative path ("/", "/bucket", or "/bucket/key").
func (e *Engine) GetAttr(ctx context.Context, relPath string) (*cache.Resource, error) {
	clean := path.Clean("/" + relPath)
	now := float64(time.Now().Unix())
	if clean == "/" {
		return &cache.Resource{Path: "/", Name: "/", MimeType: cache.FolderMimeType, ModifiedTime: now}, nil
	}
	bucket, key := splitBucketPath(clean)
	if key == "" {
		buckets, err := e.ListBuckets(ctx)
		if err != nil {
			return nil, err
		}
		for _, b := range buckets {
			if b == bucket {
				return &cache.Resource{Path: "/" + bucket, Name: bucket, MimeType: cache.FolderMimeType, ModifiedTime: now}, nil
			}
		}
		return nil, syscall.ENOENT
	}

	if r := e.store.SelectByPath(clean, false); r != nil {
		if r.State == cache.StateNotFound {
			if e.isFresh(r) {
				return nil, syscall.ENOENT
			}
			e.store.DeleteNotFound(clean, false)
		} else if e.isFresh(r) {
			return r, nil
		}
	}

	// Try object stat first.
	info, err := e.client.StatObject(ctx, bucket, key)
	if err == nil {
		e.recordOK()
		mt := now
		if !info.ModTime.IsZero() {
			mt = float64(info.ModTime.Unix())
		}
		r := &cache.Resource{
			RemoteID:     cacheKey(clean),
			Name:         path.Base(clean),
			MimeType:     "application/octet-stream",
			Size:         info.Size,
			HasSize:      true,
			MD5Checksum:  info.ETag,
			ParentPath:   path.Dir(clean),
			Path:         clean,
			State:        cache.StateToDownload,
			LastUpdate:   now,
			ModifiedTime: mt,
			CreatedTime:  mt,
		}
		if existing := e.store.SelectByPath(clean, false); existing != nil {
			if existing.State == cache.StateSynchronized && existing.MD5Checksum != "" && existing.MD5Checksum == r.MD5Checksum {
				r.State = cache.StateSynchronized
			}
			r.ID = existing.ID
			_ = e.store.UpdateResource(r)
			return r, nil
		}
		ins, ierr := e.store.InsertResource(r)
		if ierr != nil {
			return r, nil
		}
		return ins, nil
	}
	if !errors.Is(err, cloudclient.ErrNotFound) {
		e.recordErr(err)
		return nil, syscall.EIO
	}

	// Check if key is a virtual directory (prefix with children or marker "key/").
	listed, lerr := e.client.ListObjects(ctx, bucket, key+"/")
	if lerr == nil && (len(listed.Dirs) > 0 || len(listed.Objects) > 0) {
		e.recordOK()
		r := &cache.Resource{
			RemoteID:     cacheKey(clean),
			Name:         path.Base(clean),
			MimeType:     cache.FolderMimeType,
			ParentPath:   path.Dir(clean),
			Path:         clean,
			State:        cache.StateToDownload,
			LastUpdate:   now,
			ModifiedTime: now,
			CreatedTime:  now,
		}
		ins, _ := e.store.InsertResource(r)
		if ins != nil {
			return ins, nil
		}
		return r, nil
	}
	if _, merr := e.client.StatObject(ctx, bucket, key+"/"); merr == nil {
		e.recordOK()
		r := &cache.Resource{
			RemoteID:     cacheKey(clean),
			Name:         path.Base(clean),
			MimeType:     cache.FolderMimeType,
			ParentPath:   path.Dir(clean),
			Path:         clean,
			State:        cache.StateToDownload,
			LastUpdate:   now,
			ModifiedTime: now,
			CreatedTime:  now,
		}
		ins, _ := e.store.InsertResource(r)
		if ins != nil {
			return ins, nil
		}
		return r, nil
	}

	_, _ = e.store.InsertResource(&cache.Resource{
		Path:       clean,
		ParentPath: path.Dir(clean),
		Name:       path.Base(clean),
		State:      cache.StateNotFound,
		LastUpdate: now,
	})
	return nil, syscall.ENOENT
}

// ReadDir lists buckets (for "/") or direct objects/prefixes (for "/bucket/...").
func (e *Engine) ReadDir(ctx context.Context, relPath string) ([]*cache.Resource, error) {
	clean := path.Clean("/" + relPath)
	now := float64(time.Now().Unix())
	if clean == "/" {
		buckets, err := e.ListBuckets(ctx)
		if err != nil {
			return nil, err
		}
		out := make([]*cache.Resource, 0, len(buckets))
		for _, b := range buckets {
			out = append(out, &cache.Resource{
				Name:         b,
				Path:         "/" + b,
				ParentPath:   "/",
				MimeType:     cache.FolderMimeType,
				ModifiedTime: now,
			})
		}
		return out, nil
	}

	dirRes := e.store.SelectByPath(clean, false)
	if dirRes != nil && dirRes.State == cache.StateSynchronized && e.isFresh(dirRes) {
		return e.store.SelectByParent(clean, false), nil
	}

	bucket, key := splitBucketPath(clean)
	prefix := ""
	if key != "" {
		prefix = key + "/"
	}
	listed, err := e.client.ListObjects(ctx, bucket, prefix)
	if err != nil {
		if errors.Is(err, cloudclient.ErrNotFound) {
			return nil, syscall.ENOENT
		}
		e.recordErr(err)
		return nil, syscall.EIO
	}
	e.recordOK()

	seen := make(map[string]bool)
	children := make([]*cache.Resource, 0, len(listed.Dirs)+len(listed.Objects))
	for _, d := range listed.Dirs {
		if seen[d] {
			continue
		}
		seen[d] = true
		cp := path.Join(clean, d)
		children = append(children, &cache.Resource{
			RemoteID:     cacheKey(cp),
			Name:         d,
			MimeType:     cache.FolderMimeType,
			ParentPath:   clean,
			Path:         cp,
			State:        cache.StateToDownload,
			LastUpdate:   now,
			ModifiedTime: now,
			CreatedTime:  now,
		})
	}
	for _, obj := range listed.Objects {
		if seen[obj.Name] {
			continue
		}
		seen[obj.Name] = true
		cp := path.Join(clean, obj.Name)
		mt := now
		if !obj.ModTime.IsZero() {
			mt = float64(obj.ModTime.Unix())
		}
		r := &cache.Resource{
			RemoteID:     cacheKey(cp),
			Name:         obj.Name,
			MimeType:     "application/octet-stream",
			Size:         obj.Size,
			HasSize:      true,
			MD5Checksum:  obj.ETag,
			ParentPath:   clean,
			Path:         cp,
			State:        cache.StateToDownload,
			LastUpdate:   now,
			ModifiedTime: mt,
			CreatedTime:  mt,
		}
		if existing := e.store.SelectByPath(cp, false); existing != nil {
			if existing.State == cache.StateSynchronized && existing.MD5Checksum != "" && existing.MD5Checksum == r.MD5Checksum {
				r.State = cache.StateSynchronized
			}
		}
		children = append(children, r)
	}

	replaced, err := e.store.ReplaceDirectoryChildren(clean, false, children)
	if err != nil {
		glog.Warningf("cloud-fuse: ReplaceDirectoryChildren(%s): %v", clean, err)
		replaced = children
	}
	if dirRes != nil {
		dirRes.State = cache.StateSynchronized
		dirRes.LastUpdate = now
		_ = e.store.UpdateResource(dirRes)
	} else {
		_, _ = e.store.InsertResource(&cache.Resource{
			RemoteID:     cacheKey(clean),
			Name:         path.Base(clean),
			MimeType:     cache.FolderMimeType,
			ParentPath:   path.Dir(clean),
			Path:         clean,
			State:        cache.StateSynchronized,
			LastUpdate:   now,
			ModifiedTime: now,
			CreatedTime:  now,
		})
	}
	return replaced, nil
}

// ReadFile reads bytes using streaming MemoryBuffers with Range read-ahead for
// large objects or the bounded LRU disk cache otherwise.
func (e *Engine) ReadFile(ctx context.Context, relPath string, offset int64, size int) ([]byte, error) {
	clean := path.Clean("/" + relPath)
	r, err := e.GetAttr(ctx, clean)
	if err != nil {
		return nil, err
	}
	if r.IsFolder() {
		return nil, syscall.EISDIR
	}
	if r.Size == 0 || offset >= r.Size {
		return nil, nil
	}

	bucket, key := splitBucketPath(clean)
	threshold := int64(e.profile.LargeFileThresholdMB) * 1024 * 1024
	if e.profile.StreamLargeFiles && e.memBuf != nil && r.State == cache.StateToDownload && r.Size > threshold {
		dst := make([]byte, size)
		n, err := e.memBuf.ReadAt(ctx, r.RemoteID, r.Size, dst, offset, func(fctx context.Context, _ string, off, length int64) ([]byte, error) {
			end := off + length - 1
			if end >= r.Size {
				end = r.Size - 1
			}
			return e.client.GetObjectRange(fctx, bucket, key, off, end)
		})
		if err != nil {
			e.recordErr(err)
			return nil, syscall.EIO
		}
		e.recordOK()
		return dst[:n], nil
	}

	localPath, err := e.ensureLocalContent(ctx, r)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(localPath)
	if err != nil {
		return nil, syscall.EIO
	}
	defer f.Close()
	buf := make([]byte, size)
	n, readErr := f.ReadAt(buf, offset)
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return nil, syscall.EIO
	}
	return buf[:n], nil
}

func (e *Engine) ensureLocalContent(ctx context.Context, r *cache.Resource) (string, error) {
	localPath := e.contentFilePath(r)
	if r.State == cache.StateToUpload || r.State == cache.StateUploading || r.State == cache.StateSynchronized {
		if _, err := os.Stat(localPath); err == nil {
			return localPath, nil
		}
	}
	if err := os.MkdirAll(filepath.Dir(localPath), 0o700); err != nil {
		return "", syscall.EIO
	}
	bucket, key := splitBucketPath(r.Path)
	tmpPath := localPath + ".download"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return "", syscall.EIO
	}
	n, derr := e.client.GetObject(ctx, bucket, key, f)
	_ = f.Close()
	if derr != nil {
		_ = os.Remove(tmpPath)
		e.recordErr(derr)
		if errors.Is(derr, cloudclient.ErrNotFound) {
			return "", syscall.ENOENT
		}
		return "", syscall.EIO
	}
	if err := os.Rename(tmpPath, localPath); err != nil {
		_ = os.Remove(tmpPath)
		return "", syscall.EIO
	}
	maxBytes := int64(e.profile.MaxCacheSizeMB) * 1024 * 1024
	if maxBytes > 0 {
		e.store.ShrinkCache(maxBytes, n)
	}
	e.store.UpdateCacheSize(n)
	_ = e.store.UpdateResourceStateAndSize(r.ID, cache.StateSynchronized, n)
	e.recordOK()
	return localPath, nil
}

// WriteFile buffers writes locally subject to MaxWritebackCacheMB.
func (e *Engine) WriteFile(ctx context.Context, relPath string, offset int64, data []byte) (int, string, error) {
	if e.profile.ReadOnly {
		return 0, "", syscall.EROFS
	}
	clean := path.Clean("/" + relPath)
	_, key := splitBucketPath(clean)
	if key == "" {
		return 0, "", syscall.EISDIR
	}
	r, err := e.GetAttr(ctx, clean)
	if err != nil {
		return 0, "", err
	}
	if r.IsFolder() {
		return 0, "", syscall.EISDIR
	}

	projectedSize := r.Size
	if offset+int64(len(data)) > projectedSize {
		projectedSize = offset + int64(len(data))
	}
	if maxWB := int64(e.profile.MaxWritebackCacheMB) * 1024 * 1024; maxWB > 0 {
		e.mu.Lock()
		prev := e.dirtySizes[clean]
		if e.writebackBytes-prev+projectedSize > maxWB {
			e.mu.Unlock()
			return 0, "", syscall.ENOSPC
		}
		e.mu.Unlock()
	}

	localPath := e.contentFilePath(r)
	if r.State == cache.StateToDownload && r.Size > 0 {
		if _, err := e.ensureLocalContent(ctx, r); err != nil {
			return 0, "", err
		}
	} else if err := os.MkdirAll(filepath.Dir(localPath), 0o700); err != nil {
		return 0, "", syscall.EIO
	}
	f, err := os.OpenFile(localPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return 0, "", syscall.EIO
	}
	n, werr := f.WriteAt(data, offset)
	var newSize int64
	if info, serr := f.Stat(); serr == nil {
		newSize = info.Size()
	}
	_ = f.Close()
	if werr != nil {
		return 0, "", syscall.EIO
	}
	if newSize < offset+int64(n) {
		newSize = offset + int64(n)
	}

	e.mu.Lock()
	prev := e.dirtySizes[clean]
	e.dirtySizes[clean] = newSize
	e.writebackBytes += newSize - prev
	e.mu.Unlock()

	_ = e.store.UpdateResourceStateAndSize(r.ID, cache.StateToUpload, newSize)
	if e.memBuf != nil {
		e.memBuf.InvalidateFile(r.RemoteID)
	}
	return n, localPath, nil
}

// FlushFile uploads dirty local writes for relPath to object storage.
func (e *Engine) FlushFile(ctx context.Context, relPath string) error {
	clean := path.Clean("/" + relPath)
	r := e.store.SelectByPath(clean, false)
	if r == nil || r.State != cache.StateToUpload {
		return nil
	}
	return e.UploadLocalFile(ctx, clean, e.contentFilePath(r))
}

// UploadLocalFile uploads localPath to object storage at relPath (using
// multipart upload automatically when above MultipartThresholdMB).
func (e *Engine) UploadLocalFile(ctx context.Context, relPath, localPath string) error {
	if e.profile.ReadOnly {
		return syscall.EROFS
	}
	clean := path.Clean("/" + relPath)
	bucket, key := splitBucketPath(clean)
	if bucket == "" || key == "" {
		return syscall.EINVAL
	}
	f, err := os.Open(localPath)
	if err != nil {
		return fmt.Errorf("opening dirty cache file %s: %w", localPath, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if err := e.client.PutObject(ctx, bucket, key, f, info.Size()); err != nil {
		e.recordErr(err)
		return syscall.EIO
	}
	e.recordOK()

	e.mu.Lock()
	if prev, ok := e.dirtySizes[clean]; ok {
		e.writebackBytes -= prev
		if e.writebackBytes < 0 {
			e.writebackBytes = 0
		}
		delete(e.dirtySizes, clean)
	}
	e.mu.Unlock()

	now := float64(time.Now().Unix())
	if existing := e.store.SelectByPath(clean, false); existing != nil {
		existing.State = cache.StateSynchronized
		existing.Size = info.Size()
		existing.HasSize = true
		existing.LastUpdate = now
		existing.ModifiedTime = now
		_ = e.store.UpdateResource(existing)
	} else {
		_, _ = e.store.InsertResource(&cache.Resource{
			RemoteID:     cacheKey(clean),
			Name:         path.Base(clean),
			MimeType:     "application/octet-stream",
			Size:         info.Size(),
			HasSize:      true,
			ParentPath:   path.Dir(clean),
			Path:         clean,
			State:        cache.StateSynchronized,
			LastUpdate:   now,
			ModifiedTime: now,
			CreatedTime:  now,
		})
	}
	return nil
}

// CreateFile creates an empty object in the target bucket.
func (e *Engine) CreateFile(ctx context.Context, relPath string) (*cache.Resource, error) {
	if e.profile.ReadOnly {
		return nil, syscall.EROFS
	}
	clean := path.Clean("/" + relPath)
	bucket, key := splitBucketPath(clean)
	if bucket == "" || key == "" {
		return nil, syscall.EROFS
	}
	if err := e.client.PutObject(ctx, bucket, key, strings.NewReader(""), 0); err != nil {
		e.recordErr(err)
		return nil, syscall.EIO
	}
	e.recordOK()
	e.store.DeleteNotFound(clean, false)
	now := float64(time.Now().Unix())
	r := &cache.Resource{
		RemoteID:     cacheKey(clean),
		Name:         path.Base(clean),
		MimeType:     "application/octet-stream",
		Size:         0,
		HasSize:      true,
		ParentPath:   path.Dir(clean),
		Path:         clean,
		State:        cache.StateSynchronized,
		LastUpdate:   now,
		ModifiedTime: now,
		CreatedTime:  now,
	}
	localPath := e.contentFilePath(r)
	_ = os.MkdirAll(filepath.Dir(localPath), 0o700)
	_ = os.WriteFile(localPath, nil, 0o600)
	if existing := e.store.SelectByPath(clean, false); existing != nil {
		r.ID = existing.ID
		_ = e.store.UpdateResource(r)
		return r, nil
	}
	ins, err := e.store.InsertResource(r)
	if err != nil {
		return r, nil
	}
	return ins, nil
}

// Truncate resizes an object and flushes it to object storage.
func (e *Engine) Truncate(ctx context.Context, relPath string, size int64) error {
	if e.profile.ReadOnly {
		return syscall.EROFS
	}
	clean := path.Clean("/" + relPath)
	r, err := e.GetAttr(ctx, clean)
	if err != nil {
		return err
	}
	localPath := e.contentFilePath(r)
	if size > 0 && r.State == cache.StateToDownload {
		if _, err := e.ensureLocalContent(ctx, r); err != nil {
			return err
		}
	} else if err := os.MkdirAll(filepath.Dir(localPath), 0o700); err != nil {
		return syscall.EIO
	}
	f, err := os.OpenFile(localPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return syscall.EIO
	}
	terr := f.Truncate(size)
	_ = f.Close()
	if terr != nil {
		return syscall.EIO
	}
	_ = e.store.UpdateResourceStateAndSize(r.ID, cache.StateToUpload, size)
	return e.FlushFile(ctx, clean)
}

// Mkdir creates a zero-byte directory marker object ("key/") inside a bucket.
func (e *Engine) Mkdir(ctx context.Context, relPath string) (*cache.Resource, error) {
	if e.profile.ReadOnly {
		return nil, syscall.EROFS
	}
	clean := path.Clean("/" + relPath)
	bucket, key := splitBucketPath(clean)
	if bucket == "" || key == "" {
		return nil, syscall.EROFS
	}
	if err := e.client.PutObject(ctx, bucket, key+"/", strings.NewReader(""), 0); err != nil {
		e.recordErr(err)
		return nil, syscall.EIO
	}
	e.recordOK()
	e.store.DeleteNotFound(clean, false)
	now := float64(time.Now().Unix())
	r := &cache.Resource{
		RemoteID:     cacheKey(clean),
		Name:         path.Base(clean),
		MimeType:     cache.FolderMimeType,
		ParentPath:   path.Dir(clean),
		Path:         clean,
		State:        cache.StateSynchronized,
		LastUpdate:   now,
		ModifiedTime: now,
		CreatedTime:  now,
	}
	ins, err := e.store.InsertResource(r)
	if err != nil {
		return r, nil
	}
	return ins, nil
}

// ReadOnly reports whether this profile is mounted read-only.
func (e *Engine) ReadOnly() bool { return e.profile.ReadOnly }

// RemoveEntry deletes an object or directory marker from the bucket.
func (e *Engine) RemoveEntry(ctx context.Context, relPath string, isDir bool) error {
	return e.Remove(ctx, relPath, isDir)
}

// Remove deletes an object or directory marker from the bucket.
func (e *Engine) Remove(ctx context.Context, relPath string, isDir bool) error {
	if e.profile.ReadOnly {
		return syscall.EROFS
	}
	clean := path.Clean("/" + relPath)
	bucket, key := splitBucketPath(clean)
	if bucket == "" || key == "" {
		return syscall.EROFS
	}
	delKey := key
	if isDir {
		delKey = key + "/"
	}
	if err := e.client.DeleteObject(ctx, bucket, delKey); err != nil && !errors.Is(err, cloudclient.ErrNotFound) {
		e.recordErr(err)
		return syscall.EIO
	}
	e.recordOK()
	if existing := e.store.SelectByPath(clean, false); existing != nil {
		_ = os.Remove(e.contentFilePath(existing))
		_ = e.store.DeleteResource(existing.ID)
		if existing.IsFolder() {
			e.store.DeleteDescendants(clean, false)
		}
	}
	return nil
}

// Rename copies an object to its new key and deletes the old key within the same bucket.
func (e *Engine) Rename(ctx context.Context, oldRel, newRel string) error {
	if e.profile.ReadOnly {
		return syscall.EROFS
	}
	oldClean := path.Clean("/" + oldRel)
	newClean := path.Clean("/" + newRel)
	if oldClean == newClean {
		return nil
	}
	oldBucket, oldKey := splitBucketPath(oldClean)
	newBucket, newKey := splitBucketPath(newClean)
	if oldBucket == "" || oldKey == "" || oldBucket != newBucket || newKey == "" {
		return syscall.EXDEV
	}
	_ = e.FlushFile(ctx, oldClean)
	if err := e.client.CopyObject(ctx, oldBucket, oldKey, newKey); err != nil {
		if errors.Is(err, cloudclient.ErrNotFound) {
			return syscall.ENOENT
		}
		e.recordErr(err)
		return syscall.EIO
	}
	if err := e.client.DeleteObject(ctx, oldBucket, oldKey); err != nil {
		e.recordErr(err)
		return syscall.EIO
	}
	e.recordOK()
	if existing := e.store.SelectByPath(oldClean, false); existing != nil {
		oldLocal := e.contentFilePath(existing)
		_ = e.store.DeleteResource(existing.ID)
		if dest := e.store.SelectByPath(newClean, false); dest != nil {
			_ = e.store.DeleteResource(dest.ID)
		}
		e.store.DeleteNotFound(newClean, false)
		existing.ID = 0
		existing.Path = newClean
		existing.ParentPath = path.Dir(newClean)
		existing.Name = path.Base(newClean)
		existing.RemoteID = cacheKey(newClean)
		_ = os.Rename(oldLocal, e.contentFilePath(existing))
		_, _ = e.store.InsertResource(existing)
	}
	return nil
}
