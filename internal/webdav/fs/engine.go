// SPDX-License-Identifier: Apache-2.0

// Package fs implements the fortified multi-endpoint FUSE filesystem for
// webdav-fuse, sharing infra-fuse's swappable metadata cache, bounded LRU disk
// cache, streaming MemoryBuffers, and pkg/supervise + pkg/journal fortification.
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
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/filmil/infra-fuse/internal/gdrive/cache"
	davclient "github.com/filmil/infra-fuse/internal/webdav/client"
	"github.com/filmil/infra-fuse/internal/webdav/config"
	"github.com/golang/glog"
)

// MountStatus summarizes the runtime state and cache metrics of one WebDAV endpoint.
type MountStatus struct {
	Name            string
	MountSubdir     string
	URL             string
	State           string
	ReadOnly        bool
	ConfigPath      string
	CacheDir        string
	CacheBackend    string
	MetadataEntries int
	DiskCacheBytes  int64
	LastSync        time.Time
	LastError       string
}

// EngineOptions configures a per-endpoint WebDAV filesystem engine.
type EngineOptions struct {
	Mount  *config.MountConfig
	Store  *cache.Store
	MemBuf *cache.MemoryBuffers
	Client davclient.Client
}

// Engine coordinates WebDAV HTTP requests, shared metadata caching, bounded
// LRU disk content caching, streaming Range reads, and write-back uploads.
type Engine struct {
	mount  *config.MountConfig
	store  *cache.Store
	memBuf *cache.MemoryBuffers
	client davclient.Client

	mu       sync.Mutex
	lastSync time.Time
	lastErr  string
	state    string
	closed   bool
}

// NewEngine constructs an Engine for one WebDAV endpoint.
func NewEngine(opts EngineOptions) *Engine {
	e := &Engine{
		mount:  opts.Mount,
		store:  opts.Store,
		memBuf: opts.MemBuf,
		client: opts.Client,
		state:  "ready",
	}
	e.ensureRootCached()
	return e
}

func (e *Engine) ensureRootCached() {
	if e.store.SelectByPath("/", false) != nil {
		return
	}
	now := float64(time.Now().Unix())
	_, _ = e.store.InsertResource(&cache.Resource{
		RemoteID:     "root",
		Name:         "/",
		MimeType:     cache.FolderMimeType,
		ParentPath:   "",
		Path:         "/",
		State:        cache.StateToDownload,
		LastUpdate:   now,
		ModifiedTime: now,
		CreatedTime:  now,
	})
}

// Shutdown flushes metadata and closes the cache store and streaming buffers.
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

// StatusSnapshot returns live endpoint metrics without network I/O.
func (e *Engine) StatusSnapshot() MountStatus {
	e.mu.Lock()
	st := e.state
	lastSync := e.lastSync
	lastErr := e.lastErr
	e.mu.Unlock()

	var diskBytes int64
	if m := e.store.SelectMetadata(); m != nil {
		diskBytes = m.CacheSize
	}
	return MountStatus{
		Name:            e.mount.Name,
		MountSubdir:     e.mount.EffectiveMountDir(),
		URL:             e.mount.URL,
		State:           st,
		ReadOnly:        e.mount.ReadOnly,
		ConfigPath:      e.mount.ConfigPath,
		CacheDir:        e.mount.CacheDir,
		CacheBackend:    e.store.BackendName(),
		MetadataEntries: e.store.ResourceCount(),
		DiskCacheBytes:  diskBytes,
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
	ttl := time.Duration(e.mount.MetadataCacheTimeSec) * time.Second
	if ttl <= 0 {
		return false
	}
	return time.Since(time.Unix(int64(r.LastUpdate), 0)) < ttl
}

func cacheKey(relPath string) string {
	sum := sha256.Sum256([]byte(relPath))
	return "dav-" + hex.EncodeToString(sum[:12])
}

func entryToResource(entry davclient.Entry, now float64) *cache.Resource {
	clean := path.Clean("/" + entry.Path)
	parent := path.Dir(clean)
	if clean == "/" {
		parent = ""
	}
	mime := "application/octet-stream"
	if entry.IsDir {
		mime = cache.FolderMimeType
	} else if entry.ContentType != "" {
		mime = entry.ContentType
	}
	mt := now
	if !entry.ModTime.IsZero() {
		mt = float64(entry.ModTime.Unix())
	}
	return &cache.Resource{
		RemoteID:     cacheKey(clean),
		Name:         path.Base(clean),
		MimeType:     mime,
		Size:         entry.Size,
		HasSize:      !entry.IsDir,
		MD5Checksum:  entry.ETag,
		ParentPath:   parent,
		Path:         clean,
		State:        cache.StateToDownload,
		LastUpdate:   now,
		ModifiedTime: mt,
		CreatedTime:  mt,
	}
}

func (e *Engine) contentFilePath(r *cache.Resource) string {
	key := r.RemoteID
	if key == "" {
		key = cacheKey(r.Path)
	}
	return e.store.ContentPath(key)
}

// GetAttr returns metadata for relPath, consulting the cache before PROPFIND.
func (e *Engine) GetAttr(ctx context.Context, relPath string) (*cache.Resource, error) {
	clean := path.Clean("/" + relPath)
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
	if clean == "/" {
		e.ensureRootCached()
		return e.store.SelectByPath("/", false), nil
	}

	entry, err := e.client.Stat(ctx, clean)
	if err != nil {
		if errors.Is(err, davclient.ErrNotFound) {
			now := float64(time.Now().Unix())
			_, _ = e.store.InsertResource(&cache.Resource{
				Path:       clean,
				ParentPath: path.Dir(clean),
				Name:       path.Base(clean),
				State:      cache.StateNotFound,
				LastUpdate: now,
			})
			return nil, syscall.ENOENT
		}
		e.recordErr(err)
		return nil, syscall.EIO
	}
	e.recordOK()
	now := float64(time.Now().Unix())
	r := entryToResource(*entry, now)
	if existing := e.store.SelectByPath(clean, false); existing != nil {
		if existing.State == cache.StateSynchronized && existing.MD5Checksum != "" && existing.MD5Checksum == r.MD5Checksum {
			r.State = cache.StateSynchronized
		}
		r.ID = existing.ID
		_ = e.store.UpdateResource(r)
		return r, nil
	}
	inserted, err := e.store.InsertResource(r)
	if err != nil {
		return r, nil
	}
	return inserted, nil
}

// ReadDir lists directory children via cache or WebDAV PROPFIND Depth: 1.
func (e *Engine) ReadDir(ctx context.Context, relPath string) ([]*cache.Resource, error) {
	clean := path.Clean("/" + relPath)
	dirRes := e.store.SelectByPath(clean, false)
	if dirRes != nil && dirRes.State == cache.StateSynchronized && e.isFresh(dirRes) {
		return e.store.SelectByParent(clean, false), nil
	}

	entries, err := e.client.ListDir(ctx, clean)
	if err != nil {
		if errors.Is(err, davclient.ErrNotFound) {
			return nil, syscall.ENOENT
		}
		e.recordErr(err)
		return nil, syscall.EIO
	}
	e.recordOK()

	now := float64(time.Now().Unix())
	children := make([]*cache.Resource, 0, len(entries))
	for _, entry := range entries {
		r := entryToResource(entry, now)
		if existing := e.store.SelectByPath(r.Path, false); existing != nil {
			if existing.State == cache.StateSynchronized && existing.MD5Checksum != "" && existing.MD5Checksum == r.MD5Checksum {
				r.State = cache.StateSynchronized
			}
		}
		children = append(children, r)
	}
	replaced, err := e.store.ReplaceDirectoryChildren(clean, false, children)
	if err != nil {
		glog.Warningf("webdav-fuse: cache ReplaceDirectoryChildren(%s): %v", clean, err)
		replaced = children
	}
	if dirRes != nil {
		dirRes.State = cache.StateSynchronized
		dirRes.LastUpdate = now
		_ = e.store.UpdateResource(dirRes)
	}
	return replaced, nil
}

// ReadFile reads bytes from relPath via streaming MemoryBuffers (for large
// files) or the bounded LRU disk content cache.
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

	threshold := int64(e.mount.LargeFileThresholdMB) * 1024 * 1024
	if e.mount.StreamLargeFiles && e.memBuf != nil && r.State == cache.StateToDownload && r.Size > threshold {
		dst := make([]byte, size)
		n, err := e.memBuf.ReadAt(ctx, r.RemoteID, r.Size, dst, offset, func(fctx context.Context, _ string, off, length int64) ([]byte, error) {
			end := off + length - 1
			if end >= r.Size {
				end = r.Size - 1
			}
			return e.client.DownloadRange(fctx, clean, off, end)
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
	tmpPath := localPath + ".download"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return "", syscall.EIO
	}
	n, derr := e.client.Download(ctx, r.Path, f)
	_ = f.Close()
	if derr != nil {
		_ = os.Remove(tmpPath)
		e.recordErr(derr)
		if errors.Is(derr, davclient.ErrNotFound) {
			return "", syscall.ENOENT
		}
		return "", syscall.EIO
	}
	if err := os.Rename(tmpPath, localPath); err != nil {
		_ = os.Remove(tmpPath)
		return "", syscall.EIO
	}
	maxBytes := int64(e.mount.MaxCacheSizeMB) * 1024 * 1024
	if maxBytes > 0 {
		e.store.ShrinkCache(maxBytes, n)
	}
	e.store.UpdateCacheSize(n)
	_ = e.store.UpdateResourceStateAndSize(r.ID, cache.StateSynchronized, n)
	e.recordOK()
	return localPath, nil
}

// WriteFile writes bytes locally and marks the resource StateToUpload.
func (e *Engine) WriteFile(ctx context.Context, relPath string, offset int64, data []byte) (int, string, error) {
	if e.mount.ReadOnly {
		return 0, "", syscall.EROFS
	}
	clean := path.Clean("/" + relPath)
	r, err := e.GetAttr(ctx, clean)
	if err != nil {
		return 0, "", err
	}
	if r.IsFolder() {
		return 0, "", syscall.EISDIR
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
	_ = e.store.UpdateResourceStateAndSize(r.ID, cache.StateToUpload, newSize)
	if e.memBuf != nil {
		e.memBuf.InvalidateFile(r.RemoteID)
	}
	return n, localPath, nil
}

// FlushFile uploads dirty local writes for relPath to the WebDAV server.
func (e *Engine) FlushFile(ctx context.Context, relPath string) error {
	clean := path.Clean("/" + relPath)
	r := e.store.SelectByPath(clean, false)
	if r == nil || r.State != cache.StateToUpload {
		return nil
	}
	return e.UploadLocalFile(ctx, clean, e.contentFilePath(r))
}

// UploadLocalFile uploads localPath to relPath via PUT (also used on crash recovery).
func (e *Engine) UploadLocalFile(ctx context.Context, relPath, localPath string) error {
	if e.mount.ReadOnly {
		return syscall.EROFS
	}
	clean := path.Clean("/" + relPath)
	f, err := os.Open(localPath)
	if err != nil {
		return fmt.Errorf("opening dirty cache file %s: %w", localPath, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if err := e.client.Upload(ctx, clean, f, info.Size()); err != nil {
		e.recordErr(err)
		return syscall.EIO
	}
	e.recordOK()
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

// CreateFile creates an empty file via WebDAV PUT and updates the cache.
func (e *Engine) CreateFile(ctx context.Context, relPath string) (*cache.Resource, error) {
	if e.mount.ReadOnly {
		return nil, syscall.EROFS
	}
	clean := path.Clean("/" + relPath)
	if err := e.client.Upload(ctx, clean, strings.NewReader(""), 0); err != nil {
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
	inserted, err := e.store.InsertResource(r)
	if err != nil {
		return r, nil
	}
	return inserted, nil
}

// Truncate resizes relPath and uploads the result.
func (e *Engine) Truncate(ctx context.Context, relPath string, size int64) error {
	if e.mount.ReadOnly {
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

// Mkdir creates a directory collection via MKCOL.
func (e *Engine) Mkdir(ctx context.Context, relPath string) (*cache.Resource, error) {
	if e.mount.ReadOnly {
		return nil, syscall.EROFS
	}
	clean := path.Clean("/" + relPath)
	if err := e.client.Mkdir(ctx, clean); err != nil {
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
	inserted, err := e.store.InsertResource(r)
	if err != nil {
		return r, nil
	}
	return inserted, nil
}

// ReadOnly reports whether this WebDAV mount is read-only.
func (e *Engine) ReadOnly() bool { return e.mount.ReadOnly }

// RemoveEntry deletes relPath via WebDAV DELETE and evicts cached state.
func (e *Engine) RemoveEntry(ctx context.Context, relPath string, _ bool) error {
	return e.Remove(ctx, relPath)
}

// Remove deletes relPath via WebDAV DELETE and evicts cached state.
func (e *Engine) Remove(ctx context.Context, relPath string) error {
	if e.mount.ReadOnly {
		return syscall.EROFS
	}
	clean := path.Clean("/" + relPath)
	if err := e.client.Delete(ctx, clean); err != nil {
		if errors.Is(err, davclient.ErrNotFound) {
			return syscall.ENOENT
		}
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

// Rename moves oldRel to newRel via WebDAV MOVE and updates the cache.
func (e *Engine) Rename(ctx context.Context, oldRel, newRel string) error {
	if e.mount.ReadOnly {
		return syscall.EROFS
	}
	oldClean := path.Clean("/" + oldRel)
	newClean := path.Clean("/" + newRel)
	if oldClean == newClean {
		return nil
	}
	_ = e.FlushFile(ctx, oldClean)
	if err := e.client.Move(ctx, oldClean, newClean); err != nil {
		if errors.Is(err, davclient.ErrNotFound) {
			return syscall.ENOENT
		}
		e.recordErr(err)
		return syscall.EIO
	}
	e.recordOK()
	if existing := e.store.SelectByPath(oldClean, false); existing != nil {
		oldLocal := e.contentFilePath(existing)
		_ = e.store.DeleteResource(existing.ID)
		if existing.IsFolder() {
			e.store.DeleteDescendants(oldClean, false)
		}
		if dest := e.store.SelectByPath(newClean, false); dest != nil {
			_ = e.store.DeleteResource(dest.ID)
		}
		e.store.DeleteNotFound(newClean, false)
		existing.ID = 0
		existing.Path = newClean
		existing.ParentPath = path.Dir(newClean)
		existing.Name = path.Base(newClean)
		existing.RemoteID = cacheKey(newClean)
		newLocal := e.contentFilePath(existing)
		_ = os.Rename(oldLocal, newLocal)
		_, _ = e.store.InsertResource(existing)
	}
	return nil
}
