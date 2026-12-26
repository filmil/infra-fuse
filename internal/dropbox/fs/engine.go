// SPDX-License-Identifier: Apache-2.0

// Package fs implements the fortified multi-account FUSE filesystem for
// dropbox-fuse, reusing the shared swappable metadata cache, LRU disk cache,
// and streaming memory buffer pool from internal/gdrive/cache.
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

	"github.com/filmil/infra-fuse/internal/dropbox/api"
	"github.com/filmil/infra-fuse/internal/dropbox/config"
	"github.com/filmil/infra-fuse/internal/gdrive/cache"
	"github.com/golang/glog"
)

// AccountStatus summarizes the runtime state and cache metrics of one Dropbox account.
type AccountStatus struct {
	Name            string
	MountSubdir     string
	State           string
	ReadOnly        bool
	RootPath        string
	ConfigPath      string
	CacheDir        string
	CacheBackend    string
	MetadataEntries int
	DiskCacheBytes  int64
	LastSync        time.Time
	LastError       string
}

// EngineOptions configures a per-account Dropbox filesystem engine.
type EngineOptions struct {
	Account *config.AccountConfig
	Store   *cache.Store
	MemBuf  *cache.MemoryBuffers
	Client  api.Client
}

// Engine coordinates Dropbox API v2 calls, shared swappable metadata caching,
// bounded LRU disk content caching, Range streaming via MemoryBuffers, and
// write-back uploads for one Dropbox account.
type Engine struct {
	acct   *config.AccountConfig
	store  *cache.Store
	memBuf *cache.MemoryBuffers
	client api.Client

	rootPrefix string // "" or "/Work"

	mu       sync.Mutex
	cursor   string
	lastSync time.Time
	lastErr  string
	state    string
	closed   bool
}

// NewEngine constructs an Engine for a single Dropbox account.
func NewEngine(opts EngineOptions) *Engine {
	e := &Engine{
		acct:       opts.Account,
		store:      opts.Store,
		memBuf:     opts.MemBuf,
		client:     opts.Client,
		rootPrefix: opts.Account.NormalizedRootPath(),
		state:      "ready",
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

// Shutdown flushes metadata and closes the shared cache store and memory buffers.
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

// StatusSnapshot returns a point-in-time status report without making network calls.
func (e *Engine) StatusSnapshot() AccountStatus {
	e.mu.Lock()
	st := e.state
	lastSync := e.lastSync
	lastErr := e.lastErr
	e.mu.Unlock()

	var diskBytes int64
	if m := e.store.SelectMetadata(); m != nil {
		diskBytes = m.CacheSize
	}
	return AccountStatus{
		Name:            e.acct.Name,
		MountSubdir:     e.acct.EffectiveMountDir(),
		State:           st,
		ReadOnly:        e.acct.ReadOnly,
		RootPath:        e.rootPrefix,
		ConfigPath:      e.acct.ConfigPath,
		CacheDir:        e.acct.CacheDir,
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

// remotePath translates a mount-relative logical path ("/a/b") to a Dropbox
// remote path ("" or "/Work/a/b").
func (e *Engine) remotePath(logicalPath string) string {
	clean := path.Clean("/" + logicalPath)
	if clean == "/" {
		return e.rootPrefix
	}
	if e.rootPrefix == "" {
		return clean
	}
	return e.rootPrefix + clean
}

// logicalPath translates a Dropbox path_display/path_lower back to a
// mount-relative logical path ("/a/b"), returning ("", false) if outside rootPrefix.
func (e *Engine) logicalPath(dbPath string) (string, bool) {
	if dbPath == "" || dbPath == "/" {
		if e.rootPrefix == "" {
			return "/", true
		}
		return "", false
	}
	if e.rootPrefix == "" {
		return path.Clean("/" + dbPath), true
	}
	lowerPrefix := strings.ToLower(e.rootPrefix)
	lowerPath := strings.ToLower(dbPath)
	if lowerPath == lowerPrefix {
		return "/", true
	}
	if !strings.HasPrefix(lowerPath, lowerPrefix+"/") {
		return "", false
	}
	rel := dbPath[len(e.rootPrefix):]
	return path.Clean("/" + rel), true
}

func (e *Engine) maybeSyncChanges(ctx context.Context) {
	ttl := time.Duration(e.acct.MetadataCacheTimeSec) * time.Second
	if ttl <= 0 {
		return
	}
	e.mu.Lock()
	cursor := e.cursor
	since := time.Since(e.lastSync)
	e.mu.Unlock()
	if cursor == "" || since < ttl {
		return
	}

	res, err := e.client.ListFolderContinue(ctx, cursor)
	if err != nil {
		e.recordErr(err)
		return
	}
	now := float64(time.Now().Unix())
	for _, entry := range res.Entries {
		lp, ok := e.logicalPath(entry.PathDisplay)
		if !ok {
			lp, ok = e.logicalPath(entry.PathLower)
			if !ok {
				continue
			}
		}
		if entry.IsDeleted() {
			if existing := e.store.SelectByPath(lp, false); existing != nil {
				_ = e.store.DeleteResource(existing.ID)
				if existing.IsFolder() {
					e.store.DeleteDescendants(lp, false)
				}
			}
			continue
		}
		r := entryToResource(lp, entry, now)
		if existing := e.store.SelectByPath(lp, false); existing != nil {
			if existing.State == cache.StateToUpload || existing.State == cache.StateUploading {
				continue
			}
			r.ID = existing.ID
			_ = e.store.UpdateResource(r)
		} else {
			_, _ = e.store.InsertResource(r)
		}
	}

	e.mu.Lock()
	e.cursor = res.Cursor
	e.lastSync = time.Now().UTC()
	e.state = "ready"
	e.lastErr = ""
	e.mu.Unlock()
}

func entryToResource(logicalPath string, entry api.Entry, now float64) *cache.Resource {
	parent := path.Dir(logicalPath)
	if logicalPath == "/" {
		parent = ""
	}
	mime := "application/octet-stream"
	if entry.IsFolder() {
		mime = cache.FolderMimeType
	}
	mtime := now
	if !entry.ServerModified.IsZero() {
		mtime = float64(entry.ServerModified.Unix())
	} else if !entry.ClientModified.IsZero() {
		mtime = float64(entry.ClientModified.Unix())
	}
	rid := entry.ID
	if rid == "" {
		rid = cacheKeyForPath(logicalPath)
	}
	return &cache.Resource{
		RemoteID:     rid,
		Name:         path.Base(logicalPath),
		MimeType:     mime,
		Size:         entry.Size,
		HasSize:      !entry.IsFolder(),
		MD5Checksum:  entry.ContentHash,
		ParentPath:   parent,
		Path:         logicalPath,
		State:        cache.StateToDownload,
		LastUpdate:   now,
		ModifiedTime: mtime,
		CreatedTime:  mtime,
	}
}

func cacheKeyForPath(logicalPath string) string {
	sum := sha256.Sum256([]byte(logicalPath))
	return "dbx-" + hex.EncodeToString(sum[:12])
}

func (e *Engine) contentFilePath(r *cache.Resource) string {
	key := r.RemoteID
	if key == "" {
		key = cacheKeyForPath(r.Path)
	}
	// Sanitize Dropbox "id:..." strings so filenames stay portable.
	safe := strings.NewReplacer(":", "_", "/", "_", "\\", "_").Replace(key)
	return e.store.ContentPath(safe)
}

// GetAttr returns metadata for logicalPath, consulting the shared metadata
// cache first and falling back to Dropbox API v2 on cache miss.
func (e *Engine) GetAttr(ctx context.Context, logicalPath string) (*cache.Resource, error) {
	clean := path.Clean("/" + logicalPath)
	e.maybeSyncChanges(ctx)

	if r := e.store.SelectByPath(clean, false); r != nil {
		if r.State == cache.StateNotFound {
			if time.Since(time.Unix(int64(r.LastUpdate), 0)) < time.Duration(e.acct.MetadataCacheTimeSec)*time.Second {
				return nil, syscall.ENOENT
			}
			e.store.DeleteNotFound(clean, false)
		} else {
			return r, nil
		}
	}
	if clean == "/" {
		e.ensureRootCached()
		return e.store.SelectByPath("/", false), nil
	}

	entry, err := e.client.GetMetadata(ctx, e.remotePath(clean))
	if err != nil {
		if errors.Is(err, api.ErrNotFound) {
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
	r := entryToResource(clean, *entry, now)
	inserted, err := e.store.InsertResource(r)
	if err != nil {
		return r, nil
	}
	return inserted, nil
}

// ReadDir returns all child resources in logicalPath, populating the shared
// metadata cache when the directory is not yet synchronized.
func (e *Engine) ReadDir(ctx context.Context, logicalPath string) ([]*cache.Resource, error) {
	clean := path.Clean("/" + logicalPath)
	e.maybeSyncChanges(ctx)

	dirRes := e.store.SelectByPath(clean, false)
	if dirRes != nil && dirRes.State == cache.StateSynchronized {
		return e.store.SelectByParent(clean, false), nil
	}

	listed, err := e.client.ListFolder(ctx, e.remotePath(clean), false)
	if err != nil {
		if errors.Is(err, api.ErrNotFound) {
			return nil, syscall.ENOENT
		}
		e.recordErr(err)
		return nil, syscall.EIO
	}
	e.recordOK()

	now := float64(time.Now().Unix())
	children := make([]*cache.Resource, 0, len(listed.Entries))
	for _, entry := range listed.Entries {
		if entry.IsDeleted() {
			continue
		}
		childPath := path.Join(clean, entry.Name)
		children = append(children, entryToResource(childPath, entry, now))
	}
	replaced, err := e.store.ReplaceDirectoryChildren(clean, false, children)
	if err != nil {
		glog.Warningf("dropbox-fuse: cache ReplaceDirectoryChildren(%s): %v", clean, err)
		replaced = children
	}
	if dirRes != nil {
		_ = e.store.UpdateResourceState(dirRes.ID, cache.StateSynchronized)
	}
	if clean == "/" && listed.Cursor != "" {
		e.mu.Lock()
		if e.cursor == "" {
			e.cursor = listed.Cursor
		}
		e.lastSync = time.Now().UTC()
		e.mu.Unlock()
	}
	return replaced, nil
}

// ReadFile reads up to size bytes starting at offset from logicalPath, using
// streaming MemoryBuffers for large files when configured or the bounded LRU
// disk content cache otherwise.
func (e *Engine) ReadFile(ctx context.Context, logicalPath string, offset int64, size int) ([]byte, error) {
	clean := path.Clean("/" + logicalPath)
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

	// Stream large unmodified files via HTTP Range + MemoryBuffers.
	threshold := int64(e.acct.LargeFileThresholdMB) * 1024 * 1024
	if e.acct.StreamLargeFiles && e.memBuf != nil && r.State == cache.StateToDownload && r.Size > threshold {
		dst := make([]byte, size)
		n, err := e.memBuf.ReadAt(ctx, r.RemoteID, r.Size, dst, offset, func(fctx context.Context, _ string, off, length int64) ([]byte, error) {
			end := off + length - 1
			if end >= r.Size {
				end = r.Size - 1
			}
			return e.client.DownloadRange(fctx, e.remotePath(clean), off, end)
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
	if r.State == cache.StateToUpload || r.State == cache.StateUploading {
		if _, err := os.Stat(localPath); err == nil {
			return localPath, nil
		}
	}
	if r.State == cache.StateSynchronized {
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
	n, derr := e.client.Download(ctx, e.remotePath(r.Path), f)
	_ = f.Close()
	if derr != nil {
		_ = os.Remove(tmpPath)
		e.recordErr(derr)
		if errors.Is(derr, api.ErrNotFound) {
			return "", syscall.ENOENT
		}
		return "", syscall.EIO
	}
	if err := os.Rename(tmpPath, localPath); err != nil {
		_ = os.Remove(tmpPath)
		return "", syscall.EIO
	}

	maxBytes := int64(e.acct.MaxCacheSizeMB) * 1024 * 1024
	if maxBytes > 0 {
		e.store.ShrinkCache(maxBytes, n)
	}
	e.store.UpdateCacheSize(n)
	_ = e.store.UpdateResourceStateAndSize(r.ID, cache.StateSynchronized, n)
	e.recordOK()
	return localPath, nil
}

// WriteFile writes data at offset to the local cached file, marking it
// StateToUpload, and returns the bytes written and local cache path for
// crash-recovery journaling.
func (e *Engine) WriteFile(ctx context.Context, logicalPath string, offset int64, data []byte) (int, string, error) {
	if e.acct.ReadOnly {
		return 0, "", syscall.EROFS
	}
	clean := path.Clean("/" + logicalPath)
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
	} else {
		if err := os.MkdirAll(filepath.Dir(localPath), 0o700); err != nil {
			return 0, "", syscall.EIO
		}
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

// FlushFile uploads any dirty local writes for logicalPath to Dropbox.
func (e *Engine) FlushFile(ctx context.Context, logicalPath string) error {
	clean := path.Clean("/" + logicalPath)
	r := e.store.SelectByPath(clean, false)
	if r == nil || r.State != cache.StateToUpload {
		return nil
	}
	return e.UploadLocalFile(ctx, clean, e.contentFilePath(r))
}

// UploadLocalFile uploads localPath to Dropbox at logicalPath (used both by
// FlushFile and during crash-recovery replay of journaled dirty cache files).
func (e *Engine) UploadLocalFile(ctx context.Context, logicalPath, localPath string) error {
	if e.acct.ReadOnly {
		return syscall.EROFS
	}
	clean := path.Clean("/" + logicalPath)
	f, err := os.Open(localPath)
	if err != nil {
		return fmt.Errorf("opening dirty cache file %s: %w", localPath, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}

	entry, err := e.client.Upload(ctx, e.remotePath(clean), f, info.Size())
	if err != nil {
		e.recordErr(err)
		return syscall.EIO
	}
	e.recordOK()

	now := float64(time.Now().Unix())
	updated := entryToResource(clean, *entry, now)
	updated.State = cache.StateSynchronized
	updated.Size = info.Size()
	updated.HasSize = true

	if existing := e.store.SelectByPath(clean, false); existing != nil {
		updated.ID = existing.ID
		_ = e.store.UpdateResource(updated)
	} else {
		_, _ = e.store.InsertResource(updated)
	}

	// Ensure cached content resides at the new RemoteID path if RemoteID changed.
	finalPath := e.contentFilePath(updated)
	if finalPath != localPath {
		_ = os.Rename(localPath, finalPath)
	}
	return nil
}

// CreateFile creates an empty file on Dropbox and caches its metadata.
func (e *Engine) CreateFile(ctx context.Context, logicalPath string) (*cache.Resource, error) {
	if e.acct.ReadOnly {
		return nil, syscall.EROFS
	}
	clean := path.Clean("/" + logicalPath)
	entry, err := e.client.Upload(ctx, e.remotePath(clean), strings.NewReader(""), 0)
	if err != nil {
		e.recordErr(err)
		return nil, syscall.EIO
	}
	e.recordOK()
	e.store.DeleteNotFound(clean, false)
	now := float64(time.Now().Unix())
	r := entryToResource(clean, *entry, now)
	r.State = cache.StateSynchronized
	r.Size = 0
	r.HasSize = true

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

// Truncate resizes logicalPath locally and marks it dirty for upload.
func (e *Engine) Truncate(ctx context.Context, logicalPath string, size int64) error {
	if e.acct.ReadOnly {
		return syscall.EROFS
	}
	clean := path.Clean("/" + logicalPath)
	r, err := e.GetAttr(ctx, clean)
	if err != nil {
		return err
	}
	localPath := e.contentFilePath(r)
	if size > 0 && r.State == cache.StateToDownload {
		if _, err := e.ensureLocalContent(ctx, r); err != nil {
			return err
		}
	} else {
		if err := os.MkdirAll(filepath.Dir(localPath), 0o700); err != nil {
			return syscall.EIO
		}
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

// Mkdir creates a folder on Dropbox and caches its metadata.
func (e *Engine) Mkdir(ctx context.Context, logicalPath string) (*cache.Resource, error) {
	if e.acct.ReadOnly {
		return nil, syscall.EROFS
	}
	clean := path.Clean("/" + logicalPath)
	entry, err := e.client.CreateFolder(ctx, e.remotePath(clean))
	if err != nil {
		e.recordErr(err)
		return nil, syscall.EIO
	}
	e.recordOK()
	e.store.DeleteNotFound(clean, false)
	now := float64(time.Now().Unix())
	r := entryToResource(clean, *entry, now)
	r.State = cache.StateSynchronized
	inserted, err := e.store.InsertResource(r)
	if err != nil {
		return r, nil
	}
	return inserted, nil
}

// ReadOnly reports whether this Dropbox account is mounted read-only.
func (e *Engine) ReadOnly() bool { return e.acct.ReadOnly }

// RemoveEntry deletes a file or folder on Dropbox and evicts it from the cache.
func (e *Engine) RemoveEntry(ctx context.Context, logicalPath string, _ bool) error {
	return e.Remove(ctx, logicalPath)
}

// Remove deletes a file or folder on Dropbox and evicts it from the cache.
func (e *Engine) Remove(ctx context.Context, logicalPath string) error {
	if e.acct.ReadOnly {
		return syscall.EROFS
	}
	clean := path.Clean("/" + logicalPath)
	if err := e.client.Delete(ctx, e.remotePath(clean)); err != nil {
		if errors.Is(err, api.ErrNotFound) {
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

// Rename moves a file or folder on Dropbox and updates the metadata cache.
func (e *Engine) Rename(ctx context.Context, oldLogical, newLogical string) error {
	if e.acct.ReadOnly {
		return syscall.EROFS
	}
	oldClean := path.Clean("/" + oldLogical)
	newClean := path.Clean("/" + newLogical)
	if oldClean == newClean {
		return nil
	}
	// Flush any dirty content before moving.
	_ = e.FlushFile(ctx, oldClean)

	entry, err := e.client.Move(ctx, e.remotePath(oldClean), e.remotePath(newClean))
	if err != nil {
		if errors.Is(err, api.ErrNotFound) {
			return syscall.ENOENT
		}
		e.recordErr(err)
		return syscall.EIO
	}
	e.recordOK()

	if existing := e.store.SelectByPath(oldClean, false); existing != nil {
		_ = e.store.DeleteResource(existing.ID)
		if existing.IsFolder() {
			e.store.DeleteDescendants(oldClean, false)
		}
	}
	if dest := e.store.SelectByPath(newClean, false); dest != nil {
		_ = e.store.DeleteResource(dest.ID)
	}
	e.store.DeleteNotFound(newClean, false)
	now := float64(time.Now().Unix())
	r := entryToResource(newClean, *entry, now)
	_, _ = e.store.InsertResource(r)
	return nil
}
