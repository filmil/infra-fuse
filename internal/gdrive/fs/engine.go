// SPDX-License-Identifier: Apache-2.0

// Package fs implements the Google Drive filesystem engine and fortified FUSE
// server adapter with journaled crash recovery.
package fs

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/filmil/infra-fuse/internal/gdrive/cache"
	"github.com/filmil/infra-fuse/internal/gdrive/config"
	"github.com/filmil/infra-fuse/internal/gdrive/driveapi"
	"github.com/golang/glog"
)

const (
	// Virtual top-level directory names matching google-drive-ocamlfuse.
	TrashDirName        = ".Trash"
	TrashDirPath        = "/.Trash"
	SharedDirName       = ".shared"
	SharedDirPath       = "/.shared"
	LostAndFoundDirName = "lost+found"
	LostAndFoundDirPath = "/lost+found"

	defaultRootFolderID = "root"
	deviceRootFolder    = "gdfuse"
	changeProbeLimit    = 50
	maxLinkTargetLength = 127
	maxXattrPairLength  = 126
)

// EngineOptions configures a Google Drive filesystem Engine.
type EngineOptions struct {
	Label      string
	ConfigPath string
	Config     *config.Config
	Store      *cache.Store
	MemBuf     *cache.MemoryBuffers
	Client     driveapi.Client
	Mountpoint string
	SkipTrash  bool
	DeviceMode bool
	UID        uint32
	GID        uint32
}

// AccountStatus summarizes the live in-memory state of one mounted account
// for the .status/ virtual directory without blocking on network I/O.
type AccountStatus struct {
	Label             string
	DisplayName       string
	State             string
	ReadOnly          bool
	ConfigPath        string
	CacheDir          string
	CacheBackend      string
	CachedResources   int
	CacheSizeBytes    int64
	MaxCacheSizeBytes int64
	UploadQueueLength int
	QuotaUsedBytes    int64
	QuotaLimitBytes   int64
	LastSync          time.Time
	LastError         string
}

// Engine implements all Google Drive metadata, caching, streaming, and
// mutation semantics independently of FUSE transport details.
type Engine struct {
	label      string
	configPath string
	cfg        *config.Config
	store      *cache.Store
	memBuf     *cache.MemoryBuffers
	client     driveapi.Client
	mountpoint string
	skipTrash  bool
	deviceMode bool
	uid        uint32
	gid        uint32

	rootMu       sync.Mutex
	rootFolderID string

	metaMu sync.Mutex

	errMu   sync.RWMutex
	lastErr string

	fileLocksMu sync.Mutex
	fileLocks   map[string]*sync.Mutex

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewEngine creates an Engine from opts.
func NewEngine(opts EngineOptions) *Engine {
	uid := opts.UID
	gid := opts.GID
	if uid == 0 && gid == 0 {
		uid = uint32(os.Getuid())
		gid = uint32(os.Getgid())
	}
	return &Engine{
		label:      opts.Label,
		configPath: opts.ConfigPath,
		cfg:        opts.Config,
		store:      opts.Store,
		memBuf:     opts.MemBuf,
		client:     opts.Client,
		mountpoint: opts.Mountpoint,
		skipTrash:  opts.SkipTrash,
		deviceMode: opts.DeviceMode,
		uid:        uid,
		gid:        gid,
		fileLocks:  make(map[string]*sync.Mutex),
		stopCh:     make(chan struct{}),
	}
}

// StatusSnapshot returns live in-memory health and cache statistics for this
// account without performing network calls or blocking on metadata refreshes.
func (e *Engine) StatusSnapshot() AccountStatus {
	st := AccountStatus{
		Label:             e.label,
		State:             "ready",
		ReadOnly:          e.cfg.ReadOnly,
		ConfigPath:        e.configPath,
		CacheDir:          e.store.CacheDir(),
		CacheBackend:      e.store.BackendName(),
		CachedResources:   e.store.ResourceCount(),
		MaxCacheSizeBytes: e.maxCacheBytes(),
		UploadQueueLength: e.store.UploadQueueLength(),
	}
	if meta := e.store.SelectMetadata(); meta != nil {
		st.DisplayName = meta.DisplayName
		st.CacheSizeBytes = meta.CacheSize
		st.QuotaUsedBytes = meta.StorageQuotaUsage
		st.QuotaLimitBytes = meta.StorageQuotaLimit
		if meta.LastUpdate > 0 {
			st.LastSync = time.Unix(0, int64(meta.LastUpdate*1e9)).UTC()
		}
	}
	e.errMu.RLock()
	st.LastError = e.lastErr
	e.errMu.RUnlock()
	if st.LastError != "" {
		st.State = "degraded"
	}
	return st
}

func (e *Engine) recordError(err error) {
	e.errMu.Lock()
	if err == nil {
		e.lastErr = ""
	} else {
		e.lastErr = err.Error()
	}
	e.errMu.Unlock()
}

// Config returns the active configuration.
func (e *Engine) Config() *config.Config {
	return e.cfg
}

// Store returns the underlying metadata and content cache store.
func (e *Engine) Store() *cache.Store {
	return e.store
}

// StartBackgroundServices launches metadata cache flushing, async upload
// workers, and background folder prefetching according to config.
func (e *Engine) StartBackgroundServices(ctx context.Context) {
	e.store.StartFlusher()
	if e.cfg.AsyncUploadQueue {
		e.startUploadWorkers(ctx)
	}
	if e.cfg.BackgroundFolderFetching {
		e.startBackgroundFolderFetching(ctx)
	}
}

// Shutdown drains background workers, closes memory buffers, and flushes the
// metadata store cleanly.
func (e *Engine) Shutdown() {
	e.stopOnce.Do(func() {
		close(e.stopCh)
	})
	e.wg.Wait()
	if e.memBuf != nil {
		e.memBuf.Close()
	}
	if e.store != nil {
		if err := e.store.Close(); err != nil {
			glog.Errorf("gdrive-fuse: closing cache store: %v", err)
		}
	}
}

func (e *Engine) fileLock(remoteID string) *sync.Mutex {
	e.fileLocksMu.Lock()
	defer e.fileLocksMu.Unlock()
	m := e.fileLocks[remoteID]
	if m == nil {
		m = &sync.Mutex{}
		e.fileLocks[remoteID] = m
	}
	return m
}

// NormalizeCachePath translates a mount path into its (cachePath, trashed)
// tuple: "/.Trash" -> ("/", true), "/.Trash/foo" -> ("/foo", true).
func NormalizeCachePath(p string) (string, bool) {
	p = cleanMountPath(p)
	if p == TrashDirPath {
		return "/", true
	}
	if strings.HasPrefix(p, TrashDirPath+"/") {
		return strings.TrimPrefix(p, TrashDirPath), true
	}
	return p, false
}

func cleanMountPath(p string) string {
	if p == "" {
		return "/"
	}
	p = path.Clean("/" + p)
	return p
}

// IsVirtualDir reports whether p is one of the synthetic virtual roots
// ("/", "/.Trash", "/.shared", "/lost+found").
func (e *Engine) IsVirtualDir(p string) bool {
	p = cleanMountPath(p)
	if p == "/" || p == SharedDirPath {
		return true
	}
	if p == TrashDirPath && !e.cfg.DisableTrash {
		return true
	}
	if p == LostAndFoundDirPath && e.cfg.LostAndFound {
		return true
	}
	return false
}

// Statfs returns cached storage quota totals without ever blocking on network
// I/O or acquiring the metadata refresh lock.
func (e *Engine) Statfs() (totalBlocks, freeBlocks, availBlocks uint64, blockSize uint32) {
	const bsize uint32 = 4096
	meta := e.store.SelectMetadata()
	if meta == nil || meta.StorageQuotaLimit <= 0 || e.cfg.TeamDriveID != "" {
		const unlimited = uint64(1<<50) / uint64(bsize)
		return unlimited, unlimited, unlimited, bsize
	}
	total := uint64(meta.StorageQuotaLimit) / uint64(bsize)
	used := uint64(0)
	if meta.StorageQuotaUsage > 0 {
		used = uint64(meta.StorageQuotaUsage) / uint64(bsize)
	}
	var free uint64
	if total > used {
		free = total - used
	}
	return total, free, free, bsize
}

// ResolveRootFolderID resolves and caches the Google Drive ID backing "/".
func (e *Engine) ResolveRootFolderID(ctx context.Context) (string, error) {
	e.rootMu.Lock()
	defer e.rootMu.Unlock()
	if e.rootFolderID != "" {
		return e.rootFolderID, nil
	}
	if e.cfg.TeamDriveID != "" {
		e.rootFolderID = e.cfg.TeamDriveID
		return e.rootFolderID, nil
	}
	if e.cfg.RootFolder != "" {
		if !strings.HasPrefix(e.cfg.RootFolder, "/") {
			e.rootFolderID = e.cfg.RootFolder
			return e.rootFolderID, nil
		}
		// Traverse absolute remote path starting from "root".
		cur := defaultRootFolderID
		parts := strings.Split(strings.Trim(e.cfg.RootFolder, "/"), "/")
		for _, part := range parts {
			if part == "" {
				continue
			}
			q := fmt.Sprintf("name='%s' and '%s' in parents and mimeType='%s' and trashed=false",
				escapeQuery(part), cur, cache.FolderMimeType)
			list, err := e.client.ListFiles(ctx, driveapi.ListOptions{Query: q, PageSize: 1})
			if err != nil {
				return "", mapDriveErr(err)
			}
			if len(list.Files) == 0 {
				return "", syscall.ENOENT
			}
			cur = list.Files[0].ID
		}
		e.rootFolderID = cur
		return e.rootFolderID, nil
	}
	if e.deviceMode || e.cfg.Scope == "https://www.googleapis.com/auth/drive.file" {
		q := fmt.Sprintf("name='%s' and 'root' in parents and mimeType='%s' and trashed=false",
			deviceRootFolder, cache.FolderMimeType)
		list, err := e.client.ListFiles(ctx, driveapi.ListOptions{Query: q, PageSize: 1})
		if err != nil {
			return "", mapDriveErr(err)
		}
		if len(list.Files) > 0 {
			e.rootFolderID = list.Files[0].ID
			return e.rootFolderID, nil
		}
		created, err := e.client.CreateFile(ctx, driveapi.CreateRequest{
			Name:     deviceRootFolder,
			Parents:  []string{defaultRootFolderID},
			MimeType: cache.FolderMimeType,
		})
		if err != nil {
			return "", mapDriveErr(err)
		}
		e.rootFolderID = created.ID
		return e.rootFolderID, nil
	}
	e.rootFolderID = defaultRootFolderID
	return e.rootFolderID, nil
}

// RefreshMetadata ensures account metadata is initialized and polls Google
// Drive changes.list when metadata_cache_time has expired. Concurrent callers
// reuse the current metadata snapshot instead of blocking on a refresh.
func (e *Engine) RefreshMetadata(ctx context.Context) (*cache.Metadata, error) {
	now := nowSec()
	meta := e.store.SelectMetadata()
	if meta != nil && meta.IsValid(e.cfg.MetadataCacheTime, now) {
		return meta, nil
	}
	if meta != nil {
		if !e.metaMu.TryLock() {
			return meta, nil
		}
	} else {
		e.metaMu.Lock()
	}
	defer e.metaMu.Unlock()

	// Double-check after acquiring lock.
	now = nowSec()
	meta = e.store.SelectMetadata()
	if meta != nil && meta.IsValid(e.cfg.MetadataCacheTime, now) {
		return meta, nil
	}

	about, err := e.client.GetAbout(ctx)
	if err != nil {
		e.recordError(err)
		if meta != nil {
			glog.Warningf("gdrive-fuse: GetAbout failed, serving stale cache: %v", err)
			return meta, nil
		}
		return nil, mapDriveErr(err)
	}
	e.recordError(nil)

	if meta == nil || meta.StartPageToken == "" {
		tok, err := e.client.GetStartPageToken(ctx, e.cfg.TeamDriveID)
		if err != nil {
			return nil, mapDriveErr(err)
		}
		cacheSize := e.store.ComputeDiskCacheSize()
		fresh := cache.Metadata{
			DisplayName:       about.DisplayName,
			StorageQuotaLimit: about.StorageQuotaLimit,
			StorageQuotaUsage: about.StorageQuotaUsage,
			StartPageToken:    tok,
			CacheSize:         cacheSize,
			LastUpdate:        now,
			CleanShutdown:     false,
		}
		if err := e.store.InsertMetadata(fresh); err != nil {
			return nil, err
		}
		return &fresh, nil
	}

	// Probe changes since StartPageToken.
	probe, err := e.client.ListChanges(ctx, meta.StartPageToken, e.cfg.TeamDriveID, changeProbeLimit, "newStartPageToken")
	if err != nil {
		glog.Warningf("gdrive-fuse: ListChanges probe failed, serving cached metadata: %v", err)
		return meta, nil
	}

	newToken := probe.NewStartPageToken
	switch {
	case newToken != "" && newToken == meta.StartPageToken:
		// No remote changes at all: extend validity of all cached entries!
		e.store.TouchAllResources(now)
	case newToken == "":
		// More than changeProbeLimit changes occurred; invalidate all synced entries.
		freshTok, err := e.client.GetStartPageToken(ctx, e.cfg.TeamDriveID)
		if err != nil {
			return nil, mapDriveErr(err)
		}
		newToken = freshTok
		e.store.InvalidateAllResources()
	default:
		// Incremental replay of <= changeProbeLimit changes.
		if err := e.replayChanges(ctx, meta.StartPageToken, now); err != nil {
			glog.Warningf("gdrive-fuse: change replay error, invalidating cache: %v", err)
			e.store.InvalidateAllResources()
		}
	}

	updated := *meta
	updated.DisplayName = about.DisplayName
	updated.StorageQuotaLimit = about.StorageQuotaLimit
	updated.StorageQuotaUsage = about.StorageQuotaUsage
	updated.StartPageToken = newToken
	updated.LastUpdate = now
	if err := e.store.InsertMetadata(updated); err != nil {
		return nil, err
	}
	return &updated, nil
}

func (e *Engine) replayChanges(ctx context.Context, startToken string, now float64) error {
	pageToken := startToken
	hadChanges := false
	for pageToken != "" {
		cl, err := e.client.ListChanges(ctx, pageToken, e.cfg.TeamDriveID, changeProbeLimit, driveapi.ChangesFields)
		if err != nil {
			return err
		}
		for _, ch := range cl.Changes {
			hadChanges = true
			existing := e.store.SelectByRemoteID(ch.FileID)
			if ch.Removed || ch.File == nil {
				for _, r := range existing {
					_ = e.store.DeleteResource(r.ID)
					if e.memBuf != nil {
						e.memBuf.InvalidateFile(r.RemoteID)
					}
					_ = os.Remove(e.store.ContentPath(r.RemoteID))
				}
				continue
			}

			file := ch.File
			if len(existing) > 0 {
				for _, r := range existing {
					if r.State == cache.StateToUpload || r.State == cache.StateUploading {
						continue
					}
					updated := e.fileToResource(file, r.ParentPath, r.Trashed, now, nil)
					updated.ID = r.ID
					updated.Trashed = file.Trashed
					if file.Trashed != r.Trashed {
						// Moved into or out of trash; drop old row and invalidate parent.
						_ = e.store.DeleteResource(r.ID)
						e.store.InvalidatePath(r.ParentPath, r.Trashed)
						continue
					}
					if int64(file.Version) > r.Version || file.MD5Checksum != r.MD5Checksum {
						updated.State = cache.StateToDownload
						if e.memBuf != nil {
							e.memBuf.InvalidateFile(r.RemoteID)
						}
					} else {
						updated.State = r.State
					}
					_ = e.store.UpdateResource(updated)
				}
			} else if !file.Trashed && len(file.Parents) > 0 {
				// If parent folder is currently synchronized in cache, invalidate it
				// or insert the new file directly so it becomes visible.
				for _, pid := range file.Parents {
					parentPath := e.cachedPathForFolderID(ctx, pid)
					if parentPath == "" {
						continue
					}
					if parentRes := e.store.SelectByPath(parentPath, false); parentRes != nil && parentRes.State == cache.StateSynchronized {
						e.store.InvalidatePath(parentPath, false)
					}
				}
			}
		}
		pageToken = cl.NextPageToken
	}
	if hadChanges {
		e.store.InvalidatePath("/", true)
		e.store.InvalidatePath(SharedDirPath, false)
		e.store.InvalidatePath(LostAndFoundDirPath, false)
	}
	return nil
}

func (e *Engine) cachedPathForFolderID(ctx context.Context, folderID string) string {
	rootID, err := e.ResolveRootFolderID(ctx)
	if err == nil && folderID == rootID {
		return "/"
	}
	if r := e.store.SelectFirstByRemoteID(folderID); r != nil && !r.Trashed {
		return r.Path
	}
	return ""
}

// GetResource resolves mountPath from the hot metadata cache or Google Drive.
func (e *Engine) GetResource(ctx context.Context, mountPath string) (*cache.Resource, error) {
	mountPath = cleanMountPath(mountPath)
	meta, err := e.RefreshMetadata(ctx)
	if err != nil {
		return nil, err
	}
	cachePath, trashed := NormalizeCachePath(mountPath)

	// Virtual roots always exist.
	if e.IsVirtualDir(mountPath) {
		return e.ensureVirtualRootResource(ctx, mountPath, cachePath, trashed, meta.LastUpdate)
	}

	// 1. Fast path: hot cache lookup.
	if cached := e.store.SelectByPath(cachePath, trashed); cached != nil {
		if cached.IsValid(meta.LastUpdate) {
			if cached.State == cache.StateNotFound {
				return nil, syscall.ENOENT
			}
			return cached, nil
		}
		// Refresh known remote_id directly if possible.
		if cached.RemoteID != "" && cached.State != cache.StateNotFound {
			keys := resourceKeys(cached)
			file, err := e.client.GetFile(ctx, cached.RemoteID, keys)
			if err == nil && file.Trashed == trashed {
				now := nowSec()
				updated := e.fileToResource(file, cached.ParentPath, trashed, now, nil)
				updated.ID = cached.ID
				updated.Path = cached.Path
				if cached.State == cache.StateSynchronized && file.MD5Checksum == cached.MD5Checksum && int64(file.Version) == cached.Version {
					updated.State = cache.StateSynchronized
				} else {
					updated.State = cache.StateToDownload
				}
				_ = e.store.UpdateResource(updated)
				return updated, nil
			}
			if errors.Is(err, driveapi.ErrNotFound) {
				_ = e.store.DeleteResource(cached.ID)
				return nil, syscall.ENOENT
			}
		}
	}

	// 2. If parent directory is already Synchronized and fresh, any absent child
	// does not exist (avoiding redundant remote lookups!).
	parentMount := path.Dir(mountPath)
	parentCache, _ := NormalizeCachePath(parentMount)
	if parentRes := e.store.SelectByPath(parentCache, trashed); parentRes != nil &&
		parentRes.State == cache.StateSynchronized && parentRes.IsValid(meta.LastUpdate) {
		return nil, syscall.ENOENT
	}

	// 3. Populate parent directory listing (amortizes subsequent lookups of siblings!).
	if _, err := e.ReadDir(ctx, parentMount); err != nil {
		return nil, err
	}
	if cached := e.store.SelectByPath(cachePath, trashed); cached != nil && cached.State != cache.StateNotFound {
		return cached, nil
	}

	// Record negative cache tombstone so repeated stats of missing names stay O(1).
	_, _ = e.store.InsertResource(&cache.Resource{
		ParentPath: parentCache,
		Path:       cachePath,
		Trashed:    trashed,
		State:      cache.StateNotFound,
		LastUpdate: nowSec(),
	})
	return nil, syscall.ENOENT
}

func (e *Engine) ensureVirtualRootResource(ctx context.Context, mountPath, cachePath string, trashed bool, metaLastUpdate float64) (*cache.Resource, error) {
	if cached := e.store.SelectByPath(cachePath, trashed); cached != nil {
		return cached, nil
	}
	rootID, err := e.ResolveRootFolderID(ctx)
	if err != nil {
		return nil, err
	}
	now := nowSec()
	res := &cache.Resource{
		RemoteID:     rootID,
		Name:         path.Base(mountPath),
		MimeType:     cache.FolderMimeType,
		ModifiedTime: now,
		CreatedTime:  now,
		CanEdit:      mountPath == "/",
		HasCanEdit:   true,
		Trashed:      trashed,
		ParentPath:   "",
		Path:         cachePath,
		State:        cache.StateToDownload,
		LastUpdate:   metaLastUpdate,
	}
	if mountPath == SharedDirPath || mountPath == LostAndFoundDirPath {
		res.RemoteID = ""
		res.ParentPath = "/"
	}
	return e.store.InsertResource(res)
}

// ReadDir returns all child resources in mountPath, hitting the metadata cache
// whenever the directory is fresh and StateSynchronized.
func (e *Engine) ReadDir(ctx context.Context, mountPath string) ([]*cache.Resource, error) {
	mountPath = cleanMountPath(mountPath)
	meta, err := e.RefreshMetadata(ctx)
	if err != nil {
		return nil, err
	}
	dirRes, err := e.GetResource(ctx, mountPath)
	if err != nil {
		return nil, err
	}
	if !dirRes.IsFolder() {
		return nil, syscall.ENOTDIR
	}
	cachePath, trashed := NormalizeCachePath(mountPath)

	// Fast path: cached synchronized folder listing.
	if dirRes.State == cache.StateSynchronized && dirRes.IsValid(meta.LastUpdate) {
		return e.store.SelectByParent(cachePath, trashed), nil
	}

	// Fetch listing from Drive.
	files, err := e.listRemoteDirectory(ctx, mountPath, dirRes, trashed)
	if err != nil {
		return nil, mapDriveErr(err)
	}

	now := nowSec()
	usedNames := make(map[string]bool, len(files))
	children := make([]*cache.Resource, 0, len(files))
	for _, f := range files {
		if !e.cfg.DownloadDocs && cache.IsDocumentMimeType(f.MimeType) {
			continue
		}
		res := e.fileToResource(f, cachePath, trashed, now, usedNames)
		children = append(children, res)
	}

	inserted, err := e.store.ReplaceDirectoryChildren(cachePath, trashed, children)
	if err != nil {
		return nil, err
	}
	dirRes.State = cache.StateSynchronized
	dirRes.LastUpdate = now
	if err := e.store.UpdateResource(dirRes); err != nil {
		return nil, err
	}
	return inserted, nil
}

func (e *Engine) listRemoteDirectory(ctx context.Context, mountPath string, dirRes *cache.Resource, trashed bool) ([]*driveapi.File, error) {
	rootID, err := e.ResolveRootFolderID(ctx)
	if err != nil {
		return nil, err
	}
	collect := func(query string) ([]*driveapi.File, error) {
		var all []*driveapi.File
		pageToken := ""
		for {
			list, err := e.client.ListFiles(ctx, driveapi.ListOptions{
				Query:       query,
				PageToken:   pageToken,
				TeamDriveID: e.cfg.TeamDriveID,
			})
			if err != nil {
				return nil, err
			}
			all = append(all, list.Files...)
			if list.NextPageToken == "" {
				break
			}
			pageToken = list.NextPageToken
		}
		return all, nil
	}

	switch mountPath {
	case SharedDirPath:
		return collect("sharedWithMe = true and trashed = false")
	case LostAndFoundDirPath:
		all, err := collect("'me' in owners and trashed = false")
		if err != nil {
			return nil, err
		}
		var orphans []*driveapi.File
		for _, f := range all {
			if len(f.Parents) == 0 {
				orphans = append(orphans, f)
			}
		}
		return orphans, nil
	case TrashDirPath:
		inRoot, err := collect(fmt.Sprintf("'%s' in parents and trashed = true", rootID))
		if err != nil {
			return nil, err
		}
		explicit, err := collect(fmt.Sprintf("not '%s' in parents and trashed = true", rootID))
		if err != nil {
			return nil, err
		}
		seen := make(map[string]bool, len(inRoot))
		var out []*driveapi.File
		for _, f := range inRoot {
			seen[f.ID] = true
			out = append(out, f)
		}
		for _, f := range explicit {
			if f.ExplicitlyTrashed && !seen[f.ID] {
				out = append(out, f)
			}
		}
		return out, nil
	default:
		folderID := dirRes.RemoteID
		if folderID == "" {
			folderID = rootID
		}
		q := fmt.Sprintf("'%s' in parents and trashed = %t", folderID, trashed)
		return collect(q)
	}
}

// EnsureDownloaded guarantees that res has a valid local content file in the
// disk cache and returns its local path and byte size.
func (e *Engine) EnsureDownloaded(ctx context.Context, res *cache.Resource) (string, int64, error) {
	if res == nil || res.RemoteID == "" {
		return "", 0, syscall.ENOENT
	}
	contentPath := e.store.ContentPath(res.RemoteID)

	// Fast path: already downloaded or locally modified.
	if res.State == cache.StateSynchronized || res.State == cache.StateToUpload || res.State == cache.StateUploading {
		if info, err := os.Stat(contentPath); err == nil {
			return contentPath, info.Size(), nil
		}
	}

	lock := e.fileLock(res.RemoteID)
	lock.Lock()
	defer lock.Unlock()

	// Re-read latest state under per-file lock.
	if fresh := e.store.SelectByID(res.ID); fresh != nil {
		res = fresh
	}
	if res.State == cache.StateSynchronized || res.State == cache.StateToUpload || res.State == cache.StateUploading {
		if info, err := os.Stat(contentPath); err == nil {
			return contentPath, info.Size(), nil
		}
	}

	// MD5 short-circuit: if existing cache file already matches Drive checksum,
	// skip the network download completely!
	if !res.IsDocument() && e.store.VerifyCachedMD5(res) {
		if info, err := os.Stat(contentPath); err == nil {
			_ = e.store.UpdateResourceStateAndSize(res.ID, cache.StateSynchronized, info.Size())
			return contentPath, info.Size(), nil
		}
	}

	_ = e.store.UpdateResourceState(res.ID, cache.StateDownloading)
	if res.HasSize && res.Size > 0 {
		e.store.ShrinkCache(e.maxCacheBytes(), res.Size)
	}

	tmpPath := contentPath + ".part"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		_ = e.store.UpdateResourceState(res.ID, cache.StateToDownload)
		return "", 0, err
	}

	var dlErr error
	if res.IsDocument() {
		dlErr = e.materializeDocument(ctx, res, f)
	} else {
		dlErr = e.client.Download(ctx, res.RemoteID, f, resourceKeys(res))
	}
	closeErr := f.Close()
	if dlErr != nil {
		_ = os.Remove(tmpPath)
		_ = e.store.UpdateResourceState(res.ID, cache.StateToDownload)
		return "", 0, mapDriveErr(dlErr)
	}
	if closeErr != nil {
		_ = os.Remove(tmpPath)
		_ = e.store.UpdateResourceState(res.ID, cache.StateToDownload)
		return "", 0, closeErr
	}

	info, err := os.Stat(tmpPath)
	if err != nil {
		_ = os.Remove(tmpPath)
		_ = e.store.UpdateResourceState(res.ID, cache.StateToDownload)
		return "", 0, err
	}
	var oldSize int64
	if oldInfo, err := os.Stat(contentPath); err == nil {
		oldSize = oldInfo.Size()
	}
	if err := os.Rename(tmpPath, contentPath); err != nil {
		_ = os.Remove(tmpPath)
		_ = e.store.UpdateResourceState(res.ID, cache.StateToDownload)
		return "", 0, err
	}

	newSize := info.Size()
	e.store.UpdateCacheSize(newSize - oldSize)
	e.store.ShrinkCache(e.maxCacheBytes(), 0)
	_ = e.store.UpdateResourceStateAndSize(res.ID, cache.StateSynchronized, newSize)
	return contentPath, newSize, nil
}

func (e *Engine) materializeDocument(ctx context.Context, res *cache.Resource, w io.Writer) error {
	format := res.ExportFormat(e.cfg)
	if format == "desktop" {
		content := e.renderDesktopEntry(res)
		_, err := io.WriteString(w, content)
		return err
	}
	mimeType, err := cache.MimeTypeOfFormat(format)
	if err != nil {
		return err
	}
	links := cache.ParseExportLinks(res.ExportLinks)
	exportURL := links[mimeType]
	return e.client.Export(ctx, res.RemoteID, mimeType, exportURL, w, resourceKeys(res))
}

func (e *Engine) renderDesktopEntry(res *cache.Resource) string {
	link := res.WebViewLink
	if e.cfg.DesktopEntryAsHTML {
		return fmt.Sprintf("<!DOCTYPE html><html><head><meta http-equiv=\"refresh\" content=\"0; url=%s\"></head><body><a href=\"%s\">%s</a></body></html>\n",
			link, link, res.Name)
	}
	var b strings.Builder
	b.WriteString("[Desktop Entry]\n")
	fmt.Fprintf(&b, "Name=%s\n", res.Name)
	if e.cfg.DesktopEntryExec != "" {
		b.WriteString("Type=Application\n")
		fmt.Fprintf(&b, "Exec=%s %q\n", e.cfg.DesktopEntryExec, link)
	} else {
		b.WriteString("Type=Link\n")
		fmt.Fprintf(&b, "URL=%s\n", link)
	}
	if icon := res.ExportIcon(e.cfg); icon != "" {
		fmt.Fprintf(&b, "Icon=%s\n", icon)
	}
	return b.String()
}

// ReadFile reads bytes from res at offset, streaming large files via
// MemoryBuffers when stream_large_files is enabled or reading from disk cache.
func (e *Engine) ReadFile(ctx context.Context, res *cache.Resource, dst []byte, offset int64) (int, error) {
	if fresh := e.store.SelectByID(res.ID); fresh != nil {
		res = fresh
	}
	stream, useMemBuf := res.ShouldStream(e.cfg)
	if stream {
		keys := resourceKeys(res)
		if useMemBuf && e.memBuf != nil {
			return e.memBuf.ReadAt(ctx, res.RemoteID, res.Size, dst, offset,
				func(fctx context.Context, rid string, off, length int64) ([]byte, error) {
					return e.client.DownloadRange(fctx, rid, off, length, keys)
				})
		}
		data, err := e.client.DownloadRange(ctx, res.RemoteID, offset, int64(len(dst)), keys)
		if err != nil {
			return 0, mapDriveErr(err)
		}
		return copy(dst, data), nil
	}

	if e.cfg.WriteBuffers && e.memBuf != nil {
		_ = e.memBuf.FlushFile(res.RemoteID, e.store.ContentPath(res.RemoteID))
	}
	contentPath, _, err := e.EnsureDownloaded(ctx, res)
	if err != nil {
		return 0, err
	}
	f, err := os.Open(contentPath)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	n, err := f.ReadAt(dst, offset)
	if errors.Is(err, io.EOF) {
		return n, nil
	}
	return n, err
}

// CanWrite reports whether res may be opened for writing under cfg.
func (e *Engine) CanWrite(res *cache.Resource) bool {
	if e.cfg.ReadOnly || res.Trashed {
		return false
	}
	if res.HasCanEdit && !res.CanEdit {
		return false
	}
	if res.IsDocument() {
		if !e.cfg.EditableDocs || res.ExportFormat(e.cfg) == "desktop" {
			return false
		}
	}
	if res.IsLargeFile(e.cfg) && e.cfg.LargeFileReadOnly {
		return false
	}
	return true
}

// WriteFile writes src at offset into res, marking the resource StateToUpload.
func (e *Engine) WriteFile(ctx context.Context, res *cache.Resource, src []byte, offset int64) (int, error) {
	if !e.CanWrite(res) {
		return 0, syscall.EACCES
	}
	if fresh := e.store.SelectByID(res.ID); fresh != nil {
		res = fresh
	}
	contentPath, curSize, err := e.EnsureDownloaded(ctx, res)
	if err != nil {
		// Newly created 0-byte files may not have a disk file yet.
		if res.Size == 0 {
			contentPath = e.store.ContentPath(res.RemoteID)
			curSize = 0
		} else {
			return 0, err
		}
	}

	var n int
	if e.cfg.WriteBuffers && e.memBuf != nil {
		n, err = e.memBuf.WriteAt(res.RemoteID, contentPath, src, offset)
	} else {
		var f *os.File
		f, err = os.OpenFile(contentPath, os.O_CREATE|os.O_RDWR, 0o600)
		if err == nil {
			n, err = f.WriteAt(src, offset)
			cerr := f.Close()
			if err == nil {
				err = cerr
			}
		}
	}
	if err != nil {
		return n, err
	}

	newEnd := offset + int64(n)
	newSize := curSize
	if newEnd > newSize {
		delta := newEnd - newSize
		newSize = newEnd
		e.store.UpdateCacheSize(delta)
		e.store.ShrinkCache(e.maxCacheBytes(), 0)
	}
	_ = e.store.UpdateResourceStateAndSize(res.ID, cache.StateToUpload, newSize)
	return n, nil
}

// TruncateFile resizes res to size bytes and marks it StateToUpload.
func (e *Engine) TruncateFile(ctx context.Context, res *cache.Resource, size int64) error {
	if !e.CanWrite(res) {
		return syscall.EACCES
	}
	if fresh := e.store.SelectByID(res.ID); fresh != nil {
		res = fresh
	}
	contentPath := e.store.ContentPath(res.RemoteID)
	if e.cfg.WriteBuffers && e.memBuf != nil {
		_ = e.memBuf.FlushFile(res.RemoteID, contentPath)
	}
	var oldSize int64
	if size == 0 {
		if info, err := os.Stat(contentPath); err == nil {
			oldSize = info.Size()
		}
		f, err := os.OpenFile(contentPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	} else {
		var err error
		contentPath, oldSize, err = e.EnsureDownloaded(ctx, res)
		if err != nil {
			return err
		}
		if err := os.Truncate(contentPath, size); err != nil {
			return err
		}
	}
	if e.memBuf != nil {
		e.memBuf.InvalidateFile(res.RemoteID)
	}
	e.store.UpdateCacheSize(size - oldSize)
	e.store.ShrinkCache(e.maxCacheBytes(), 0)
	return e.store.UpdateResourceStateAndSize(res.ID, cache.StateToUpload, size)
}

// UploadIfDirty uploads res to Google Drive if its state is StateToUpload.
func (e *Engine) UploadIfDirty(ctx context.Context, resID int64) error {
	if !e.store.CompareAndSwapState(resID, cache.StateToUpload, cache.StateUploading) {
		return nil
	}
	res := e.store.SelectByID(resID)
	if res == nil {
		return nil
	}
	if e.cfg.WriteBuffers && e.memBuf != nil {
		if err := e.memBuf.FlushFile(res.RemoteID, e.store.ContentPath(res.RemoteID)); err != nil {
			_ = e.store.UpdateResourceState(resID, cache.StateToUpload)
			return err
		}
	}
	if e.cfg.AsyncUploadQueue {
		if maxLen := e.cfg.AsyncUploadQueueMaxLength; maxLen > 0 {
			for e.store.UploadQueueLength() >= maxLen {
				select {
				case <-ctx.Done():
					_ = e.store.UpdateResourceState(resID, cache.StateToUpload)
					return ctx.Err()
				case <-time.After(time.Second):
				}
			}
		}
		_, err := e.store.EnqueueUpload(resID, nowSec())
		if err != nil {
			_ = e.store.UpdateResourceState(resID, cache.StateToUpload)
		}
		return err
	}
	return e.uploadNow(ctx, resID)
}

func (e *Engine) uploadNow(ctx context.Context, resID int64) error {
	res := e.store.SelectByID(resID)
	if res == nil || res.RemoteID == "" {
		return nil
	}
	lock := e.fileLock(res.RemoteID)
	lock.Lock()
	defer lock.Unlock()

	contentPath := e.store.ContentPath(res.RemoteID)
	var (
		rdr  io.Reader
		size int64
		f    *os.File
	)
	if info, err := os.Stat(contentPath); err == nil {
		size = info.Size()
		if size > 0 {
			f, err = os.Open(contentPath)
			if err != nil {
				_ = e.store.UpdateResourceState(resID, cache.StateToUpload)
				return err
			}
			defer f.Close()
			rdr = f
		}
	}

	contentType := ""
	if res.IsDocument() {
		if mt, err := cache.MimeTypeOfFormat(res.ExportFormat(e.cfg)); err == nil {
			contentType = mt
		}
	} else if !e.cfg.AutodetectMime {
		contentType = mime.TypeByExtension(filepath.Ext(res.Name))
	}

	modTime := driveapi.FormatDriveTime(nowSec())
	updatedFile, err := e.client.UploadContent(ctx, res.RemoteID, rdr, size, contentType, modTime, resourceKeys(res))
	if err != nil {
		_ = e.store.UpdateResourceState(resID, cache.StateToUpload)
		return mapDriveErr(err)
	}

	// Reconcile metadata without clobbering concurrent writes that moved state
	// back to ToUpload while uploadNow was in flight.
	if latest := e.store.SelectByID(resID); latest != nil {
		nextState := latest.State
		if latest.State == cache.StateUploading {
			nextState = cache.StateSynchronized
		}
		merged := e.fileToResource(updatedFile, latest.ParentPath, latest.Trashed, nowSec(), nil)
		merged.ID = latest.ID
		merged.Path = latest.Path
		merged.State = nextState
		_ = e.store.UpdateResource(merged)
	}
	e.store.ShrinkCache(e.maxCacheBytes(), 0)
	return nil
}

// CreateNode creates a new remote file or directory under parentMountPath.
func (e *Engine) CreateNode(ctx context.Context, parentMountPath, name string, mode os.FileMode, isDir bool) (*cache.Resource, error) {
	if e.cfg.ReadOnly {
		return nil, syscall.EACCES
	}
	parentMountPath = cleanMountPath(parentMountPath)
	if parentMountPath == TrashDirPath || strings.HasPrefix(parentMountPath, TrashDirPath+"/") ||
		parentMountPath == LostAndFoundDirPath || parentMountPath == SharedDirPath {
		return nil, syscall.EACCES
	}
	parentRes, err := e.GetResource(ctx, parentMountPath)
	if err != nil {
		return nil, err
	}
	parentID := parentRes.RemoteID
	if parentID == "" {
		parentID, err = e.ResolveRootFolderID(ctx)
		if err != nil {
			return nil, err
		}
	}

	mimeType := ""
	if isDir {
		mimeType = cache.FolderMimeType
	} else if !e.cfg.AutodetectMime {
		mimeType = mime.TypeByExtension(filepath.Ext(name))
	}
	modeBits := unixModeBits(mode, isDir, false)
	created, err := e.client.CreateFile(ctx, driveapi.CreateRequest{
		Name:     name,
		Parents:  []string{parentID},
		MimeType: mimeType,
		AppProperties: map[string]string{
			"mode": strconv.FormatInt(modeBits, 10),
		},
	})
	if err != nil {
		return nil, mapDriveErr(err)
	}

	parentCache, _ := NormalizeCachePath(parentMountPath)
	childPath := path.Join(parentCache, name)
	e.store.DeleteNotFound(childPath, false)

	now := nowSec()
	res := e.fileToResource(created, parentCache, false, now, nil)
	res.Path = childPath
	res.State = cache.StateSynchronized
	res.Size = 0
	res.HasSize = true

	if !isDir {
		// Create empty local cache file so subsequent reads/writes succeed immediately.
		_ = os.WriteFile(e.store.ContentPath(res.RemoteID), nil, 0o600)
	}
	return e.store.InsertResource(res)
}

// Symlink creates either a Drive Shortcut (for targets inside mountpoint or
// relative targets that resolve inside the mount) or a POSIX appProperty symlink.
func (e *Engine) Symlink(ctx context.Context, parentMountPath, name, target string) (*cache.Resource, error) {
	if e.cfg.ReadOnly {
		return nil, syscall.EACCES
	}
	parentMountPath = cleanMountPath(parentMountPath)
	parentRes, err := e.GetResource(ctx, parentMountPath)
	if err != nil {
		return nil, err
	}
	parentID := parentRes.RemoteID
	if parentID == "" {
		parentID, err = e.ResolveRootFolderID(ctx)
		if err != nil {
			return nil, err
		}
	}

	// Attempt Drive Shortcut when target resolves inside the mountpoint.
	var targetMountPath string
	if !filepath.IsAbs(target) {
		targetMountPath = cleanMountPath(path.Join(parentMountPath, target))
	} else if e.mountpoint != "" && strings.HasPrefix(target, e.mountpoint+"/") {
		targetMountPath = cleanMountPath(strings.TrimPrefix(target, e.mountpoint))
	}
	if targetMountPath != "" {
		if targetRes, err := e.GetResource(ctx, targetMountPath); err == nil && targetRes.RemoteID != "" && !targetRes.IsShortcut() {
			created, err := e.client.CreateFile(ctx, driveapi.CreateRequest{
				Name:     name,
				Parents:  []string{parentID},
				MimeType: cache.ShortcutMimeType,
				ShortcutDetails: &driveapi.ShortcutDetails{
					TargetID: targetRes.RemoteID,
				},
			})
			if err != nil {
				return nil, mapDriveErr(err)
			}
			parentCache, _ := NormalizeCachePath(parentMountPath)
			res := e.fileToResource(created, parentCache, false, nowSec(), nil)
			res.Path = path.Join(parentCache, name)
			res.LinkTarget = target
			res.HasLinkTarget = true
			res.State = cache.StateSynchronized
			e.store.DeleteNotFound(res.Path, false)
			return e.store.InsertResource(res)
		}
	}

	// Fallback: regular file symlink stored in appProperties["l"].
	if len(target) > maxLinkTargetLength {
		return nil, syscall.EINVAL
	}
	created, err := e.client.CreateFile(ctx, driveapi.CreateRequest{
		Name:     name,
		Parents:  []string{parentID},
		MimeType: "text/plain",
		AppProperties: map[string]string{
			"l":    target,
			"mode": strconv.FormatInt(0o120777, 10),
		},
	})
	if err != nil {
		return nil, mapDriveErr(err)
	}
	parentCache, _ := NormalizeCachePath(parentMountPath)
	res := e.fileToResource(created, parentCache, false, nowSec(), nil)
	res.Path = path.Join(parentCache, name)
	res.State = cache.StateSynchronized
	e.store.DeleteNotFound(res.Path, false)
	return e.store.InsertResource(res)
}

// Readlink resolves the symlink or Drive shortcut target of res.
func (e *Engine) Readlink(ctx context.Context, res *cache.Resource) (string, error) {
	if res.HasLinkTarget && res.LinkTarget != "" {
		return res.LinkTarget, nil
	}
	if !res.IsShortcut() || res.TargetID == "" {
		return "", syscall.EINVAL
	}
	relPath, err := e.resolvePathByID(ctx, res.TargetID, res.TargetResourceKey)
	if err != nil {
		return "", mapDriveErr(err)
	}
	target := relPath
	if e.mountpoint != "" {
		target = filepath.Join(e.mountpoint, strings.TrimPrefix(relPath, "/"))
	}
	res.LinkTarget = target
	res.HasLinkTarget = true
	_ = e.store.UpdateResource(res)
	return target, nil
}

func (e *Engine) resolvePathByID(ctx context.Context, remoteID, resKey string) (string, error) {
	if cached := e.store.SelectFirstByRemoteID(remoteID); cached != nil && !cached.Trashed {
		return cached.Path, nil
	}
	rootID, err := e.ResolveRootFolderID(ctx)
	if err != nil {
		return "", err
	}
	var parts []string
	curID := remoteID
	curKey := resKey
	for depth := 0; depth < 64; depth++ {
		if curID == rootID {
			break
		}
		f, err := e.client.GetFile(ctx, curID, []driveapi.ResourceKeyPair{{ID: curID, Key: curKey}})
		if err != nil {
			return "", err
		}
		parts = append([]string{sanitizeFilename(f.Name)}, parts...)
		if len(f.Parents) == 0 {
			if f.Shared {
				parts = append([]string{SharedDirName}, parts...)
			}
			break
		}
		curID = f.Parents[0]
		curKey = ""
	}
	return "/" + path.Join(parts...), nil
}

// Remove deletes or trashes the file or empty directory at mountPath.
func (e *Engine) Remove(ctx context.Context, mountPath string, isDir bool) error {
	if e.cfg.ReadOnly {
		return syscall.EACCES
	}
	mountPath = cleanMountPath(mountPath)
	if e.IsVirtualDir(mountPath) || strings.HasPrefix(mountPath, LostAndFoundDirPath+"/") {
		return syscall.EACCES
	}
	res, err := e.GetResource(ctx, mountPath)
	if err != nil {
		return err
	}
	if isDir && !res.IsFolder() {
		return syscall.ENOTDIR
	}
	if !isDir && res.IsFolder() {
		return syscall.EISDIR
	}
	if isDir {
		q := fmt.Sprintf("'%s' in parents and trashed = %t", res.RemoteID, res.Trashed)
		check, err := e.client.ListFiles(ctx, driveapi.ListOptions{
			Query:       q,
			PageSize:    1,
			Fields:      "files(id)",
			TeamDriveID: e.cfg.TeamDriveID,
		})
		if err != nil {
			return mapDriveErr(err)
		}
		if len(check.Files) > 0 {
			return syscall.ENOTEMPTY
		}
	}

	permanent := e.skipTrash || (res.Trashed && e.cfg.DeleteForeverInTrashFolder)
	if res.Trashed && !permanent {
		return syscall.EACCES
	}
	if permanent {
		if err := e.client.DeleteFile(ctx, res.RemoteID, resourceKeys(res)); err != nil {
			return mapDriveErr(err)
		}
	} else {
		tr := true
		if _, err := e.client.UpdateMetadata(ctx, res.RemoteID, driveapi.UpdateRequest{
			Trashed:      &tr,
			ResourceKeys: resourceKeys(res),
		}); err != nil {
			return mapDriveErr(err)
		}
	}

	if isDir {
		e.store.DeleteDescendants(res.Path, res.Trashed)
	}
	_ = e.store.DeleteResource(res.ID)
	if e.memBuf != nil {
		e.memBuf.InvalidateFile(res.RemoteID)
	}
	if info, err := os.Stat(e.store.ContentPath(res.RemoteID)); err == nil {
		_ = os.Remove(e.store.ContentPath(res.RemoteID))
		e.store.UpdateCacheSize(-info.Size())
	}
	if !permanent {
		e.store.InvalidatePath("/", true)
	}
	return nil
}

// Rename renames or moves oldMountPath to newMountPath, honoring
// keep_duplicates, mv_keep_target, and /lost+found rules.
func (e *Engine) Rename(ctx context.Context, oldMountPath, newMountPath string) error {
	if e.cfg.ReadOnly {
		return syscall.EACCES
	}
	oldMountPath = cleanMountPath(oldMountPath)
	newMountPath = cleanMountPath(newMountPath)
	if oldMountPath == newMountPath {
		return nil
	}
	if e.IsVirtualDir(oldMountPath) || e.IsVirtualDir(newMountPath) {
		return syscall.EACCES
	}
	_, oldTrashed := NormalizeCachePath(oldMountPath)
	newCachePath, newTrashed := NormalizeCachePath(newMountPath)
	if oldTrashed != newTrashed {
		return syscall.EACCES
	}
	if strings.HasPrefix(newMountPath, LostAndFoundDirPath+"/") {
		return syscall.EACCES
	}

	srcRes, err := e.GetResource(ctx, oldMountPath)
	if err != nil {
		return err
	}

	oldParentMount := path.Dir(oldMountPath)
	newParentMount := path.Dir(newMountPath)
	newName := path.Base(newMountPath)
	if srcRes.IsDocument() && e.cfg.DocsFileExtension {
		newName = stripDocExtension(newName, srcRes, e.cfg)
	}

	// Check existing target at destination.
	dstRes, dstErr := e.GetResource(ctx, newMountPath)
	if dstErr == nil && dstRes != nil && dstRes.RemoteID != srcRes.RemoteID {
		if e.cfg.MvKeepTarget && !srcRes.IsFolder() && !dstRes.IsFolder() {
			return e.renameKeepTarget(ctx, srcRes, dstRes)
		}
		if !e.cfg.KeepDuplicates {
			if err := e.Remove(ctx, newMountPath, dstRes.IsFolder()); err != nil {
				return err
			}
		}
	}

	req := driveapi.UpdateRequest{
		Name:         &newName,
		ResourceKeys: resourceKeys(srcRes),
	}
	if oldParentMount != newParentMount {
		newParentRes, err := e.GetResource(ctx, newParentMount)
		if err != nil {
			return err
		}
		newParentID := newParentRes.RemoteID
		if newParentID == "" {
			newParentID, err = e.ResolveRootFolderID(ctx)
			if err != nil {
				return err
			}
		}
		req.AddParents = []string{newParentID}
		if oldParentMount != LostAndFoundDirPath {
			if oldParentRes, err := e.GetResource(ctx, oldParentMount); err == nil {
				oldParentID := oldParentRes.RemoteID
				if oldParentID == "" {
					oldParentID, _ = e.ResolveRootFolderID(ctx)
				}
				if oldParentID != "" {
					req.RemoveParents = []string{oldParentID}
				}
			}
		}
	}

	updatedFile, err := e.client.UpdateMetadata(ctx, srcRes.RemoteID, req)
	if err != nil {
		return mapDriveErr(err)
	}

	if srcRes.IsFolder() {
		e.store.DeleteDescendants(srcRes.Path, srcRes.Trashed)
	}
	newParentCache, _ := NormalizeCachePath(newParentMount)
	e.store.DeleteNotFound(newCachePath, newTrashed)

	merged := e.fileToResource(updatedFile, newParentCache, newTrashed, nowSec(), nil)
	merged.ID = srcRes.ID
	merged.Path = newCachePath
	merged.State = srcRes.State
	if srcRes.IsFolder() {
		merged.State = cache.StateToDownload
	}
	return e.store.UpdateResource(merged)
}

func (e *Engine) renameKeepTarget(ctx context.Context, srcRes, dstRes *cache.Resource) error {
	if e.cfg.WriteBuffers && e.memBuf != nil {
		_ = e.memBuf.FlushFile(srcRes.RemoteID, e.store.ContentPath(srcRes.RemoteID))
	}
	srcPath, _, err := e.EnsureDownloaded(ctx, srcRes)
	if err != nil {
		return err
	}
	data, err := os.ReadFile(srcPath)
	if err != nil {
		return err
	}
	dstPath := e.store.ContentPath(dstRes.RemoteID)
	if err := os.WriteFile(dstPath, data, 0o600); err != nil {
		return err
	}
	_ = e.store.UpdateResourceStateAndSize(dstRes.ID, cache.StateToUpload, int64(len(data)))
	if err := e.UploadIfDirty(ctx, dstRes.ID); err != nil {
		return err
	}
	// Trash source file after destination holds its content.
	tr := true
	if _, err := e.client.UpdateMetadata(ctx, srcRes.RemoteID, driveapi.UpdateRequest{
		Trashed:      &tr,
		ResourceKeys: resourceKeys(srcRes),
	}); err != nil {
		return mapDriveErr(err)
	}
	_ = e.store.DeleteResource(srcRes.ID)
	_ = os.Remove(srcPath)
	return nil
}

// Chmod updates POSIX mode bits in Drive appProperties.
func (e *Engine) Chmod(ctx context.Context, res *cache.Resource, mode os.FileMode) error {
	if e.cfg.ReadOnly || res.RemoteID == "" {
		return syscall.EACCES
	}
	bits := unixModeBits(mode, res.IsFolder(), res.IsSymlink() || res.IsShortcut())
	val := strconv.FormatInt(bits, 10)
	if _, err := e.client.UpdateMetadata(ctx, res.RemoteID, driveapi.UpdateRequest{
		AppProperties: map[string]*string{"mode": &val},
		ResourceKeys:  resourceKeys(res),
	}); err != nil {
		return mapDriveErr(err)
	}
	res.FileModeBits = bits
	res.HasFileModeBits = true
	return e.store.UpdateResource(res)
}

// Chown updates POSIX uid/gid in Drive appProperties.
func (e *Engine) Chown(ctx context.Context, res *cache.Resource, uid, gid int64) error {
	if e.cfg.ReadOnly || res.RemoteID == "" {
		return syscall.EACCES
	}
	props := make(map[string]*string)
	if uid >= 0 && uid != 0xffffffff {
		v := strconv.FormatInt(uid, 10)
		props["uid"] = &v
		res.UID = uid
		res.HasUID = true
	}
	if gid >= 0 && gid != 0xffffffff {
		v := strconv.FormatInt(gid, 10)
		props["gid"] = &v
		res.GID = gid
		res.HasGID = true
	}
	if len(props) == 0 {
		return nil
	}
	if _, err := e.client.UpdateMetadata(ctx, res.RemoteID, driveapi.UpdateRequest{
		AppProperties: props,
		ResourceKeys:  resourceKeys(res),
	}); err != nil {
		return mapDriveErr(err)
	}
	return e.store.UpdateResource(res)
}

// Utimens updates remote modifiedTime and local cached file mtime.
func (e *Engine) Utimens(ctx context.Context, res *cache.Resource, mtime time.Time) error {
	if e.cfg.ReadOnly || res.RemoteID == "" {
		return syscall.EACCES
	}
	sec := float64(mtime.UnixNano()) / 1e9
	ts := driveapi.FormatDriveTime(sec)
	if _, err := e.client.UpdateMetadata(ctx, res.RemoteID, driveapi.UpdateRequest{
		ModifiedTime: &ts,
		ResourceKeys: resourceKeys(res),
	}); err != nil {
		return mapDriveErr(err)
	}
	res.ModifiedTime = sec
	_ = e.store.UpdateResource(res)
	if res.State == cache.StateSynchronized {
		_ = os.Chtimes(e.store.ContentPath(res.RemoteID), mtime, mtime)
	}
	return nil
}

// Getxattr reads xattr name from cached appProperties.
func (e *Engine) Getxattr(res *cache.Resource, name string) ([]byte, error) {
	attrs := cache.ParseXattrs(res.Xattrs)
	v, ok := attrs[name]
	if !ok {
		return nil, syscall.ENODATA
	}
	return []byte(v), nil
}

// Listxattr lists all extended attribute names stored on res.
func (e *Engine) Listxattr(res *cache.Resource) []string {
	attrs := cache.ParseXattrs(res.Xattrs)
	names := make([]string, 0, len(attrs))
	for k := range attrs {
		names = append(names, k)
	}
	return names
}

// Setxattr writes an extended attribute into Drive appProperties["x-<name>"].
func (e *Engine) Setxattr(ctx context.Context, res *cache.Resource, name string, value []byte, flags uint32) error {
	if e.cfg.ReadOnly || res.RemoteID == "" {
		return syscall.EACCES
	}
	if len(name)+len(value) > maxXattrPairLength {
		return syscall.EINVAL
	}
	attrs := cache.ParseXattrs(res.Xattrs)
	_, exists := attrs[name]
	const (
		xattrCreate  = 0x1
		xattrReplace = 0x2
	)
	if flags&xattrCreate != 0 && exists {
		return syscall.EEXIST
	}
	if flags&xattrReplace != 0 && !exists {
		return syscall.ENODATA
	}
	val := string(value)
	if _, err := e.client.UpdateMetadata(ctx, res.RemoteID, driveapi.UpdateRequest{
		AppProperties: map[string]*string{"x-" + name: &val},
		ResourceKeys:  resourceKeys(res),
	}); err != nil {
		return mapDriveErr(err)
	}
	attrs[name] = val
	res.Xattrs = cache.RenderXattrs(attrs)
	return e.store.UpdateResource(res)
}

// Removexattr deletes an extended attribute from Drive appProperties.
func (e *Engine) Removexattr(ctx context.Context, res *cache.Resource, name string) error {
	if e.cfg.ReadOnly || res.RemoteID == "" {
		return syscall.EACCES
	}
	attrs := cache.ParseXattrs(res.Xattrs)
	if _, exists := attrs[name]; !exists {
		return syscall.ENODATA
	}
	empty := ""
	if _, err := e.client.UpdateMetadata(ctx, res.RemoteID, driveapi.UpdateRequest{
		AppProperties: map[string]*string{"x-" + name: &empty},
		ResourceKeys:  resourceKeys(res),
	}); err != nil {
		return mapDriveErr(err)
	}
	delete(attrs, name)
	res.Xattrs = cache.RenderXattrs(attrs)
	return e.store.UpdateResource(res)
}

func (e *Engine) startUploadWorkers(ctx context.Context) {
	threads := e.cfg.AsyncUploadThreads
	if threads <= 0 {
		threads = 4
	}
	workCh := make(chan *cache.UploadEntry, threads)
	for i := 0; i < threads; i++ {
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			for entry := range workCh {
				if err := e.uploadNow(context.Background(), entry.ResourceID); err != nil {
					glog.Errorf("gdrive-fuse: async upload resource %d failed: %v", entry.ResourceID, err)
					e.store.ResetUploadEntry(entry.ID)
				} else {
					e.store.DeleteUploadEntry(entry.ID)
				}
			}
		}()
	}

	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		defer close(workCh)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			for {
				entry := e.store.ClaimNextUpload()
				if entry == nil {
					break
				}
				workCh <- entry
			}
			select {
			case <-e.stopCh:
				// Drain any remaining queued uploads before returning.
				for {
					entry := e.store.ClaimNextUpload()
					if entry == nil {
						return
					}
					workCh <- entry
				}
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func (e *Engine) startBackgroundFolderFetching(ctx context.Context) {
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-e.stopCh:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				folder := e.store.SelectNextFolderToFetch()
				if folder == nil {
					continue
				}
				if _, err := e.ReadDir(ctx, folder.Path); err != nil {
					glog.V(2).Infof("gdrive-fuse: background folder fetch %s: %v", folder.Path, err)
				}
			}
		}
	}()
}

func (e *Engine) fileToResource(f *driveapi.File, parentCachePath string, trashed bool, now float64, usedNames map[string]bool) *cache.Resource {
	sz, hasSz := f.SizeInt64()
	canEdit, hasCanEdit := f.CanEditBool()

	res := &cache.Resource{
		RemoteID:          f.ID,
		Name:              f.Name,
		MimeType:          f.MimeType,
		CreatedTime:       driveapi.ParseDriveTime(f.CreatedTime),
		ModifiedTime:      driveapi.ParseDriveTime(f.ModifiedTime),
		ViewedByMeTime:    driveapi.ParseDriveTime(f.ViewedByMeTime),
		FileExtension:     f.FileExtension,
		FullFileExtension: f.FullFileExtension,
		MD5Checksum:       f.MD5Checksum,
		Size:              sz,
		HasSize:           hasSz,
		CanEdit:           canEdit,
		HasCanEdit:        hasCanEdit,
		Trashed:           trashed || f.Trashed,
		WebViewLink:       f.WebViewLink,
		ExportLinks:       cache.SerializeExportLinks(f.ExportLinks),
		Version:           int64(f.Version),
		ResourceKey:       f.ResourceKey,
		ParentPath:        parentCachePath,
		State:             cache.StateToDownload,
		LastUpdate:        now,
	}
	if f.ShortcutDetails != nil {
		res.TargetID = f.ShortcutDetails.TargetID
		res.TargetResourceKey = f.ShortcutDetails.TargetResourceKey
	}
	if len(f.AppProperties) > 0 {
		if v, ok := f.AppProperties["mode"]; ok {
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				res.FileModeBits = n
				res.HasFileModeBits = true
			}
		}
		if v, ok := f.AppProperties["uid"]; ok {
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				res.UID = n
				res.HasUID = true
			}
		}
		if v, ok := f.AppProperties["gid"]; ok {
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				res.GID = n
				res.HasGID = true
			}
		}
		if v, ok := f.AppProperties["l"]; ok {
			res.LinkTarget = v
			res.HasLinkTarget = true
		}
		xattrs := make(map[string]string)
		for k, v := range f.AppProperties {
			if strings.HasPrefix(k, "x-") {
				xattrs[strings.TrimPrefix(k, "x-")] = v
			}
		}
		res.Xattrs = cache.RenderXattrs(xattrs)
	}

	displayName := e.displayFilename(res, usedNames)
	if parentCachePath == "" || parentCachePath == "/" {
		res.Path = "/" + displayName
	} else {
		res.Path = parentCachePath + "/" + displayName
	}
	return res
}

func (e *Engine) displayFilename(res *cache.Resource, usedNames map[string]bool) string {
	base := sanitizeFilename(res.Name)
	if base == "" {
		base = res.RemoteID
	}
	if res.IsDocument() && e.cfg.DocsFileExtension {
		ext := docExtension(res, e.cfg)
		if ext != "" && !strings.HasSuffix(base, "."+ext) {
			base += "." + ext
		}
	}
	if usedNames == nil {
		return base
	}
	if !usedNames[base] {
		usedNames[base] = true
		return base
	}
	// Disambiguate colliding filenames using MD5 fingerprint of remote_id,
	// matching google-drive-ocamlfuse's DriveResourceMapping.get_unique_filename.
	sum := md5.Sum([]byte(res.RemoteID))
	hexSum := hex.EncodeToString(sum[:])
	for counter := 1; counter <= 4; counter++ {
		fp := hexSum[len(hexSum)-counter*8:]
		cand := insertFingerprint(base, res.FullFileExtension, fp)
		if !usedNames[cand] {
			usedNames[cand] = true
			return cand
		}
	}
	cand := base + " (" + res.RemoteID + ")"
	usedNames[cand] = true
	return cand
}

func insertFingerprint(name, fullExt, fp string) string {
	if fullExt != "" && strings.HasSuffix(name, "."+fullExt) {
		stem := strings.TrimSuffix(name, "."+fullExt)
		if stem == "" {
			return fmt.Sprintf("(%s).%s", fp, fullExt)
		}
		return fmt.Sprintf("%s (%s).%s", stem, fp, fullExt)
	}
	if dot := strings.LastIndexByte(name, '.'); dot > 0 {
		return fmt.Sprintf("%s (%s)%s", name[:dot], fp, name[dot:])
	}
	return fmt.Sprintf("%s (%s)", name, fp)
}

func docExtension(res *cache.Resource, cfg *config.Config) string {
	fmtName := res.ExportFormat(cfg)
	if fmtName == "desktop" && cfg.DesktopEntryAsHTML {
		return "html"
	}
	return fmtName
}

func stripDocExtension(name string, res *cache.Resource, cfg *config.Config) string {
	ext := docExtension(res, cfg)
	if ext != "" {
		return strings.TrimSuffix(name, "."+ext)
	}
	return name
}

func sanitizeFilename(name string) string {
	name = strings.ReplaceAll(name, "/", "_")
	name = strings.ReplaceAll(name, "\x00", "_")
	return name
}

func escapeQuery(s string) string {
	return strings.ReplaceAll(s, "'", `\'`)
}

func resourceKeys(res *cache.Resource) []driveapi.ResourceKeyPair {
	if res == nil || res.RemoteID == "" || res.ResourceKey == "" {
		return nil
	}
	return []driveapi.ResourceKeyPair{{ID: res.RemoteID, Key: res.ResourceKey}}
}

func (e *Engine) maxCacheBytes() int64 {
	return int64(e.cfg.MaxCacheSizeMB) * 1024 * 1024
}

func unixModeBits(mode os.FileMode, isDir, isLink bool) int64 {
	perm := int64(mode.Perm())
	switch {
	case isDir:
		return 0o040000 | perm
	case isLink:
		return 0o120000 | 0o777
	default:
		return 0o100000 | perm
	}
}

func mapDriveErr(err error) error {
	if err == nil {
		return nil
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno
	}
	switch {
	case errors.Is(err, driveapi.ErrNotFound):
		return syscall.ENOENT
	case errors.Is(err, driveapi.ErrPermissionDenied):
		return syscall.EACCES
	case errors.Is(err, context.Canceled):
		return syscall.EINTR
	default:
		return syscall.EIO
	}
}

func nowSec() float64 {
	return float64(time.Now().UnixNano()) / 1e9
}

// ComputeMD5Hex computes the lowercase hex MD5 of data (helper for tests).
func ComputeMD5Hex(data []byte) string {
	sum := md5.Sum(data)
	return hex.EncodeToString(sum[:])
}

var _ = bytes.NewReader
