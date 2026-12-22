// SPDX-License-Identifier: Apache-2.0

package cache

import (
	"crypto/md5"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/golang/glog"
	_ "modernc.org/sqlite"
)

const schemaSQL = `
CREATE TABLE IF NOT EXISTS resource (
	id INTEGER PRIMARY KEY,
	remote_id TEXT NULL,
	name TEXT NULL,
	mime_type TEXT NULL,
	created_time REAL NULL,
	modified_time REAL NULL,
	viewed_by_me_time REAL NULL,
	file_extension TEXT NULL,
	full_file_extension TEXT NULL,
	md5_checksum TEXT NULL,
	size INTEGER NULL,
	can_edit INTEGER NULL,
	trashed INTEGER NULL,
	web_view_link TEXT NULL,
	export_links TEXT NULL,
	version INTEGER NULL,
	resource_key TEXT NULL,
	target_id TEXT NULL,
	target_resource_key TEXT NULL,
	file_mode_bits INTEGER NULL,
	uid INTEGER NULL,
	gid INTEGER NULL,
	link_target TEXT NULL,
	xattrs TEXT NOT NULL,
	parent_path TEXT NOT NULL,
	path TEXT NOT NULL,
	state TEXT NOT NULL,
	last_update REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS path_index ON resource (path, trashed);
CREATE INDEX IF NOT EXISTS parent_path_index ON resource (parent_path, trashed);
CREATE INDEX IF NOT EXISTS remote_id_index ON resource (remote_id);
CREATE INDEX IF NOT EXISTS last_update_index ON resource (last_update);
CREATE INDEX IF NOT EXISTS next_folder_index ON resource (mime_type, state, trashed, last_update)
	WHERE mime_type = 'application/vnd.google-apps.folder' AND state = 'ToDownload' AND trashed = 0;
CREATE TABLE IF NOT EXISTS metadata (
	id INTEGER PRIMARY KEY,
	display_name TEXT NOT NULL,
	storage_quota_limit INTEGER NOT NULL,
	storage_quota_usage INTEGER NOT NULL,
	start_page_token TEXT NOT NULL,
	cache_size INTEGER NOT NULL,
	last_update REAL NOT NULL,
	clean_shutdown INTEGER NULL
);
CREATE TABLE IF NOT EXISTS upload_queue (
	id INTEGER PRIMARY KEY,
	resource_id INTEGER NOT NULL,
	state TEXT NOT NULL,
	last_update REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS resource_id_index ON upload_queue (resource_id);
CREATE INDEX IF NOT EXISTS state_index ON upload_queue (state);
UPDATE resource SET state = 'ToDownload' WHERE state = 'Downloading';
UPDATE resource SET state = 'ToUpload' WHERE state = 'Uploading';
`

type pathKey struct {
	path    string
	trashed bool
}

// flushStats records row counts applied by the most recent SQLite Flush.
type flushStats struct {
	txCount           int64
	cleared           bool
	upsertedResources int
	deletedResources  int
	flushedMetadata   bool
	upsertedUploads   int
	deletedUploads    int
}

// Store provides high-performance metadata caching (in-memory indexed tables
// incrementally flushed to SQLite, or write-through SQLite) plus disk content
// cache management and LRU eviction.
type Store struct {
	cacheDir      string
	dbPath        string
	inMemory      bool
	flushInterval time.Duration
	db            *sql.DB

	// flushMu serializes SQLite Flush transactions in snapshot order without
	// blocking in-memory reads or writes that only acquire mu.
	flushMu   sync.Mutex
	lastFlush flushStats

	mu               sync.RWMutex
	nextID           int64
	nextUpID         int64
	byID             map[int64]*Resource
	byPath           map[pathKey]*Resource
	byParent         map[pathKey]map[int64]*Resource
	byRemoteID       map[string]map[int64]*Resource
	metadata         *Metadata
	uploads          map[int64]*UploadEntry
	dirtyResources   map[int64]struct{}
	deletedResources map[int64]struct{}
	dirtyUploads     map[int64]struct{}
	deletedUploads   map[int64]struct{}
	metadataDirty    bool
	clearPending     bool

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// Options configures Store initialization.
type Options struct {
	// CacheDir is the directory storing cache.db and cached content files.
	CacheDir string
	// BusyTimeoutMS sets SQLite's busy_timeout pragma in milliseconds.
	BusyTimeoutMS int
	// InMemory enables the hot in-memory write-back metadata cache.
	InMemory bool
	// FlushIntervalSec sets how often dirty in-memory state flushes to SQLite.
	FlushIntervalSec int
}

// Open initializes cache.db in opts.CacheDir and loads cached tables into memory.
func Open(opts Options) (*Store, error) {
	if opts.CacheDir == "" {
		return nil, errors.New("cache: empty CacheDir")
	}
	if err := os.MkdirAll(opts.CacheDir, 0o700); err != nil {
		return nil, fmt.Errorf("cache: creating cache dir: %w", err)
	}
	busy := opts.BusyTimeoutMS
	if busy <= 0 {
		busy = 5000
	}
	dbPath := filepath.Join(opts.CacheDir, "cache.db")
	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(%d)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)", dbPath, busy)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("cache: opening sqlite %s: %w", dbPath, err)
	}
	// Single writer pool prevents SQLITE_BUSY contention inside one process.
	db.SetMaxOpenConns(1)

	if _, err := db.Exec(schemaSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("cache: initializing schema: %w", err)
	}

	flushInterval := time.Duration(opts.FlushIntervalSec) * time.Second
	if flushInterval <= 0 {
		flushInterval = 30 * time.Second
	}

	s := &Store{
		cacheDir:         opts.CacheDir,
		dbPath:           dbPath,
		inMemory:         opts.InMemory,
		flushInterval:    flushInterval,
		db:               db,
		byID:             make(map[int64]*Resource),
		byPath:           make(map[pathKey]*Resource),
		byParent:         make(map[pathKey]map[int64]*Resource),
		byRemoteID:       make(map[string]map[int64]*Resource),
		uploads:          make(map[int64]*UploadEntry),
		dirtyResources:   make(map[int64]struct{}),
		deletedResources: make(map[int64]struct{}),
		dirtyUploads:     make(map[int64]struct{}),
		deletedUploads:   make(map[int64]struct{}),
		stopCh:           make(chan struct{}),
	}

	if err := s.loadAllFromDB(); err != nil {
		db.Close()
		return nil, fmt.Errorf("cache: loading metadata from sqlite: %w", err)
	}
	return s, nil
}

// StartFlusher launches the periodic in-memory-to-SQLite flush goroutine when
// InMemory caching is enabled.
func (s *Store) StartFlusher() {
	if !s.inMemory {
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		ticker := time.NewTicker(s.flushInterval)
		defer ticker.Stop()
		for {
			select {
			case <-s.stopCh:
				return
			case <-ticker.C:
				if err := s.Flush(); err != nil {
					glog.Errorf("cache: periodic flush failed: %v", err)
				}
			}
		}
	}()
}

// Close stops the background flusher, marks clean_shutdown=true, flushes all
// dirty state to SQLite, and closes the database handle.
func (s *Store) Close() error {
	select {
	case <-s.stopCh:
	default:
		close(s.stopCh)
	}
	s.wg.Wait()

	s.mu.Lock()
	if s.metadata != nil {
		s.metadata.CleanShutdown = true
		s.metadataDirty = true
	}
	s.mu.Unlock()

	flushErr := s.Flush()
	closeErr := s.db.Close()
	if flushErr != nil {
		return flushErr
	}
	return closeErr
}

// CacheDir returns the root directory of the disk content cache.
func (s *Store) CacheDir() string {
	return s.cacheDir
}

// ContentPath returns the local disk cache path for a file with remoteID.
func (s *Store) ContentPath(remoteID string) string {
	return filepath.Join(s.cacheDir, remoteID)
}

// CheckCleanShutdown reports whether the previous run exited cleanly.
func (s *Store) CheckCleanShutdown() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.metadata == nil {
		return true
	}
	return s.metadata.CleanShutdown
}

// SetCleanShutdown updates metadata.clean_shutdown and flushes it immediately.
func (s *Store) SetCleanShutdown(clean bool) error {
	s.mu.Lock()
	if s.metadata != nil {
		s.metadata.CleanShutdown = clean
		s.metadataDirty = true
	}
	s.mu.Unlock()
	return s.Flush()
}

// Clear wipes all cached rows in memory and SQLite and deletes cached content
// files from CacheDir.
func (s *Store) Clear() error {
	s.mu.Lock()
	s.byID = make(map[int64]*Resource)
	s.byPath = make(map[pathKey]*Resource)
	s.byParent = make(map[pathKey]map[int64]*Resource)
	s.byRemoteID = make(map[string]map[int64]*Resource)
	s.uploads = make(map[int64]*UploadEntry)
	s.metadata = nil
	s.nextID = 0
	s.nextUpID = 0
	s.dirtyResources = make(map[int64]struct{})
	s.deletedResources = make(map[int64]struct{})
	s.dirtyUploads = make(map[int64]struct{})
	s.deletedUploads = make(map[int64]struct{})
	s.metadataDirty = true
	s.clearPending = true
	s.mu.Unlock()

	entries, err := os.ReadDir(s.cacheDir)
	if err == nil {
		for _, e := range entries {
			name := e.Name()
			if strings.HasPrefix(name, "cache.db") {
				continue
			}
			_ = os.RemoveAll(filepath.Join(s.cacheDir, name))
		}
	}
	return s.Flush()
}

// SelectMetadata returns a copy of the cached account metadata, or nil if none.
func (s *Store) SelectMetadata() *Metadata {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.metadata == nil {
		return nil
	}
	cp := *s.metadata
	return &cp
}

// InsertMetadata replaces the singleton metadata row.
func (s *Store) InsertMetadata(m Metadata) error {
	s.mu.Lock()
	cp := m
	s.metadata = &cp
	s.metadataDirty = true
	writeThrough := !s.inMemory
	s.mu.Unlock()
	if writeThrough {
		return s.Flush()
	}
	return nil
}

// UpdateCacheSize adds deltaBytes to metadata.CacheSize (clamped at >= 0) and
// returns the updated total.
func (s *Store) UpdateCacheSize(deltaBytes int64) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.metadata == nil {
		return 0
	}
	s.metadata.CacheSize += deltaBytes
	if s.metadata.CacheSize < 0 {
		s.metadata.CacheSize = 0
	}
	s.metadataDirty = true
	return s.metadata.CacheSize
}

// ComputeDiskCacheSize scans CacheDir and synchronizes metadata.CacheSize.
func (s *Store) ComputeDiskCacheSize() int64 {
	var total int64
	entries, err := os.ReadDir(s.cacheDir)
	if err == nil {
		for _, e := range entries {
			if e.IsDir() || strings.HasPrefix(e.Name(), "cache.db") {
				continue
			}
			if info, err := e.Info(); err == nil {
				total += info.Size()
			}
		}
	}
	s.mu.Lock()
	if s.metadata != nil {
		s.metadata.CacheSize = total
		s.metadataDirty = true
	}
	s.mu.Unlock()
	return total
}

// SelectByPath looks up a cached resource by logical path and trashed flag.
func (s *Store) SelectByPath(path string, trashed bool) *Resource {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.byPath[pathKey{path: path, trashed: trashed}].Clone()
}

// SelectByID looks up a cached resource by row ID.
func (s *Store) SelectByID(id int64) *Resource {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.byID[id].Clone()
}

// SelectByRemoteID returns all cached resources matching remoteID.
func (s *Store) SelectByRemoteID(remoteID string) []*Resource {
	s.mu.RLock()
	defer s.mu.RUnlock()
	bucket := s.byRemoteID[remoteID]
	out := make([]*Resource, 0, len(bucket))
	for _, r := range bucket {
		out = append(out, r.Clone())
	}
	return out
}

// SelectFirstByRemoteID returns a single cached resource matching remoteID, or nil.
func (s *Store) SelectFirstByRemoteID(remoteID string) *Resource {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, r := range s.byRemoteID[remoteID] {
		return r.Clone()
	}
	return nil
}

// SelectByParent returns all non-NotFound cached children of parentPath.
func (s *Store) SelectByParent(parentPath string, trashed bool) []*Resource {
	s.mu.RLock()
	defer s.mu.RUnlock()
	bucket := s.byParent[pathKey{path: parentPath, trashed: trashed}]
	out := make([]*Resource, 0, len(bucket))
	for _, r := range bucket {
		if r.State == StateNotFound {
			continue
		}
		out = append(out, r.Clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out
}

// InsertResource inserts r into the cache (assigning a new ID if r.ID == 0)
// and returns a copy with the assigned ID.
func (s *Store) InsertResource(r *Resource) (*Resource, error) {
	s.mu.Lock()
	cp := r.Clone()
	if cp.ID == 0 {
		s.nextID++
		cp.ID = s.nextID
	} else if cp.ID > s.nextID {
		s.nextID = cp.ID
	}
	// Replace any existing row occupying the same (path, trashed) key.
	if existing, ok := s.byPath[pathKey{path: cp.Path, trashed: cp.Trashed}]; ok && existing.ID != cp.ID {
		s.unindexLocked(existing)
		s.markResourceDeletedLocked(existing.ID)
	}
	s.indexLocked(cp)
	s.markResourceDirtyLocked(cp.ID)
	writeThrough := !s.inMemory
	s.mu.Unlock()
	if writeThrough {
		if err := s.Flush(); err != nil {
			return nil, err
		}
	}
	return cp.Clone(), nil
}

// UpdateResource replaces the existing row with matching r.ID.
func (s *Store) UpdateResource(r *Resource) error {
	s.mu.Lock()
	if old, ok := s.byID[r.ID]; ok {
		s.unindexLocked(old)
	}
	cp := r.Clone()
	if cp.ID > s.nextID {
		s.nextID = cp.ID
	}
	if existing, ok := s.byPath[pathKey{path: cp.Path, trashed: cp.Trashed}]; ok && existing.ID != cp.ID {
		s.unindexLocked(existing)
		s.markResourceDeletedLocked(existing.ID)
	}
	s.indexLocked(cp)
	s.markResourceDirtyLocked(cp.ID)
	writeThrough := !s.inMemory
	s.mu.Unlock()
	if writeThrough {
		return s.Flush()
	}
	return nil
}

// UpdateResourceState updates only the State column for id.
func (s *Store) UpdateResourceState(id int64, state ResourceState) error {
	s.mu.Lock()
	if r, ok := s.byID[id]; ok {
		r.State = state
		s.markResourceDirtyLocked(id)
	}
	writeThrough := !s.inMemory
	s.mu.Unlock()
	if writeThrough {
		return s.Flush()
	}
	return nil
}

// CompareAndSwapState transitions resource id from expected to next atomically
// and returns true if the transition occurred.
func (s *Store) CompareAndSwapState(id int64, expected, next ResourceState) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.byID[id]
	if !ok || r.State != expected {
		return false
	}
	r.State = next
	s.markResourceDirtyLocked(id)
	return true
}

// UpdateResourceStateAndSize updates State and Size atomically for id.
func (s *Store) UpdateResourceStateAndSize(id int64, state ResourceState, size int64) error {
	s.mu.Lock()
	if r, ok := s.byID[id]; ok {
		r.State = state
		r.Size = size
		r.HasSize = true
		s.markResourceDirtyLocked(id)
	}
	writeThrough := !s.inMemory
	s.mu.Unlock()
	if writeThrough {
		return s.Flush()
	}
	return nil
}

// ReplaceDirectoryChildren atomically replaces all non-dirty cached children
// under (parentPath, trashed) with resources, preserving in-flight uploads.
func (s *Store) ReplaceDirectoryChildren(parentPath string, trashed bool, resources []*Resource) ([]*Resource, error) {
	s.mu.Lock()
	pk := pathKey{path: parentPath, trashed: trashed}
	preserved := make(map[string]*Resource)
	if oldBucket, ok := s.byParent[pk]; ok {
		oldList := make([]*Resource, 0, len(oldBucket))
		for _, r := range oldBucket {
			oldList = append(oldList, r)
		}
		for _, r := range oldList {
			if r.State == StateToUpload || r.State == StateUploading {
				preserved[r.RemoteID] = r
				continue
			}
			s.unindexLocked(r)
			s.markResourceDeletedLocked(r.ID)
		}
	}

	inserted := make([]*Resource, 0, len(resources))
	for _, r := range resources {
		if existing, ok := preserved[r.RemoteID]; ok && r.RemoteID != "" {
			inserted = append(inserted, existing.Clone())
			continue
		}
		cp := r.Clone()
		if cp.ID == 0 {
			s.nextID++
			cp.ID = s.nextID
		} else if cp.ID > s.nextID {
			s.nextID = cp.ID
		}
		// Keep local Synchronized content if remote version/md5 didn't change
		// and local file exists on disk.
		if cp.RemoteID != "" && cp.State == StateToDownload && !cp.IsFolder() {
			if _, err := os.Stat(s.ContentPath(cp.RemoteID)); err == nil && cp.MD5Checksum != "" {
				if verifyFileMD5(s.ContentPath(cp.RemoteID), cp.MD5Checksum) {
					cp.State = StateSynchronized
				}
			}
		}
		if existing, ok := s.byPath[pathKey{path: cp.Path, trashed: cp.Trashed}]; ok && existing.ID != cp.ID {
			s.unindexLocked(existing)
			s.markResourceDeletedLocked(existing.ID)
		}
		s.indexLocked(cp)
		s.markResourceDirtyLocked(cp.ID)
		inserted = append(inserted, cp.Clone())
	}
	writeThrough := !s.inMemory
	s.mu.Unlock()

	if writeThrough {
		if err := s.Flush(); err != nil {
			return nil, err
		}
	}
	return inserted, nil
}

// DeleteResource removes the row with id from the cache.
func (s *Store) DeleteResource(id int64) error {
	s.mu.Lock()
	if r, ok := s.byID[id]; ok {
		s.unindexLocked(r)
		s.markResourceDeletedLocked(id)
	}
	writeThrough := !s.inMemory
	s.mu.Unlock()
	if writeThrough {
		return s.Flush()
	}
	return nil
}

// DeleteNotFound removes any negative-cache tombstone at (path, trashed).
func (s *Store) DeleteNotFound(path string, trashed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.byPath[pathKey{path: path, trashed: trashed}]; ok && r.State == StateNotFound {
		s.unindexLocked(r)
		s.markResourceDeletedLocked(r.ID)
	}
}

// DeleteDescendants removes all cached rows whose parent_path equals dirPath
// or starts with dirPath + "/".
func (s *Store) DeleteDescendants(dirPath string, trashed bool) {
	prefix := dirPath
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var toDelete []*Resource
	for _, r := range s.byID {
		if r.Trashed != trashed {
			continue
		}
		if r.ParentPath == dirPath || strings.HasPrefix(r.ParentPath, prefix) {
			toDelete = append(toDelete, r)
		}
	}
	for _, r := range toDelete {
		s.unindexLocked(r)
		s.markResourceDeletedLocked(r.ID)
	}
}

// TouchAllResources updates last_update on every cached resource when a Drive
// changes probe shows no remote mutations.
func (s *Store) TouchAllResources(now float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.byID {
		r.LastUpdate = now
		s.markResourceDirtyLocked(r.ID)
	}
}

// InvalidateAllResources transitions every Synchronized resource back to
// ToDownload (preserving ToUpload, Uploading, and NotFound rows).
func (s *Store) InvalidateAllResources() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.byID {
		if r.State == StateSynchronized {
			r.State = StateToDownload
			s.markResourceDirtyLocked(r.ID)
		}
	}
}

// InvalidatePath transitions the resource at (path, trashed) to ToDownload if
// it is currently Synchronized.
func (s *Store) InvalidatePath(path string, trashed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.byPath[pathKey{path: path, trashed: trashed}]; ok && r.State == StateSynchronized {
		r.State = StateToDownload
		s.markResourceDirtyLocked(r.ID)
	}
}

// SelectNextFolderToFetch returns the oldest non-trashed folder currently in
// StateToDownload for background folder prefetching, or nil if none.
func (s *Store) SelectNextFolderToFetch() *Resource {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var best *Resource
	for _, r := range s.byID {
		if r.Trashed || !r.IsFolder() || r.State != StateToDownload {
			continue
		}
		if best == nil || r.LastUpdate < best.LastUpdate {
			best = r
		}
	}
	return best.Clone()
}

// ShrinkCache evicts oldest Synchronized cached files from disk until
// cache_size + deltaBytes <= maxCacheBytes. It returns the count of evicted
// files and total freed bytes.
func (s *Store) ShrinkCache(maxCacheBytes, deltaBytes int64) (int, int64) {
	if maxCacheBytes <= 0 {
		return 0, 0
	}
	s.mu.Lock()
	if s.metadata == nil {
		s.mu.Unlock()
		return 0, 0
	}
	target := s.metadata.CacheSize + deltaBytes - maxCacheBytes
	if target <= 0 {
		s.mu.Unlock()
		return 0, 0
	}
	var candidates []*Resource
	for _, r := range s.byID {
		if r.State == StateSynchronized && !r.IsFolder() && r.RemoteID != "" && r.Size > 0 {
			candidates = append(candidates, r)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].LastUpdate < candidates[j].LastUpdate
	})
	var evicted int
	var freed int64
	for _, r := range candidates {
		if freed >= target {
			break
		}
		p := s.ContentPath(r.RemoteID)
		var fsize int64
		if info, err := os.Stat(p); err == nil {
			fsize = info.Size()
			if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
				continue
			}
		} else {
			fsize = r.Size
		}
		r.State = StateToDownload
		s.markResourceDirtyLocked(r.ID)
		freed += fsize
		evicted++
	}
	if freed > 0 {
		s.metadata.CacheSize -= freed
		if s.metadata.CacheSize < 0 {
			s.metadata.CacheSize = 0
		}
		s.metadataDirty = true
	}
	s.mu.Unlock()
	return evicted, freed
}

// VerifyCachedMD5 reports whether the local cache file for r exists on disk
// and matches r.MD5Checksum.
func (s *Store) VerifyCachedMD5(r *Resource) bool {
	if r == nil || r.RemoteID == "" || r.MD5Checksum == "" {
		return false
	}
	return verifyFileMD5(s.ContentPath(r.RemoteID), r.MD5Checksum)
}

func verifyFileMD5(path, expectedHex string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	h := md5.New()
	if _, err := io.Copy(h, f); err != nil {
		return false
	}
	return strings.EqualFold(hex.EncodeToString(h.Sum(nil)), expectedHex)
}

// EnqueueUpload inserts a deduplicated upload_queue entry for resourceID.
func (s *Store) EnqueueUpload(resourceID int64, now float64) (*UploadEntry, error) {
	s.mu.Lock()
	for _, e := range s.uploads {
		if e.ResourceID == resourceID {
			cp := *e
			s.mu.Unlock()
			return &cp, nil
		}
	}
	s.nextUpID++
	e := &UploadEntry{
		ID:         s.nextUpID,
		ResourceID: resourceID,
		State:      UploadStateToUpload,
		LastUpdate: now,
	}
	s.uploads[e.ID] = e
	s.markUploadDirtyLocked(e.ID)
	writeThrough := !s.inMemory
	cp := *e
	s.mu.Unlock()
	if writeThrough {
		if err := s.Flush(); err != nil {
			return nil, err
		}
	}
	return &cp, nil
}

// ClaimNextUpload atomically transitions the oldest ToUpload entry to
// Uploading and returns it, or nil if none are ready.
func (s *Store) ClaimNextUpload() *UploadEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	var best *UploadEntry
	for _, e := range s.uploads {
		if e.State != UploadStateToUpload {
			continue
		}
		if best == nil || e.ID < best.ID {
			best = e
		}
	}
	if best == nil {
		return nil
	}
	best.State = UploadStateUploading
	s.markUploadDirtyLocked(best.ID)
	cp := *best
	return &cp
}

// ResetUploadEntry sets an upload entry back to UploadStateToUpload after a
// transient failure.
func (s *Store) ResetUploadEntry(id int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.uploads[id]; ok {
		e.State = UploadStateToUpload
		s.markUploadDirtyLocked(id)
	}
}

// DeleteUploadEntry removes an upload_queue entry after completion.
func (s *Store) DeleteUploadEntry(id int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.uploads[id]; ok {
		delete(s.uploads, id)
		s.markUploadDeletedLocked(id)
	}
}

// UploadQueueLength returns the current number of entries in upload_queue.
func (s *Store) UploadQueueLength() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.uploads)
}

// ResourceCount returns the number of cached metadata entries currently in memory.
func (s *Store) ResourceCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.byID)
}

func (s *Store) indexLocked(r *Resource) {
	s.byID[r.ID] = r
	s.byPath[pathKey{path: r.Path, trashed: r.Trashed}] = r
	pk := pathKey{path: r.ParentPath, trashed: r.Trashed}
	if s.byParent[pk] == nil {
		s.byParent[pk] = make(map[int64]*Resource)
	}
	s.byParent[pk][r.ID] = r
	if r.RemoteID != "" {
		if s.byRemoteID[r.RemoteID] == nil {
			s.byRemoteID[r.RemoteID] = make(map[int64]*Resource)
		}
		s.byRemoteID[r.RemoteID][r.ID] = r
	}
}

func (s *Store) unindexLocked(r *Resource) {
	delete(s.byID, r.ID)
	pk := pathKey{path: r.Path, trashed: r.Trashed}
	if s.byPath[pk] == r {
		delete(s.byPath, pk)
	}
	parentKey := pathKey{path: r.ParentPath, trashed: r.Trashed}
	if bucket := s.byParent[parentKey]; bucket != nil {
		delete(bucket, r.ID)
		if len(bucket) == 0 {
			delete(s.byParent, parentKey)
		}
	}
	if r.RemoteID != "" {
		if bucket := s.byRemoteID[r.RemoteID]; bucket != nil {
			delete(bucket, r.ID)
			if len(bucket) == 0 {
				delete(s.byRemoteID, r.RemoteID)
			}
		}
	}
}

func (s *Store) loadAllFromDB() error {
	rows, err := s.db.Query(`SELECT id, remote_id, name, mime_type, created_time, modified_time,
		viewed_by_me_time, file_extension, full_file_extension, md5_checksum, size, can_edit,
		trashed, web_view_link, export_links, version, resource_key, target_id, target_resource_key,
		file_mode_bits, uid, gid, link_target, xattrs, parent_path, path, state, last_update
		FROM resource`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			r                                                            Resource
			remoteID, name, mimeType, fileExt, fullExt, md5Sum           sql.NullString
			webView, exportLinks, resKey, targetID, targetResKey, linkT  sql.NullString
			xattrs, parentPath, resPath, stateStr                        sql.NullString
			created, modified, viewed, lastUpd                           sql.NullFloat64
			size, canEdit, trashed, version, modeBits, uid, gid          sql.NullInt64
		)
		if err := rows.Scan(
			&r.ID, &remoteID, &name, &mimeType, &created, &modified,
			&viewed, &fileExt, &fullExt, &md5Sum, &size, &canEdit,
			&trashed, &webView, &exportLinks, &version, &resKey, &targetID, &targetResKey,
			&modeBits, &uid, &gid, &linkT, &xattrs, &parentPath, &resPath, &stateStr, &lastUpd,
		); err != nil {
			return err
		}
		r.RemoteID = remoteID.String
		r.Name = name.String
		r.MimeType = mimeType.String
		r.CreatedTime = created.Float64
		r.ModifiedTime = modified.Float64
		r.ViewedByMeTime = viewed.Float64
		r.FileExtension = fileExt.String
		r.FullFileExtension = fullExt.String
		r.MD5Checksum = md5Sum.String
		r.Size = size.Int64
		r.HasSize = size.Valid
		r.CanEdit = canEdit.Int64 != 0
		r.HasCanEdit = canEdit.Valid
		r.Trashed = trashed.Int64 != 0
		r.WebViewLink = webView.String
		r.ExportLinks = exportLinks.String
		r.Version = version.Int64
		r.ResourceKey = resKey.String
		r.TargetID = targetID.String
		r.TargetResourceKey = targetResKey.String
		r.FileModeBits = modeBits.Int64
		r.HasFileModeBits = modeBits.Valid
		r.UID = uid.Int64
		r.HasUID = uid.Valid
		r.GID = gid.Int64
		r.HasGID = gid.Valid
		r.LinkTarget = linkT.String
		r.HasLinkTarget = linkT.Valid
		r.Xattrs = xattrs.String
		r.ParentPath = parentPath.String
		r.Path = resPath.String
		r.State = ResourceState(stateStr.String)
		r.LastUpdate = lastUpd.Float64
		if r.ID > s.nextID {
			s.nextID = r.ID
		}
		s.indexLocked(&r)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	var m Metadata
	var clean sql.NullInt64
	err = s.db.QueryRow(`SELECT display_name, storage_quota_limit, storage_quota_usage,
		start_page_token, cache_size, last_update, clean_shutdown FROM metadata WHERE id = 1`).Scan(
		&m.DisplayName, &m.StorageQuotaLimit, &m.StorageQuotaUsage,
		&m.StartPageToken, &m.CacheSize, &m.LastUpdate, &clean,
	)
	if err == nil {
		m.CleanShutdown = !clean.Valid || clean.Int64 != 0
		s.metadata = &m
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	urows, err := s.db.Query(`SELECT id, resource_id, state, last_update FROM upload_queue`)
	if err != nil {
		return err
	}
	defer urows.Close()
	for urows.Next() {
		var u UploadEntry
		var st string
		if err := urows.Scan(&u.ID, &u.ResourceID, &st, &u.LastUpdate); err != nil {
			return err
		}
		u.State = UploadState(st)
		if u.ID > s.nextUpID {
			s.nextUpID = u.ID
		}
		s.uploads[u.ID] = &u
	}
	return urows.Err()
}

// Flush writes only changed and deleted metadata, resources, and upload_queue
// entries to SQLite in a single WAL transaction.
func (s *Store) Flush() error {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	s.mu.Lock()
	cleared := s.clearPending
	flushMeta := s.metadataDirty
	hasChanges := cleared || flushMeta ||
		len(s.dirtyResources) > 0 || len(s.deletedResources) > 0 ||
		len(s.dirtyUploads) > 0 || len(s.deletedUploads) > 0
	if !hasChanges {
		s.mu.Unlock()
		return nil
	}

	var upsertedResources []*Resource
	if len(s.dirtyResources) > 0 {
		upsertedResources = make([]*Resource, 0, len(s.dirtyResources))
		for id := range s.dirtyResources {
			if r, ok := s.byID[id]; ok {
				upsertedResources = append(upsertedResources, r.Clone())
			}
		}
	}
	var deletedResourceIDs []int64
	if !cleared && len(s.deletedResources) > 0 {
		deletedResourceIDs = make([]int64, 0, len(s.deletedResources))
		for id := range s.deletedResources {
			deletedResourceIDs = append(deletedResourceIDs, id)
		}
	}

	var meta *Metadata
	if flushMeta && s.metadata != nil {
		cp := *s.metadata
		meta = &cp
	}

	var upsertedUploads []UploadEntry
	if len(s.dirtyUploads) > 0 {
		upsertedUploads = make([]UploadEntry, 0, len(s.dirtyUploads))
		for id := range s.dirtyUploads {
			if u, ok := s.uploads[id]; ok {
				upsertedUploads = append(upsertedUploads, *u)
			}
		}
	}
	var deletedUploadIDs []int64
	if !cleared && len(s.deletedUploads) > 0 {
		deletedUploadIDs = make([]int64, 0, len(s.deletedUploads))
		for id := range s.deletedUploads {
			deletedUploadIDs = append(deletedUploadIDs, id)
		}
	}

	s.clearPending = false
	s.metadataDirty = false
	clear(s.dirtyResources)
	clear(s.deletedResources)
	clear(s.dirtyUploads)
	clear(s.deletedUploads)
	s.mu.Unlock()

	requeue := func() {
		s.requeueFlushFailure(
			cleared,
			upsertedResources,
			deletedResourceIDs,
			flushMeta,
			upsertedUploads,
			deletedUploadIDs,
		)
	}

	tx, err := s.db.Begin()
	if err != nil {
		requeue()
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if cleared {
		if _, err := tx.Exec(`DELETE FROM resource; DELETE FROM metadata; DELETE FROM upload_queue;`); err != nil {
			requeue()
			return err
		}
	}

	if len(deletedResourceIDs) > 0 {
		delStmt, err := tx.Prepare(`DELETE FROM resource WHERE id = ?`)
		if err != nil {
			requeue()
			return err
		}
		for _, id := range deletedResourceIDs {
			if _, err := delStmt.Exec(id); err != nil {
				delStmt.Close()
				requeue()
				return err
			}
		}
		delStmt.Close()
	}

	if len(upsertedResources) > 0 {
		stmt, err := tx.Prepare(`INSERT OR REPLACE INTO resource (
			id, remote_id, name, mime_type, created_time, modified_time, viewed_by_me_time,
			file_extension, full_file_extension, md5_checksum, size, can_edit, trashed,
			web_view_link, export_links, version, resource_key, target_id, target_resource_key,
			file_mode_bits, uid, gid, link_target, xattrs, parent_path, path, state, last_update
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
		if err != nil {
			requeue()
			return err
		}
		for _, r := range upsertedResources {
			if _, err := stmt.Exec(
				r.ID, nullStr(r.RemoteID), nullStr(r.Name), nullStr(r.MimeType),
				r.CreatedTime, r.ModifiedTime, r.ViewedByMeTime,
				nullStr(r.FileExtension), nullStr(r.FullFileExtension), nullStr(r.MD5Checksum),
				nullInt(r.Size, r.HasSize), nullBool(r.CanEdit, r.HasCanEdit), boolInt(r.Trashed),
				nullStr(r.WebViewLink), nullStr(r.ExportLinks), r.Version,
				nullStr(r.ResourceKey), nullStr(r.TargetID), nullStr(r.TargetResourceKey),
				nullInt(r.FileModeBits, r.HasFileModeBits), nullInt(r.UID, r.HasUID), nullInt(r.GID, r.HasGID),
				nullStrCond(r.LinkTarget, r.HasLinkTarget), r.Xattrs, r.ParentPath, r.Path,
				string(r.State), r.LastUpdate,
			); err != nil {
				stmt.Close()
				requeue()
				return err
			}
		}
		stmt.Close()
	}

	if flushMeta {
		if meta == nil {
			if !cleared {
				if _, err := tx.Exec(`DELETE FROM metadata WHERE id = 1`); err != nil {
					requeue()
					return err
				}
			}
		} else {
			if _, err := tx.Exec(`INSERT OR REPLACE INTO metadata (
				id, display_name, storage_quota_limit, storage_quota_usage,
				start_page_token, cache_size, last_update, clean_shutdown
			) VALUES (1, ?, ?, ?, ?, ?, ?, ?)`,
				meta.DisplayName, meta.StorageQuotaLimit, meta.StorageQuotaUsage,
				meta.StartPageToken, meta.CacheSize, meta.LastUpdate, boolInt(meta.CleanShutdown),
			); err != nil {
				requeue()
				return err
			}
		}
	}

	if len(deletedUploadIDs) > 0 {
		delUStmt, err := tx.Prepare(`DELETE FROM upload_queue WHERE id = ?`)
		if err != nil {
			requeue()
			return err
		}
		for _, id := range deletedUploadIDs {
			if _, err := delUStmt.Exec(id); err != nil {
				delUStmt.Close()
				requeue()
				return err
			}
		}
		delUStmt.Close()
	}

	if len(upsertedUploads) > 0 {
		ustmt, err := tx.Prepare(`INSERT OR REPLACE INTO upload_queue (id, resource_id, state, last_update) VALUES (?, ?, ?, ?)`)
		if err != nil {
			requeue()
			return err
		}
		for _, u := range upsertedUploads {
			if _, err := ustmt.Exec(u.ID, u.ResourceID, string(u.State), u.LastUpdate); err != nil {
				ustmt.Close()
				requeue()
				return err
			}
		}
		ustmt.Close()
	}

	if err := tx.Commit(); err != nil {
		requeue()
		return err
	}

	s.lastFlush = flushStats{
		txCount:           s.lastFlush.txCount + 1,
		cleared:           cleared,
		upsertedResources: len(upsertedResources),
		deletedResources:  len(deletedResourceIDs),
		flushedMetadata:   flushMeta,
		upsertedUploads:   len(upsertedUploads),
		deletedUploads:    len(deletedUploadIDs),
	}
	return nil
}

func (s *Store) markResourceDirtyLocked(id int64) {
	delete(s.deletedResources, id)
	s.dirtyResources[id] = struct{}{}
}

func (s *Store) markResourceDeletedLocked(id int64) {
	delete(s.dirtyResources, id)
	s.deletedResources[id] = struct{}{}
}

func (s *Store) markUploadDirtyLocked(id int64) {
	delete(s.deletedUploads, id)
	s.dirtyUploads[id] = struct{}{}
}

func (s *Store) markUploadDeletedLocked(id int64) {
	delete(s.dirtyUploads, id)
	s.deletedUploads[id] = struct{}{}
}

func (s *Store) requeueFlushFailure(
	cleared bool,
	upsertedResources []*Resource,
	deletedResourceIDs []int64,
	flushMeta bool,
	upsertedUploads []UploadEntry,
	deletedUploadIDs []int64,
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cleared {
		s.clearPending = true
		s.metadataDirty = true
		clear(s.deletedResources)
		clear(s.deletedUploads)
		for id := range s.byID {
			s.dirtyResources[id] = struct{}{}
		}
		for id := range s.uploads {
			s.dirtyUploads[id] = struct{}{}
		}
		return
	}
	for _, r := range upsertedResources {
		if _, exists := s.byID[r.ID]; exists {
			if _, deleted := s.deletedResources[r.ID]; !deleted {
				s.dirtyResources[r.ID] = struct{}{}
			}
		}
	}
	for _, id := range deletedResourceIDs {
		if _, exists := s.byID[id]; !exists {
			s.deletedResources[id] = struct{}{}
		}
	}
	if flushMeta {
		s.metadataDirty = true
	}
	for _, u := range upsertedUploads {
		if _, exists := s.uploads[u.ID]; exists {
			if _, deleted := s.deletedUploads[u.ID]; !deleted {
				s.dirtyUploads[u.ID] = struct{}{}
			}
		}
	}
	for _, id := range deletedUploadIDs {
		if _, exists := s.uploads[id]; !exists {
			s.deletedUploads[id] = struct{}{}
		}
	}
}

func (s *Store) flushSnapshotStats() flushStats {
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	return s.lastFlush
}

func nullStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullStrCond(s string, ok bool) any {
	if !ok {
		return nil
	}
	return s
}

func nullInt(v int64, ok bool) any {
	if !ok {
		return nil
	}
	return v
}

func nullBool(v, ok bool) any {
	if !ok {
		return nil
	}
	return boolInt(v)
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
