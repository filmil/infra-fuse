// SPDX-License-Identifier: Apache-2.0

package cache

import (
	"crypto/md5"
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
)

const (
	// BackendSQLite keeps metadata in memory and flushes changed rows
	// incrementally to SQLite (cache.db) in WAL mode. This is the default.
	BackendSQLite = "sqlite"
	// BackendSnapshot keeps metadata in memory and persists via an atomic
	// CRC32-verified binary snapshot (cache.snap) plus a framed append-only
	// write-ahead log (cache.wal).
	BackendSnapshot = "snapshot"
	// BackendSQLiteLRU stores metadata authoritatively in SQLite (cache.db)
	// and keeps only a bounded LRU working set of hot entries in RAM.
	BackendSQLiteLRU = "sqlite-lru"
	// DefaultLRUMaxEntries is the default maximum in-memory entry count for
	// the sqlite-lru backend when Options.LRUMaxEntries is zero.
	DefaultLRUMaxEntries = 10000
)

// EvictFileFunc removes a cached content file from disk during LRU eviction
// and returns the freed byte count and whether eviction succeeded.
type EvictFileFunc func(remoteID string, fallbackSize int64) (int64, bool)

// MetadataBackend defines the swappable metadata and upload-queue storage
// contract used by Store.
type MetadataBackend interface {
	// Name returns the registered backend name (such as "sqlite").
	Name() string
	// Flush persists any buffered metadata mutations to durable storage.
	Flush() error
	// Close marks clean shutdown if applicable, flushes pending mutations,
	// and releases backend resources.
	Close() error
	// ClearMetadata removes all cached metadata, resources, and upload queue
	// entries from memory and durable storage.
	ClearMetadata() error
	// CheckCleanShutdown reports whether the previous run exited cleanly.
	CheckCleanShutdown() bool
	// SetCleanShutdown updates metadata.clean_shutdown and persists it immediately.
	SetCleanShutdown(clean bool) error
	// SelectMetadata returns a copy of the cached account metadata, or nil.
	SelectMetadata() *Metadata
	// InsertMetadata replaces the singleton account metadata row.
	InsertMetadata(m Metadata) error
	// UpdateCacheSize adds deltaBytes to metadata.CacheSize (clamped >= 0).
	UpdateCacheSize(deltaBytes int64) int64
	// SetCacheSize sets metadata.CacheSize to total.
	SetCacheSize(total int64)
	// SelectByPath looks up a cached resource by logical path and trashed flag.
	SelectByPath(path string, trashed bool) *Resource
	// SelectByID looks up a cached resource by row ID.
	SelectByID(id int64) *Resource
	// SelectByRemoteID returns all cached resources matching remoteID.
	SelectByRemoteID(remoteID string) []*Resource
	// SelectFirstByRemoteID returns one cached resource matching remoteID, or nil.
	SelectFirstByRemoteID(remoteID string) *Resource
	// SelectByParent returns all non-NotFound cached children of parentPath.
	SelectByParent(parentPath string, trashed bool) []*Resource
	// InsertResource inserts r (assigning a new ID when r.ID == 0) and returns a copy.
	InsertResource(r *Resource) (*Resource, error)
	// UpdateResource replaces the existing row matching r.ID.
	UpdateResource(r *Resource) error
	// UpdateResourceState updates only the State column for id.
	UpdateResourceState(id int64, state ResourceState) error
	// CompareAndSwapState atomically transitions id from expected to next.
	CompareAndSwapState(id int64, expected, next ResourceState) bool
	// UpdateResourceStateAndSize updates State and Size atomically for id.
	UpdateResourceStateAndSize(id int64, state ResourceState, size int64) error
	// ReplaceDirectoryChildren atomically replaces non-dirty cached children
	// under (parentPath, trashed), preserving ToUpload and Uploading entries.
	ReplaceDirectoryChildren(parentPath string, trashed bool, resources []*Resource) ([]*Resource, error)
	// DeleteResource removes the row with id.
	DeleteResource(id int64) error
	// DeleteNotFound removes any negative-cache tombstone at (path, trashed).
	DeleteNotFound(path string, trashed bool)
	// DeleteDescendants removes all cached rows whose parent_path equals
	// dirPath or lies beneath dirPath.
	DeleteDescendants(dirPath string, trashed bool)
	// TouchAllResources updates last_update on every cached resource.
	TouchAllResources(now float64)
	// InvalidateAllResources transitions every Synchronized resource back to ToDownload.
	InvalidateAllResources()
	// InvalidatePath transitions (path, trashed) to ToDownload if Synchronized.
	InvalidatePath(path string, trashed bool)
	// SelectNextFolderToFetch returns the oldest non-trashed ToDownload folder.
	SelectNextFolderToFetch() *Resource
	// EvictSynchronized evicts oldest Synchronized files using removeFile until
	// cache_size + deltaBytes <= maxCacheBytes.
	EvictSynchronized(maxCacheBytes, deltaBytes int64, removeFile EvictFileFunc) (int, int64)
	// EnqueueUpload inserts a deduplicated upload_queue entry for resourceID.
	EnqueueUpload(resourceID int64, now float64) (*UploadEntry, error)
	// ClaimNextUpload transitions the oldest ToUpload entry to Uploading.
	ClaimNextUpload() *UploadEntry
	// ResetUploadEntry sets an upload entry back to ToUpload.
	ResetUploadEntry(id int64)
	// DeleteUploadEntry removes an upload_queue entry after completion.
	DeleteUploadEntry(id int64)
	// UploadQueueLength returns the current number of entries in upload_queue.
	UploadQueueLength() int
	// ResourceCount returns the number of cached metadata resources.
	ResourceCount() int
}

// BackendFactory constructs a MetadataBackend from Options.
type BackendFactory func(opts Options) (MetadataBackend, error)

var (
	backendRegistryMu sync.RWMutex
	backendRegistry   = make(map[string]BackendFactory)
)

// RegisterBackend registers a named MetadataBackend factory.
func RegisterBackend(name string, factory BackendFactory) {
	backendRegistryMu.Lock()
	defer backendRegistryMu.Unlock()
	backendRegistry[name] = factory
}

// RegisteredBackends returns the sorted list of registered backend names.
func RegisteredBackends() []string {
	backendRegistryMu.RLock()
	defer backendRegistryMu.RUnlock()
	names := make([]string, 0, len(backendRegistry))
	for name := range backendRegistry {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// IsValidBackend reports whether name is empty (default) or a registered backend.
func IsValidBackend(name string) bool {
	if name == "" {
		return true
	}
	backendRegistryMu.RLock()
	defer backendRegistryMu.RUnlock()
	_, ok := backendRegistry[name]
	return ok
}

func openBackend(opts Options) (MetadataBackend, error) {
	name := opts.Backend
	if name == "" {
		name = BackendSQLite
	}
	backendRegistryMu.RLock()
	factory, ok := backendRegistry[name]
	backendRegistryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("cache: unknown metadata cache backend %q (available: %s)", name, strings.Join(RegisteredBackends(), ", "))
	}
	return factory(opts)
}

func isMetadataFile(name string) bool {
	return strings.HasPrefix(name, "cache.db") ||
		strings.HasPrefix(name, "cache.snap") ||
		strings.HasPrefix(name, "cache.wal")
}

// Options configures Store initialization.
type Options struct {
	// CacheDir is the directory storing metadata persistence files and cached content files.
	CacheDir string
	// Backend selects the metadata cache backend ("sqlite", "snapshot", or "sqlite-lru").
	// Empty defaults to BackendSQLite ("sqlite").
	Backend string
	// BusyTimeoutMS sets SQLite's busy_timeout pragma in milliseconds.
	BusyTimeoutMS int
	// InMemory enables periodic write-back flushing for in-memory backends.
	InMemory bool
	// FlushIntervalSec sets how often dirty in-memory state flushes to disk.
	FlushIntervalSec int
	// LRUMaxEntries sets the maximum in-memory entry count for the sqlite-lru backend.
	// Values <= 0 use DefaultLRUMaxEntries.
	LRUMaxEntries int
}

// Store provides metadata caching (via a swappable MetadataBackend) plus disk
// content cache management and LRU eviction.
type Store struct {
	cacheDir      string
	inMemory      bool
	flushInterval time.Duration
	backend       MetadataBackend

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// Open initializes the configured metadata backend in opts.CacheDir.
func Open(opts Options) (*Store, error) {
	if opts.CacheDir == "" {
		return nil, errors.New("cache: empty CacheDir")
	}
	if err := os.MkdirAll(opts.CacheDir, 0o700); err != nil {
		return nil, fmt.Errorf("cache: creating cache dir: %w", err)
	}
	backend, err := openBackend(opts)
	if err != nil {
		return nil, err
	}
	flushInterval := time.Duration(opts.FlushIntervalSec) * time.Second
	if flushInterval <= 0 {
		flushInterval = 30 * time.Second
	}
	return &Store{
		cacheDir:      opts.CacheDir,
		inMemory:      opts.InMemory,
		flushInterval: flushInterval,
		backend:       backend,
		stopCh:        make(chan struct{}),
	}, nil
}

// BackendName returns the name of the active metadata cache backend.
func (s *Store) BackendName() string {
	return s.backend.Name()
}

// StartFlusher launches the periodic flush goroutine when InMemory caching is enabled.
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

// Flush persists pending metadata mutations through the active backend.
func (s *Store) Flush() error {
	return s.backend.Flush()
}

// Close stops the background flusher, marks clean shutdown, flushes pending
// mutations, and closes the active backend.
func (s *Store) Close() error {
	select {
	case <-s.stopCh:
	default:
		close(s.stopCh)
	}
	s.wg.Wait()
	return s.backend.Close()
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
	return s.backend.CheckCleanShutdown()
}

// SetCleanShutdown updates metadata.clean_shutdown and flushes it immediately.
func (s *Store) SetCleanShutdown(clean bool) error {
	return s.backend.SetCleanShutdown(clean)
}

// Clear wipes all cached metadata in memory and durable storage and deletes
// cached content files from CacheDir.
func (s *Store) Clear() error {
	entries, err := os.ReadDir(s.cacheDir)
	if err == nil {
		for _, e := range entries {
			if isMetadataFile(e.Name()) {
				continue
			}
			_ = os.RemoveAll(filepath.Join(s.cacheDir, e.Name()))
		}
	}
	return s.backend.ClearMetadata()
}

// SelectMetadata returns a copy of the cached account metadata, or nil if none.
func (s *Store) SelectMetadata() *Metadata {
	return s.backend.SelectMetadata()
}

// InsertMetadata replaces the singleton metadata row.
func (s *Store) InsertMetadata(m Metadata) error {
	return s.backend.InsertMetadata(m)
}

// UpdateCacheSize adds deltaBytes to metadata.CacheSize (clamped at >= 0) and
// returns the updated total.
func (s *Store) UpdateCacheSize(deltaBytes int64) int64 {
	return s.backend.UpdateCacheSize(deltaBytes)
}

// ComputeDiskCacheSize scans CacheDir and synchronizes metadata.CacheSize.
func (s *Store) ComputeDiskCacheSize() int64 {
	var total int64
	entries, err := os.ReadDir(s.cacheDir)
	if err == nil {
		for _, e := range entries {
			if e.IsDir() || isMetadataFile(e.Name()) {
				continue
			}
			if info, err := e.Info(); err == nil {
				total += info.Size()
			}
		}
	}
	s.backend.SetCacheSize(total)
	return total
}

// SelectByPath looks up a cached resource by logical path and trashed flag.
func (s *Store) SelectByPath(path string, trashed bool) *Resource {
	return s.backend.SelectByPath(path, trashed)
}

// SelectByID looks up a cached resource by row ID.
func (s *Store) SelectByID(id int64) *Resource {
	return s.backend.SelectByID(id)
}

// SelectByRemoteID returns all cached resources matching remoteID.
func (s *Store) SelectByRemoteID(remoteID string) []*Resource {
	return s.backend.SelectByRemoteID(remoteID)
}

// SelectFirstByRemoteID returns a single cached resource matching remoteID, or nil.
func (s *Store) SelectFirstByRemoteID(remoteID string) *Resource {
	return s.backend.SelectFirstByRemoteID(remoteID)
}

// SelectByParent returns all non-NotFound cached children of parentPath.
func (s *Store) SelectByParent(parentPath string, trashed bool) []*Resource {
	return s.backend.SelectByParent(parentPath, trashed)
}

// InsertResource inserts r into the cache (assigning a new ID if r.ID == 0)
// and returns a copy with the assigned ID.
func (s *Store) InsertResource(r *Resource) (*Resource, error) {
	return s.backend.InsertResource(r)
}

// UpdateResource replaces the existing row with matching r.ID.
func (s *Store) UpdateResource(r *Resource) error {
	return s.backend.UpdateResource(r)
}

// UpdateResourceState updates only the State column for id.
func (s *Store) UpdateResourceState(id int64, state ResourceState) error {
	return s.backend.UpdateResourceState(id, state)
}

// CompareAndSwapState transitions resource id from expected to next atomically
// and returns true if the transition occurred.
func (s *Store) CompareAndSwapState(id int64, expected, next ResourceState) bool {
	return s.backend.CompareAndSwapState(id, expected, next)
}

// UpdateResourceStateAndSize updates State and Size atomically for id.
func (s *Store) UpdateResourceStateAndSize(id int64, state ResourceState, size int64) error {
	return s.backend.UpdateResourceStateAndSize(id, state, size)
}

// ReplaceDirectoryChildren atomically replaces all non-dirty cached children
// under (parentPath, trashed) with resources, preserving in-flight uploads.
func (s *Store) ReplaceDirectoryChildren(parentPath string, trashed bool, resources []*Resource) ([]*Resource, error) {
	return s.backend.ReplaceDirectoryChildren(parentPath, trashed, resources)
}

// DeleteResource removes the row with id from the cache.
func (s *Store) DeleteResource(id int64) error {
	return s.backend.DeleteResource(id)
}

// DeleteNotFound removes any negative-cache tombstone at (path, trashed).
func (s *Store) DeleteNotFound(path string, trashed bool) {
	s.backend.DeleteNotFound(path, trashed)
}

// DeleteDescendants removes all cached rows whose parent_path equals dirPath
// or starts with dirPath + "/".
func (s *Store) DeleteDescendants(dirPath string, trashed bool) {
	s.backend.DeleteDescendants(dirPath, trashed)
}

// TouchAllResources updates last_update on every cached resource when a Drive
// changes probe shows no remote mutations.
func (s *Store) TouchAllResources(now float64) {
	s.backend.TouchAllResources(now)
}

// InvalidateAllResources transitions every Synchronized resource back to
// ToDownload (preserving ToUpload, Uploading, and NotFound rows).
func (s *Store) InvalidateAllResources() {
	s.backend.InvalidateAllResources()
}

// InvalidatePath transitions the resource at (path, trashed) to ToDownload if
// it is currently Synchronized.
func (s *Store) InvalidatePath(path string, trashed bool) {
	s.backend.InvalidatePath(path, trashed)
}

// SelectNextFolderToFetch returns the oldest non-trashed folder currently in
// StateToDownload for background folder prefetching, or nil if none.
func (s *Store) SelectNextFolderToFetch() *Resource {
	return s.backend.SelectNextFolderToFetch()
}

// ShrinkCache evicts oldest Synchronized cached files from disk until
// cache_size + deltaBytes <= maxCacheBytes. It returns the count of evicted
// files and total freed bytes.
func (s *Store) ShrinkCache(maxCacheBytes, deltaBytes int64) (int, int64) {
	if maxCacheBytes <= 0 {
		return 0, 0
	}
	return s.backend.EvictSynchronized(maxCacheBytes, deltaBytes, func(remoteID string, fallbackSize int64) (int64, bool) {
		p := s.ContentPath(remoteID)
		if info, err := os.Stat(p); err == nil {
			fsize := info.Size()
			if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
				return 0, false
			}
			return fsize, true
		}
		return fallbackSize, true
	})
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
	return s.backend.EnqueueUpload(resourceID, now)
}

// ClaimNextUpload atomically transitions the oldest ToUpload entry to
// Uploading and returns it, or nil if none are ready.
func (s *Store) ClaimNextUpload() *UploadEntry {
	return s.backend.ClaimNextUpload()
}

// ResetUploadEntry sets an upload entry back to UploadStateToUpload after a
// transient failure.
func (s *Store) ResetUploadEntry(id int64) {
	s.backend.ResetUploadEntry(id)
}

// DeleteUploadEntry removes an upload_queue entry after completion.
func (s *Store) DeleteUploadEntry(id int64) {
	s.backend.DeleteUploadEntry(id)
}

// UploadQueueLength returns the current number of entries in upload_queue.
func (s *Store) UploadQueueLength() int {
	return s.backend.UploadQueueLength()
}

// ResourceCount returns the number of cached metadata entries.
func (s *Store) ResourceCount() int {
	return s.backend.ResourceCount()
}
