// SPDX-License-Identifier: Apache-2.0

package cache

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

type pathKey struct {
	path    string
	trashed bool
}

// flushStats records row counts applied by the most recent incremental Flush.
type flushStats struct {
	txCount           int64
	cleared           bool
	upsertedResources int
	deletedResources  int
	flushedMetadata   bool
	upsertedUploads   int
	deletedUploads    int
}

// deltaBatch holds an immutable snapshot of metadata changes pending flush.
type deltaBatch struct {
	Cleared            bool
	UpsertedResources  []*Resource
	DeletedResourceIDs []int64
	FlushMeta          bool
	Meta               *Metadata
	UpsertedUploads    []UploadEntry
	DeletedUploadIDs   []int64
}

// snapshotData holds a complete serializable copy of all metadata tables.
type snapshotData struct {
	Resources []*Resource
	Metadata  *Metadata
	Uploads   []UploadEntry
	NextID    int64
	NextUpID  int64
}

// memIndex provides indexed in-memory storage and delta tracking shared by
// in-memory backends (sqlite and snapshot).
type memIndex struct {
	cacheDir string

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
}

func newMemIndex(cacheDir string) *memIndex {
	return &memIndex{
		cacheDir:         cacheDir,
		byID:             make(map[int64]*Resource),
		byPath:           make(map[pathKey]*Resource),
		byParent:         make(map[pathKey]map[int64]*Resource),
		byRemoteID:       make(map[string]map[int64]*Resource),
		uploads:          make(map[int64]*UploadEntry),
		dirtyResources:   make(map[int64]struct{}),
		deletedResources: make(map[int64]struct{}),
		dirtyUploads:     make(map[int64]struct{}),
		deletedUploads:   make(map[int64]struct{}),
	}
}

func (m *memIndex) contentPath(remoteID string) string {
	return filepath.Join(m.cacheDir, remoteID)
}

func (m *memIndex) checkCleanShutdown() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.metadata == nil {
		return true
	}
	return m.metadata.CleanShutdown
}

func (m *memIndex) setCleanShutdown(clean bool) {
	m.mu.Lock()
	if m.metadata != nil && m.metadata.CleanShutdown != clean {
		m.metadata.CleanShutdown = clean
		m.metadataDirty = true
	}
	m.mu.Unlock()
}

func (m *memIndex) hasPendingChanges() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.clearPending || m.metadataDirty ||
		len(m.dirtyResources) > 0 || len(m.deletedResources) > 0 ||
		len(m.dirtyUploads) > 0 || len(m.deletedUploads) > 0
}

func (m *memIndex) clearAll() {
	m.mu.Lock()
	m.byID = make(map[int64]*Resource)
	m.byPath = make(map[pathKey]*Resource)
	m.byParent = make(map[pathKey]map[int64]*Resource)
	m.byRemoteID = make(map[string]map[int64]*Resource)
	m.uploads = make(map[int64]*UploadEntry)
	m.metadata = nil
	m.nextID = 0
	m.nextUpID = 0
	m.dirtyResources = make(map[int64]struct{})
	m.deletedResources = make(map[int64]struct{})
	m.dirtyUploads = make(map[int64]struct{})
	m.deletedUploads = make(map[int64]struct{})
	m.metadataDirty = true
	m.clearPending = true
	m.mu.Unlock()
}

func (m *memIndex) selectMetadata() *Metadata {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.metadata == nil {
		return nil
	}
	cp := *m.metadata
	return &cp
}

func (m *memIndex) insertMetadata(meta Metadata) {
	m.mu.Lock()
	cp := meta
	m.metadata = &cp
	m.metadataDirty = true
	m.mu.Unlock()
}

func (m *memIndex) updateCacheSize(deltaBytes int64) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.metadata == nil {
		return 0
	}
	m.metadata.CacheSize += deltaBytes
	if m.metadata.CacheSize < 0 {
		m.metadata.CacheSize = 0
	}
	m.metadataDirty = true
	return m.metadata.CacheSize
}

func (m *memIndex) setCacheSize(total int64) {
	m.mu.Lock()
	if m.metadata != nil {
		m.metadata.CacheSize = total
		m.metadataDirty = true
	}
	m.mu.Unlock()
}

func (m *memIndex) selectByPath(path string, trashed bool) *Resource {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.byPath[pathKey{path: path, trashed: trashed}].Clone()
}

func (m *memIndex) selectByID(id int64) *Resource {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.byID[id].Clone()
}

func (m *memIndex) selectByRemoteID(remoteID string) []*Resource {
	m.mu.RLock()
	defer m.mu.RUnlock()
	bucket := m.byRemoteID[remoteID]
	out := make([]*Resource, 0, len(bucket))
	for _, r := range bucket {
		out = append(out, r.Clone())
	}
	return out
}

func (m *memIndex) selectFirstByRemoteID(remoteID string) *Resource {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, r := range m.byRemoteID[remoteID] {
		return r.Clone()
	}
	return nil
}

func (m *memIndex) selectByParent(parentPath string, trashed bool) []*Resource {
	m.mu.RLock()
	defer m.mu.RUnlock()
	bucket := m.byParent[pathKey{path: parentPath, trashed: trashed}]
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

func (m *memIndex) insertResource(r *Resource) *Resource {
	m.mu.Lock()
	cp := r.Clone()
	if cp.ID == 0 {
		m.nextID++
		cp.ID = m.nextID
	} else if cp.ID > m.nextID {
		m.nextID = cp.ID
	}
	if existing, ok := m.byPath[pathKey{path: cp.Path, trashed: cp.Trashed}]; ok && existing.ID != cp.ID {
		m.unindexLocked(existing)
		m.markResourceDeletedLocked(existing.ID)
	}
	m.indexLocked(cp)
	m.markResourceDirtyLocked(cp.ID)
	out := cp.Clone()
	m.mu.Unlock()
	return out
}

func (m *memIndex) updateResource(r *Resource) {
	m.mu.Lock()
	if old, ok := m.byID[r.ID]; ok {
		m.unindexLocked(old)
	}
	cp := r.Clone()
	if cp.ID > m.nextID {
		m.nextID = cp.ID
	}
	if existing, ok := m.byPath[pathKey{path: cp.Path, trashed: cp.Trashed}]; ok && existing.ID != cp.ID {
		m.unindexLocked(existing)
		m.markResourceDeletedLocked(existing.ID)
	}
	m.indexLocked(cp)
	m.markResourceDirtyLocked(cp.ID)
	m.mu.Unlock()
}

func (m *memIndex) updateResourceState(id int64, state ResourceState) {
	m.mu.Lock()
	if r, ok := m.byID[id]; ok {
		r.State = state
		m.markResourceDirtyLocked(id)
	}
	m.mu.Unlock()
}

func (m *memIndex) compareAndSwapState(id int64, expected, next ResourceState) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.byID[id]
	if !ok || r.State != expected {
		return false
	}
	r.State = next
	m.markResourceDirtyLocked(id)
	return true
}

func (m *memIndex) updateResourceStateAndSize(id int64, state ResourceState, size int64) {
	m.mu.Lock()
	if r, ok := m.byID[id]; ok {
		r.State = state
		r.Size = size
		r.HasSize = true
		m.markResourceDirtyLocked(id)
	}
	m.mu.Unlock()
}

func (m *memIndex) replaceDirectoryChildren(parentPath string, trashed bool, resources []*Resource) []*Resource {
	m.mu.Lock()
	pk := pathKey{path: parentPath, trashed: trashed}
	preserved := make(map[string]*Resource)
	if oldBucket, ok := m.byParent[pk]; ok {
		oldList := make([]*Resource, 0, len(oldBucket))
		for _, r := range oldBucket {
			oldList = append(oldList, r)
		}
		for _, r := range oldList {
			if r.State == StateToUpload || r.State == StateUploading {
				preserved[r.RemoteID] = r
				continue
			}
			m.unindexLocked(r)
			m.markResourceDeletedLocked(r.ID)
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
			m.nextID++
			cp.ID = m.nextID
		} else if cp.ID > m.nextID {
			m.nextID = cp.ID
		}
		if cp.RemoteID != "" && cp.State == StateToDownload && !cp.IsFolder() {
			if _, err := os.Stat(m.contentPath(cp.RemoteID)); err == nil && cp.MD5Checksum != "" {
				if verifyFileMD5(m.contentPath(cp.RemoteID), cp.MD5Checksum) {
					cp.State = StateSynchronized
				}
			}
		}
		if existing, ok := m.byPath[pathKey{path: cp.Path, trashed: cp.Trashed}]; ok && existing.ID != cp.ID {
			m.unindexLocked(existing)
			m.markResourceDeletedLocked(existing.ID)
		}
		m.indexLocked(cp)
		m.markResourceDirtyLocked(cp.ID)
		inserted = append(inserted, cp.Clone())
	}
	m.mu.Unlock()
	return inserted
}

func (m *memIndex) deleteResource(id int64) {
	m.mu.Lock()
	if r, ok := m.byID[id]; ok {
		m.unindexLocked(r)
		m.markResourceDeletedLocked(id)
	}
	m.mu.Unlock()
}

func (m *memIndex) deleteNotFound(path string, trashed bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.byPath[pathKey{path: path, trashed: trashed}]; ok && r.State == StateNotFound {
		m.unindexLocked(r)
		m.markResourceDeletedLocked(r.ID)
	}
}

func (m *memIndex) deleteDescendants(dirPath string, trashed bool) {
	prefix := dirPath
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var toDelete []*Resource
	for _, r := range m.byID {
		if r.Trashed != trashed {
			continue
		}
		if r.ParentPath == dirPath || strings.HasPrefix(r.ParentPath, prefix) {
			toDelete = append(toDelete, r)
		}
	}
	for _, r := range toDelete {
		m.unindexLocked(r)
		m.markResourceDeletedLocked(r.ID)
	}
}

func (m *memIndex) touchAllResources(now float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, r := range m.byID {
		r.LastUpdate = now
		m.markResourceDirtyLocked(r.ID)
	}
}

func (m *memIndex) invalidateAllResources() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, r := range m.byID {
		if r.State == StateSynchronized {
			r.State = StateToDownload
			m.markResourceDirtyLocked(r.ID)
		}
	}
}

func (m *memIndex) invalidatePath(path string, trashed bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.byPath[pathKey{path: path, trashed: trashed}]; ok && r.State == StateSynchronized {
		r.State = StateToDownload
		m.markResourceDirtyLocked(r.ID)
	}
}

func (m *memIndex) selectNextFolderToFetch() *Resource {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var best *Resource
	for _, r := range m.byID {
		if r.Trashed || !r.IsFolder() || r.State != StateToDownload {
			continue
		}
		if best == nil || r.LastUpdate < best.LastUpdate {
			best = r
		}
	}
	return best.Clone()
}

func (m *memIndex) evictSynchronized(maxCacheBytes, deltaBytes int64, removeFile EvictFileFunc) (int, int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.metadata == nil {
		return 0, 0
	}
	target := m.metadata.CacheSize + deltaBytes - maxCacheBytes
	if target <= 0 {
		return 0, 0
	}
	var candidates []*Resource
	for _, r := range m.byID {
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
		fsize, ok := removeFile(r.RemoteID, r.Size)
		if !ok {
			continue
		}
		r.State = StateToDownload
		m.markResourceDirtyLocked(r.ID)
		freed += fsize
		evicted++
	}
	if freed > 0 {
		m.metadata.CacheSize -= freed
		if m.metadata.CacheSize < 0 {
			m.metadata.CacheSize = 0
		}
		m.metadataDirty = true
	}
	return evicted, freed
}

func (m *memIndex) enqueueUpload(resourceID int64, now float64) (*UploadEntry, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.uploads {
		if e.ResourceID == resourceID {
			cp := *e
			return &cp, false
		}
	}
	m.nextUpID++
	e := &UploadEntry{
		ID:         m.nextUpID,
		ResourceID: resourceID,
		State:      UploadStateToUpload,
		LastUpdate: now,
	}
	m.uploads[e.ID] = e
	m.markUploadDirtyLocked(e.ID)
	cp := *e
	return &cp, true
}

func (m *memIndex) claimNextUpload() *UploadEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	var best *UploadEntry
	for _, e := range m.uploads {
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
	m.markUploadDirtyLocked(best.ID)
	cp := *best
	return &cp
}

func (m *memIndex) resetUploadEntry(id int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e, ok := m.uploads[id]; ok {
		e.State = UploadStateToUpload
		m.markUploadDirtyLocked(id)
	}
}

func (m *memIndex) deleteUploadEntry(id int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.uploads[id]; ok {
		delete(m.uploads, id)
		m.markUploadDeletedLocked(id)
	}
}

func (m *memIndex) uploadQueueLength() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.uploads)
}

func (m *memIndex) resourceCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.byID)
}

func (m *memIndex) indexLocked(r *Resource) {
	m.byID[r.ID] = r
	m.byPath[pathKey{path: r.Path, trashed: r.Trashed}] = r
	pk := pathKey{path: r.ParentPath, trashed: r.Trashed}
	if m.byParent[pk] == nil {
		m.byParent[pk] = make(map[int64]*Resource)
	}
	m.byParent[pk][r.ID] = r
	if r.RemoteID != "" {
		if m.byRemoteID[r.RemoteID] == nil {
			m.byRemoteID[r.RemoteID] = make(map[int64]*Resource)
		}
		m.byRemoteID[r.RemoteID][r.ID] = r
	}
}

func (m *memIndex) unindexLocked(r *Resource) {
	delete(m.byID, r.ID)
	pk := pathKey{path: r.Path, trashed: r.Trashed}
	if m.byPath[pk] == r {
		delete(m.byPath, pk)
	}
	parentKey := pathKey{path: r.ParentPath, trashed: r.Trashed}
	if bucket := m.byParent[parentKey]; bucket != nil {
		delete(bucket, r.ID)
		if len(bucket) == 0 {
			delete(m.byParent, parentKey)
		}
	}
	if r.RemoteID != "" {
		if bucket := m.byRemoteID[r.RemoteID]; bucket != nil {
			delete(bucket, r.ID)
			if len(bucket) == 0 {
				delete(m.byRemoteID, r.RemoteID)
			}
		}
	}
}

func (m *memIndex) markResourceDirtyLocked(id int64) {
	delete(m.deletedResources, id)
	m.dirtyResources[id] = struct{}{}
}

func (m *memIndex) markResourceDeletedLocked(id int64) {
	delete(m.dirtyResources, id)
	m.deletedResources[id] = struct{}{}
}

func (m *memIndex) markUploadDirtyLocked(id int64) {
	delete(m.deletedUploads, id)
	m.dirtyUploads[id] = struct{}{}
}

func (m *memIndex) markUploadDeletedLocked(id int64) {
	delete(m.dirtyUploads, id)
	m.deletedUploads[id] = struct{}{}
}

func (m *memIndex) takeDelta() (deltaBatch, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cleared := m.clearPending
	flushMeta := m.metadataDirty
	hasChanges := cleared || flushMeta ||
		len(m.dirtyResources) > 0 || len(m.deletedResources) > 0 ||
		len(m.dirtyUploads) > 0 || len(m.deletedUploads) > 0
	if !hasChanges {
		return deltaBatch{}, false
	}

	b := deltaBatch{
		Cleared:   cleared,
		FlushMeta: flushMeta,
	}
	if len(m.dirtyResources) > 0 {
		b.UpsertedResources = make([]*Resource, 0, len(m.dirtyResources))
		for id := range m.dirtyResources {
			if r, ok := m.byID[id]; ok {
				b.UpsertedResources = append(b.UpsertedResources, r.Clone())
			}
		}
	}
	if !cleared && len(m.deletedResources) > 0 {
		b.DeletedResourceIDs = make([]int64, 0, len(m.deletedResources))
		for id := range m.deletedResources {
			b.DeletedResourceIDs = append(b.DeletedResourceIDs, id)
		}
	}
	if flushMeta && m.metadata != nil {
		cp := *m.metadata
		b.Meta = &cp
	}
	if len(m.dirtyUploads) > 0 {
		b.UpsertedUploads = make([]UploadEntry, 0, len(m.dirtyUploads))
		for id := range m.dirtyUploads {
			if u, ok := m.uploads[id]; ok {
				b.UpsertedUploads = append(b.UpsertedUploads, *u)
			}
		}
	}
	if !cleared && len(m.deletedUploads) > 0 {
		b.DeletedUploadIDs = make([]int64, 0, len(m.deletedUploads))
		for id := range m.deletedUploads {
			b.DeletedUploadIDs = append(b.DeletedUploadIDs, id)
		}
	}

	m.clearPending = false
	m.metadataDirty = false
	clear(m.dirtyResources)
	clear(m.deletedResources)
	clear(m.dirtyUploads)
	clear(m.deletedUploads)
	return b, true
}

func (m *memIndex) requeueDelta(b deltaBatch) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if b.Cleared {
		m.clearPending = true
		m.metadataDirty = true
		clear(m.deletedResources)
		clear(m.deletedUploads)
		for id := range m.byID {
			m.dirtyResources[id] = struct{}{}
		}
		for id := range m.uploads {
			m.dirtyUploads[id] = struct{}{}
		}
		return
	}
	for _, r := range b.UpsertedResources {
		if _, exists := m.byID[r.ID]; exists {
			if _, deleted := m.deletedResources[r.ID]; !deleted {
				m.dirtyResources[r.ID] = struct{}{}
			}
		}
	}
	for _, id := range b.DeletedResourceIDs {
		if _, exists := m.byID[id]; !exists {
			m.deletedResources[id] = struct{}{}
		}
	}
	if b.FlushMeta {
		m.metadataDirty = true
	}
	for _, u := range b.UpsertedUploads {
		if _, exists := m.uploads[u.ID]; exists {
			if _, deleted := m.deletedUploads[u.ID]; !deleted {
				m.dirtyUploads[u.ID] = struct{}{}
			}
		}
	}
	for _, id := range b.DeletedUploadIDs {
		if _, exists := m.uploads[id]; !exists {
			m.deletedUploads[id] = struct{}{}
		}
	}
}

func (m *memIndex) fullSnapshotAndClearPending() snapshotData {
	m.mu.Lock()
	defer m.mu.Unlock()
	snap := snapshotData{
		Resources: make([]*Resource, 0, len(m.byID)),
		Uploads:   make([]UploadEntry, 0, len(m.uploads)),
		NextID:    m.nextID,
		NextUpID:  m.nextUpID,
	}
	for _, r := range m.byID {
		snap.Resources = append(snap.Resources, r.Clone())
	}
	if m.metadata != nil {
		cp := *m.metadata
		snap.Metadata = &cp
	}
	for _, u := range m.uploads {
		snap.Uploads = append(snap.Uploads, *u)
	}
	m.clearPending = false
	m.metadataDirty = false
	clear(m.dirtyResources)
	clear(m.deletedResources)
	clear(m.dirtyUploads)
	clear(m.deletedUploads)
	return snap
}

func (m *memIndex) loadSnapshotLocked(snap snapshotData) {
	m.byID = make(map[int64]*Resource, len(snap.Resources))
	m.byPath = make(map[pathKey]*Resource, len(snap.Resources))
	m.byParent = make(map[pathKey]map[int64]*Resource)
	m.byRemoteID = make(map[string]map[int64]*Resource)
	m.uploads = make(map[int64]*UploadEntry, len(snap.Uploads))
	m.nextID = snap.NextID
	m.nextUpID = snap.NextUpID
	if snap.Metadata != nil {
		cp := *snap.Metadata
		m.metadata = &cp
	} else {
		m.metadata = nil
	}
	for _, r := range snap.Resources {
		cp := r.Clone()
		if cp.ID > m.nextID {
			m.nextID = cp.ID
		}
		m.indexLocked(cp)
	}
	for _, u := range snap.Uploads {
		cp := u
		if cp.ID > m.nextUpID {
			m.nextUpID = cp.ID
		}
		m.uploads[cp.ID] = &cp
	}
}

func (m *memIndex) applyDeltaLocked(b deltaBatch) {
	if b.Cleared {
		m.byID = make(map[int64]*Resource)
		m.byPath = make(map[pathKey]*Resource)
		m.byParent = make(map[pathKey]map[int64]*Resource)
		m.byRemoteID = make(map[string]map[int64]*Resource)
		m.uploads = make(map[int64]*UploadEntry)
		m.metadata = nil
		m.nextID = 0
		m.nextUpID = 0
	}
	for _, id := range b.DeletedResourceIDs {
		if old, ok := m.byID[id]; ok {
			m.unindexLocked(old)
		}
	}
	for _, r := range b.UpsertedResources {
		if old, ok := m.byID[r.ID]; ok {
			m.unindexLocked(old)
		}
		cp := r.Clone()
		if cp.ID > m.nextID {
			m.nextID = cp.ID
		}
		if existing, ok := m.byPath[pathKey{path: cp.Path, trashed: cp.Trashed}]; ok && existing.ID != cp.ID {
			m.unindexLocked(existing)
		}
		m.indexLocked(cp)
	}
	if b.FlushMeta {
		if b.Meta == nil {
			m.metadata = nil
		} else {
			cp := *b.Meta
			m.metadata = &cp
		}
	}
	for _, id := range b.DeletedUploadIDs {
		delete(m.uploads, id)
	}
	for _, u := range b.UpsertedUploads {
		cp := u
		if cp.ID > m.nextUpID {
			m.nextUpID = cp.ID
		}
		m.uploads[cp.ID] = &cp
	}
}

func (m *memIndex) recoverInFlightStatesLocked() {
	for _, r := range m.byID {
		switch r.State {
		case StateDownloading:
			r.State = StateToDownload
		case StateUploading:
			r.State = StateToUpload
		}
	}
}
