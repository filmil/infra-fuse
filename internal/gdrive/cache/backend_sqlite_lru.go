// SPDX-License-Identifier: Apache-2.0

package cache

import (
	"container/list"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

func init() {
	RegisterBackend(BackendSQLiteLRU, newSQLiteLRUBackend)
}

type lruEntry struct {
	res *Resource
}

// sqliteLRUBackend implements BackendSQLiteLRU (Option C): SQLite is the
// authoritative on-disk store and RAM holds at most maxEntries hot Resource
// entries in an LRU cache.
type sqliteLRUBackend struct {
	cacheDir   string
	maxEntries int
	db         *sql.DB

	mu       sync.Mutex
	nextID   int64
	nextUpID int64
	metadata *Metadata

	lru    *list.List
	byID   map[int64]*list.Element
	byPath map[pathKey]*list.Element
}

func newSQLiteLRUBackend(opts Options) (MetadataBackend, error) {
	db, err := openSQLiteDB(opts.CacheDir, opts.BusyTimeoutMS)
	if err != nil {
		return nil, err
	}
	maxEntries := opts.LRUMaxEntries
	if maxEntries <= 0 {
		maxEntries = DefaultLRUMaxEntries
	}
	b := &sqliteLRUBackend{
		cacheDir:   opts.CacheDir,
		maxEntries: maxEntries,
		db:         db,
		lru:        list.New(),
		byID:       make(map[int64]*list.Element),
		byPath:     make(map[pathKey]*list.Element),
	}
	if err := b.initState(); err != nil {
		db.Close()
		return nil, fmt.Errorf("cache: initializing sqlite-lru state: %w", err)
	}
	return b, nil
}

func (b *sqliteLRUBackend) Name() string { return BackendSQLiteLRU }

func (b *sqliteLRUBackend) initState() error {
	var maxResID, maxUpID sql.NullInt64
	if err := b.db.QueryRow(`SELECT MAX(id) FROM resource`).Scan(&maxResID); err != nil {
		return err
	}
	if maxResID.Valid {
		b.nextID = maxResID.Int64
	}
	if err := b.db.QueryRow(`SELECT MAX(id) FROM upload_queue`).Scan(&maxUpID); err != nil {
		return err
	}
	if maxUpID.Valid {
		b.nextUpID = maxUpID.Int64
	}

	var m Metadata
	var clean sql.NullInt64
	err := b.db.QueryRow(`SELECT display_name, storage_quota_limit, storage_quota_usage,
		start_page_token, cache_size, last_update, clean_shutdown FROM metadata WHERE id = 1`).Scan(
		&m.DisplayName, &m.StorageQuotaLimit, &m.StorageQuotaUsage,
		&m.StartPageToken, &m.CacheSize, &m.LastUpdate, &clean,
	)
	if err == nil {
		m.CleanShutdown = !clean.Valid || clean.Int64 != 0
		b.metadata = &m
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	return nil
}

func (b *sqliteLRUBackend) contentPath(remoteID string) string {
	return filepath.Join(b.cacheDir, remoteID)
}

func (b *sqliteLRUBackend) inMemoryCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lru.Len()
}

func (b *sqliteLRUBackend) lruPutLocked(r *Resource) {
	cp := r.Clone()
	pk := pathKey{path: cp.Path, trashed: cp.Trashed}
	if el, ok := b.byID[cp.ID]; ok {
		old := el.Value.(*lruEntry).res
		oldPK := pathKey{path: old.Path, trashed: old.Trashed}
		if b.byPath[oldPK] == el {
			delete(b.byPath, oldPK)
		}
		el.Value.(*lruEntry).res = cp
		b.byPath[pk] = el
		b.lru.MoveToFront(el)
		return
	}
	if existing, ok := b.byPath[pk]; ok {
		b.lruRemoveElementLocked(existing)
	}
	el := b.lru.PushFront(&lruEntry{res: cp})
	b.byID[cp.ID] = el
	b.byPath[pk] = el
	for b.lru.Len() > b.maxEntries {
		tail := b.lru.Back()
		if tail == nil {
			break
		}
		b.lruRemoveElementLocked(tail)
	}
}

func (b *sqliteLRUBackend) lruRemoveElementLocked(el *list.Element) {
	ent := el.Value.(*lruEntry)
	delete(b.byID, ent.res.ID)
	pk := pathKey{path: ent.res.Path, trashed: ent.res.Trashed}
	if b.byPath[pk] == el {
		delete(b.byPath, pk)
	}
	b.lru.Remove(el)
}

func (b *sqliteLRUBackend) lruRemoveIDLocked(id int64) {
	if el, ok := b.byID[id]; ok {
		b.lruRemoveElementLocked(el)
	}
}

func (b *sqliteLRUBackend) lruRemovePathLocked(path string, trashed bool) {
	if el, ok := b.byPath[pathKey{path: path, trashed: trashed}]; ok {
		b.lruRemoveElementLocked(el)
	}
}

func (b *sqliteLRUBackend) lruClearLocked() {
	b.lru.Init()
	clear(b.byID)
	clear(b.byPath)
}

func (b *sqliteLRUBackend) persistMetadataLocked() error {
	if b.metadata == nil {
		_, err := b.db.Exec(`DELETE FROM metadata WHERE id = 1`)
		return err
	}
	_, err := b.db.Exec(`INSERT OR REPLACE INTO metadata (
		id, display_name, storage_quota_limit, storage_quota_usage,
		start_page_token, cache_size, last_update, clean_shutdown
	) VALUES (1, ?, ?, ?, ?, ?, ?, ?)`,
		b.metadata.DisplayName, b.metadata.StorageQuotaLimit, b.metadata.StorageQuotaUsage,
		b.metadata.StartPageToken, b.metadata.CacheSize, b.metadata.LastUpdate, boolInt(b.metadata.CleanShutdown),
	)
	return err
}

func (b *sqliteLRUBackend) Flush() error {
	// Writes go directly to SQLite WAL; nothing buffered to flush.
	return nil
}

func (b *sqliteLRUBackend) Close() error {
	b.mu.Lock()
	var persistErr error
	if b.metadata != nil {
		b.metadata.CleanShutdown = true
		persistErr = b.persistMetadataLocked()
	}
	b.mu.Unlock()
	closeErr := b.db.Close()
	if persistErr != nil {
		return persistErr
	}
	return closeErr
}

func (b *sqliteLRUBackend) ClearMetadata() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, err := b.db.Exec(`DELETE FROM resource; DELETE FROM metadata; DELETE FROM upload_queue;`); err != nil {
		return err
	}
	b.lruClearLocked()
	b.metadata = nil
	b.nextID = 0
	b.nextUpID = 0
	return nil
}

func (b *sqliteLRUBackend) CheckCleanShutdown() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.metadata == nil {
		return true
	}
	return b.metadata.CleanShutdown
}

func (b *sqliteLRUBackend) SetCleanShutdown(clean bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.metadata == nil {
		return nil
	}
	b.metadata.CleanShutdown = clean
	return b.persistMetadataLocked()
}

func (b *sqliteLRUBackend) SelectMetadata() *Metadata {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.metadata == nil {
		return nil
	}
	cp := *b.metadata
	return &cp
}

func (b *sqliteLRUBackend) InsertMetadata(m Metadata) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	cp := m
	b.metadata = &cp
	return b.persistMetadataLocked()
}

func (b *sqliteLRUBackend) UpdateCacheSize(deltaBytes int64) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.metadata == nil {
		return 0
	}
	b.metadata.CacheSize += deltaBytes
	if b.metadata.CacheSize < 0 {
		b.metadata.CacheSize = 0
	}
	_ = b.persistMetadataLocked()
	return b.metadata.CacheSize
}

func (b *sqliteLRUBackend) SetCacheSize(total int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.metadata != nil {
		b.metadata.CacheSize = total
		_ = b.persistMetadataLocked()
	}
}

func (b *sqliteLRUBackend) SelectByPath(path string, trashed bool) *Resource {
	b.mu.Lock()
	defer b.mu.Unlock()
	if el, ok := b.byPath[pathKey{path: path, trashed: trashed}]; ok {
		b.lru.MoveToFront(el)
		return el.Value.(*lruEntry).res.Clone()
	}
	row := b.db.QueryRow(`SELECT `+resourceSelectCols+` FROM resource WHERE path = ? AND trashed = ? LIMIT 1`, path, boolInt(trashed))
	r, err := scanResource(row)
	if err != nil {
		return nil
	}
	b.lruPutLocked(r)
	return r.Clone()
}

func (b *sqliteLRUBackend) SelectByID(id int64) *Resource {
	b.mu.Lock()
	defer b.mu.Unlock()
	if el, ok := b.byID[id]; ok {
		b.lru.MoveToFront(el)
		return el.Value.(*lruEntry).res.Clone()
	}
	row := b.db.QueryRow(`SELECT `+resourceSelectCols+` FROM resource WHERE id = ?`, id)
	r, err := scanResource(row)
	if err != nil {
		return nil
	}
	b.lruPutLocked(r)
	return r.Clone()
}

func (b *sqliteLRUBackend) SelectByRemoteID(remoteID string) []*Resource {
	b.mu.Lock()
	defer b.mu.Unlock()
	rows, err := b.db.Query(`SELECT `+resourceSelectCols+` FROM resource WHERE remote_id = ?`, remoteID)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []*Resource
	for rows.Next() {
		r, err := scanResource(rows)
		if err != nil {
			continue
		}
		out = append(out, r)
	}
	return out
}

func (b *sqliteLRUBackend) SelectFirstByRemoteID(remoteID string) *Resource {
	b.mu.Lock()
	defer b.mu.Unlock()
	row := b.db.QueryRow(`SELECT `+resourceSelectCols+` FROM resource WHERE remote_id = ? LIMIT 1`, remoteID)
	r, err := scanResource(row)
	if err != nil {
		return nil
	}
	b.lruPutLocked(r)
	return r.Clone()
}

func (b *sqliteLRUBackend) SelectByParent(parentPath string, trashed bool) []*Resource {
	b.mu.Lock()
	defer b.mu.Unlock()
	rows, err := b.db.Query(
		`SELECT `+resourceSelectCols+` FROM resource WHERE parent_path = ? AND trashed = ? AND state != ? ORDER BY path ASC`,
		parentPath, boolInt(trashed), string(StateNotFound),
	)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []*Resource
	for rows.Next() {
		r, err := scanResource(rows)
		if err != nil {
			continue
		}
		out = append(out, r)
	}
	return out
}

func (b *sqliteLRUBackend) InsertResource(r *Resource) (*Resource, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	cp := r.Clone()
	if cp.ID == 0 {
		b.nextID++
		cp.ID = b.nextID
	} else if cp.ID > b.nextID {
		b.nextID = cp.ID
	}

	tx, err := b.db.Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`DELETE FROM resource WHERE path = ? AND trashed = ? AND id != ?`, cp.Path, boolInt(cp.Trashed), cp.ID); err != nil {
		return nil, err
	}
	if err := execUpsertResource(func(args ...any) (sql.Result, error) {
		return tx.Exec(resourceUpsertSQL, args...)
	}, cp); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}

	b.lruRemovePathLocked(cp.Path, cp.Trashed)
	b.lruPutLocked(cp)
	return cp.Clone(), nil
}

func (b *sqliteLRUBackend) UpdateResource(r *Resource) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	cp := r.Clone()
	if cp.ID > b.nextID {
		b.nextID = cp.ID
	}

	tx, err := b.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`DELETE FROM resource WHERE path = ? AND trashed = ? AND id != ?`, cp.Path, boolInt(cp.Trashed), cp.ID); err != nil {
		return err
	}
	if err := execUpsertResource(func(args ...any) (sql.Result, error) {
		return tx.Exec(resourceUpsertSQL, args...)
	}, cp); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}

	b.lruPutLocked(cp)
	return nil
}

func (b *sqliteLRUBackend) UpdateResourceState(id int64, state ResourceState) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, err := b.db.Exec(`UPDATE resource SET state = ? WHERE id = ?`, string(state), id); err != nil {
		return err
	}
	if el, ok := b.byID[id]; ok {
		el.Value.(*lruEntry).res.State = state
	}
	return nil
}

func (b *sqliteLRUBackend) CompareAndSwapState(id int64, expected, next ResourceState) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	res, err := b.db.Exec(`UPDATE resource SET state = ? WHERE id = ? AND state = ?`, string(next), id, string(expected))
	if err != nil {
		return false
	}
	n, err := res.RowsAffected()
	if err != nil || n == 0 {
		return false
	}
	if el, ok := b.byID[id]; ok {
		el.Value.(*lruEntry).res.State = next
	}
	return true
}

func (b *sqliteLRUBackend) UpdateResourceStateAndSize(id int64, state ResourceState, size int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, err := b.db.Exec(`UPDATE resource SET state = ?, size = ? WHERE id = ?`, string(state), size, id); err != nil {
		return err
	}
	if el, ok := b.byID[id]; ok {
		r := el.Value.(*lruEntry).res
		r.State = state
		r.Size = size
		r.HasSize = true
	}
	return nil
}

func (b *sqliteLRUBackend) ReplaceDirectoryChildren(parentPath string, trashed bool, resources []*Resource) ([]*Resource, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	tx, err := b.db.Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	// Preserve in-flight uploads in (parentPath, trashed).
	preserved := make(map[string]*Resource)
	rows, err := tx.Query(
		`SELECT `+resourceSelectCols+` FROM resource WHERE parent_path = ? AND trashed = ? AND state IN (?, ?)`,
		parentPath, boolInt(trashed), string(StateToUpload), string(StateUploading),
	)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		r, err := scanResource(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		preserved[r.RemoteID] = r
	}
	rows.Close()

	if _, err := tx.Exec(
		`DELETE FROM resource WHERE parent_path = ? AND trashed = ? AND state NOT IN (?, ?)`,
		parentPath, boolInt(trashed), string(StateToUpload), string(StateUploading),
	); err != nil {
		return nil, err
	}

	stmt, err := tx.Prepare(resourceUpsertSQL)
	if err != nil {
		return nil, err
	}
	inserted := make([]*Resource, 0, len(resources))
	for _, r := range resources {
		if existing, ok := preserved[r.RemoteID]; ok && r.RemoteID != "" {
			inserted = append(inserted, existing.Clone())
			continue
		}
		cp := r.Clone()
		if cp.ID == 0 {
			b.nextID++
			cp.ID = b.nextID
		} else if cp.ID > b.nextID {
			b.nextID = cp.ID
		}
		if cp.RemoteID != "" && cp.State == StateToDownload && !cp.IsFolder() {
			if _, err := os.Stat(b.contentPath(cp.RemoteID)); err == nil && cp.MD5Checksum != "" {
				if verifyFileMD5(b.contentPath(cp.RemoteID), cp.MD5Checksum) {
					cp.State = StateSynchronized
				}
			}
		}
		if _, err := tx.Exec(`DELETE FROM resource WHERE path = ? AND trashed = ? AND id != ?`, cp.Path, boolInt(cp.Trashed), cp.ID); err != nil {
			stmt.Close()
			return nil, err
		}
		if err := execUpsertResource(stmt.Exec, cp); err != nil {
			stmt.Close()
			return nil, err
		}
		inserted = append(inserted, cp)
	}
	stmt.Close()

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	// Evict stale entries for this parent from bounded LRU, then cache newly inserted rows.
	var toEvict []*list.Element
	for el := b.lru.Front(); el != nil; el = el.Next() {
		r := el.Value.(*lruEntry).res
		if r.ParentPath == parentPath && r.Trashed == trashed && r.State != StateToUpload && r.State != StateUploading {
			toEvict = append(toEvict, el)
		}
	}
	for _, el := range toEvict {
		b.lruRemoveElementLocked(el)
	}
	out := make([]*Resource, 0, len(inserted))
	for _, r := range inserted {
		b.lruPutLocked(r)
		out = append(out, r.Clone())
	}
	return out, nil
}

func (b *sqliteLRUBackend) DeleteResource(id int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, err := b.db.Exec(`DELETE FROM resource WHERE id = ?`, id); err != nil {
		return err
	}
	b.lruRemoveIDLocked(id)
	return nil
}

func (b *sqliteLRUBackend) DeleteNotFound(path string, trashed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, _ = b.db.Exec(`DELETE FROM resource WHERE path = ? AND trashed = ? AND state = ?`, path, boolInt(trashed), string(StateNotFound))
	if el, ok := b.byPath[pathKey{path: path, trashed: trashed}]; ok && el.Value.(*lruEntry).res.State == StateNotFound {
		b.lruRemoveElementLocked(el)
	}
}

func (b *sqliteLRUBackend) DeleteDescendants(dirPath string, trashed bool) {
	prefix := dirPath
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	_, _ = b.db.Exec(
		`DELETE FROM resource WHERE trashed = ? AND (parent_path = ? OR substr(parent_path, 1, ?) = ?)`,
		boolInt(trashed), dirPath, len(prefix), prefix,
	)
	var toEvict []*list.Element
	for el := b.lru.Front(); el != nil; el = el.Next() {
		r := el.Value.(*lruEntry).res
		if r.Trashed == trashed && (r.ParentPath == dirPath || strings.HasPrefix(r.ParentPath, prefix)) {
			toEvict = append(toEvict, el)
		}
	}
	for _, el := range toEvict {
		b.lruRemoveElementLocked(el)
	}
}

func (b *sqliteLRUBackend) TouchAllResources(now float64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, _ = b.db.Exec(`UPDATE resource SET last_update = ?`, now)
	for el := b.lru.Front(); el != nil; el = el.Next() {
		el.Value.(*lruEntry).res.LastUpdate = now
	}
}

func (b *sqliteLRUBackend) InvalidateAllResources() {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, _ = b.db.Exec(`UPDATE resource SET state = ? WHERE state = ?`, string(StateToDownload), string(StateSynchronized))
	for el := b.lru.Front(); el != nil; el = el.Next() {
		r := el.Value.(*lruEntry).res
		if r.State == StateSynchronized {
			r.State = StateToDownload
		}
	}
}

func (b *sqliteLRUBackend) InvalidatePath(path string, trashed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, _ = b.db.Exec(`UPDATE resource SET state = ? WHERE path = ? AND trashed = ? AND state = ?`,
		string(StateToDownload), path, boolInt(trashed), string(StateSynchronized))
	if el, ok := b.byPath[pathKey{path: path, trashed: trashed}]; ok {
		r := el.Value.(*lruEntry).res
		if r.State == StateSynchronized {
			r.State = StateToDownload
		}
	}
}

func (b *sqliteLRUBackend) SelectNextFolderToFetch() *Resource {
	b.mu.Lock()
	defer b.mu.Unlock()
	row := b.db.QueryRow(
		`SELECT `+resourceSelectCols+` FROM resource WHERE mime_type = ? AND state = ? AND trashed = 0 ORDER BY last_update ASC LIMIT 1`,
		FolderMimeType, string(StateToDownload),
	)
	r, err := scanResource(row)
	if err != nil {
		return nil
	}
	return r
}

func (b *sqliteLRUBackend) EvictSynchronized(maxCacheBytes, deltaBytes int64, removeFile EvictFileFunc) (int, int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.metadata == nil {
		return 0, 0
	}
	target := b.metadata.CacheSize + deltaBytes - maxCacheBytes
	if target <= 0 {
		return 0, 0
	}

	type cand struct {
		id       int64
		remoteID string
		size     int64
	}
	rows, err := b.db.Query(
		`SELECT id, remote_id, size FROM resource WHERE state = ? AND mime_type != ? AND remote_id IS NOT NULL AND remote_id != '' AND size > 0 ORDER BY last_update ASC`,
		string(StateSynchronized), FolderMimeType,
	)
	if err != nil {
		return 0, 0
	}
	var cands []cand
	for rows.Next() {
		var c cand
		if err := rows.Scan(&c.id, &c.remoteID, &c.size); err == nil {
			cands = append(cands, c)
		}
	}
	rows.Close()

	var evictedIDs []int64
	var freed int64
	for _, c := range cands {
		if freed >= target {
			break
		}
		fsize, ok := removeFile(c.remoteID, c.size)
		if !ok {
			continue
		}
		evictedIDs = append(evictedIDs, c.id)
		freed += fsize
	}
	if len(evictedIDs) == 0 {
		return 0, 0
	}

	tx, err := b.db.Begin()
	if err == nil {
		stmt, prepErr := tx.Prepare(`UPDATE resource SET state = ? WHERE id = ?`)
		if prepErr == nil {
			for _, id := range evictedIDs {
				_, _ = stmt.Exec(string(StateToDownload), id)
				if el, ok := b.byID[id]; ok {
					el.Value.(*lruEntry).res.State = StateToDownload
				}
			}
			stmt.Close()
		}
		b.metadata.CacheSize -= freed
		if b.metadata.CacheSize < 0 {
			b.metadata.CacheSize = 0
		}
		_, _ = tx.Exec(`UPDATE metadata SET cache_size = ? WHERE id = 1`, b.metadata.CacheSize)
		_ = tx.Commit()
	}
	return len(evictedIDs), freed
}

func (b *sqliteLRUBackend) EnqueueUpload(resourceID int64, now float64) (*UploadEntry, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var existing UploadEntry
	var st string
	err := b.db.QueryRow(`SELECT id, resource_id, state, last_update FROM upload_queue WHERE resource_id = ? LIMIT 1`, resourceID).Scan(
		&existing.ID, &existing.ResourceID, &st, &existing.LastUpdate,
	)
	if err == nil {
		existing.State = UploadState(st)
		return &existing, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	b.nextUpID++
	e := &UploadEntry{
		ID:         b.nextUpID,
		ResourceID: resourceID,
		State:      UploadStateToUpload,
		LastUpdate: now,
	}
	if _, err := b.db.Exec(`INSERT INTO upload_queue (id, resource_id, state, last_update) VALUES (?, ?, ?, ?)`,
		e.ID, e.ResourceID, string(e.State), e.LastUpdate); err != nil {
		return nil, err
	}
	return e, nil
}

func (b *sqliteLRUBackend) ClaimNextUpload() *UploadEntry {
	b.mu.Lock()
	defer b.mu.Unlock()
	var e UploadEntry
	var st string
	err := b.db.QueryRow(`SELECT id, resource_id, state, last_update FROM upload_queue WHERE state = ? ORDER BY id ASC LIMIT 1`,
		string(UploadStateToUpload)).Scan(&e.ID, &e.ResourceID, &st, &e.LastUpdate)
	if err != nil {
		return nil
	}
	e.State = UploadStateUploading
	if _, err := b.db.Exec(`UPDATE upload_queue SET state = ? WHERE id = ?`, string(e.State), e.ID); err != nil {
		return nil
	}
	return &e
}

func (b *sqliteLRUBackend) ResetUploadEntry(id int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, _ = b.db.Exec(`UPDATE upload_queue SET state = ? WHERE id = ?`, string(UploadStateToUpload), id)
}

func (b *sqliteLRUBackend) DeleteUploadEntry(id int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, _ = b.db.Exec(`DELETE FROM upload_queue WHERE id = ?`, id)
}

func (b *sqliteLRUBackend) UploadQueueLength() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	var n int
	_ = b.db.QueryRow(`SELECT COUNT(*) FROM upload_queue`).Scan(&n)
	return n
}

func (b *sqliteLRUBackend) ResourceCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	var n int
	_ = b.db.QueryRow(`SELECT COUNT(*) FROM resource`).Scan(&n)
	return n
}
