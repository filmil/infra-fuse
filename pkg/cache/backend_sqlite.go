// SPDX-License-Identifier: Apache-2.0

package cache

import (
	"database/sql"
	"fmt"
	"sync"
)

func init() {
	RegisterBackend(BackendSQLite, newSQLiteBackend)
}

// sqliteBackend implements BackendSQLite (Option A): hot in-memory Go maps
// with incremental SQLite WAL flushes.
type sqliteBackend struct {
	idx      *memIndex
	inMemory bool
	db       *sql.DB

	flushMu   sync.Mutex
	lastFlush flushStats
}

func newSQLiteBackend(opts Options) (MetadataBackend, error) {
	db, err := openSQLiteDB(opts.CacheDir, opts.BusyTimeoutMS)
	if err != nil {
		return nil, err
	}
	b := &sqliteBackend{
		idx:      newMemIndex(opts.CacheDir),
		inMemory: opts.InMemory,
		db:       db,
	}
	if err := b.loadAllFromDB(); err != nil {
		db.Close()
		return nil, fmt.Errorf("cache: loading metadata from sqlite: %w", err)
	}
	return b, nil
}

func (b *sqliteBackend) Name() string { return BackendSQLite }

func (b *sqliteBackend) loadAllFromDB() error {
	rows, err := b.db.Query(`SELECT ` + resourceSelectCols + ` FROM resource`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		r, err := scanResource(rows)
		if err != nil {
			return err
		}
		if r.ID > b.idx.nextID {
			b.idx.nextID = r.ID
		}
		b.idx.indexLocked(r)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	m, err := loadMetadataRow(b.db)
	if err != nil {
		return err
	}
	b.idx.metadata = m

	urows, err := b.db.Query(`SELECT id, resource_id, state, last_update FROM upload_queue`)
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
		if u.ID > b.idx.nextUpID {
			b.idx.nextUpID = u.ID
		}
		b.idx.uploads[u.ID] = &u
	}
	return urows.Err()
}

func (b *sqliteBackend) Flush() error {
	b.flushMu.Lock()
	defer b.flushMu.Unlock()

	delta, ok := b.idx.takeDelta()
	if !ok {
		return nil
	}

	tx, err := b.db.Begin()
	if err != nil {
		b.idx.requeueDelta(delta)
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if delta.Cleared {
		if _, err := tx.Exec(`DELETE FROM resource; DELETE FROM metadata; DELETE FROM upload_queue;`); err != nil {
			b.idx.requeueDelta(delta)
			return err
		}
	}

	if len(delta.DeletedResourceIDs) > 0 {
		delStmt, err := tx.Prepare(`DELETE FROM resource WHERE id = ?`)
		if err != nil {
			b.idx.requeueDelta(delta)
			return err
		}
		for _, id := range delta.DeletedResourceIDs {
			if _, err := delStmt.Exec(id); err != nil {
				delStmt.Close()
				b.idx.requeueDelta(delta)
				return err
			}
		}
		delStmt.Close()
	}

	if len(delta.UpsertedResources) > 0 {
		stmt, err := tx.Prepare(resourceUpsertSQL)
		if err != nil {
			b.idx.requeueDelta(delta)
			return err
		}
		for _, r := range delta.UpsertedResources {
			if err := execUpsertResource(stmt.Exec, r); err != nil {
				stmt.Close()
				b.idx.requeueDelta(delta)
				return err
			}
		}
		stmt.Close()
	}

	if delta.FlushMeta {
		if delta.Meta != nil || !delta.Cleared {
			if err := upsertMetadataRow(tx, delta.Meta); err != nil {
				b.idx.requeueDelta(delta)
				return err
			}
		}
	}

	if len(delta.DeletedUploadIDs) > 0 {
		delUStmt, err := tx.Prepare(`DELETE FROM upload_queue WHERE id = ?`)
		if err != nil {
			b.idx.requeueDelta(delta)
			return err
		}
		for _, id := range delta.DeletedUploadIDs {
			if _, err := delUStmt.Exec(id); err != nil {
				delUStmt.Close()
				b.idx.requeueDelta(delta)
				return err
			}
		}
		delUStmt.Close()
	}

	if len(delta.UpsertedUploads) > 0 {
		ustmt, err := tx.Prepare(`INSERT OR REPLACE INTO upload_queue (id, resource_id, state, last_update) VALUES (?, ?, ?, ?)`)
		if err != nil {
			b.idx.requeueDelta(delta)
			return err
		}
		for _, u := range delta.UpsertedUploads {
			if _, err := ustmt.Exec(u.ID, u.ResourceID, string(u.State), u.LastUpdate); err != nil {
				ustmt.Close()
				b.idx.requeueDelta(delta)
				return err
			}
		}
		ustmt.Close()
	}

	if err := tx.Commit(); err != nil {
		b.idx.requeueDelta(delta)
		return err
	}

	b.lastFlush = flushStats{
		txCount:           b.lastFlush.txCount + 1,
		cleared:           delta.Cleared,
		upsertedResources: len(delta.UpsertedResources),
		deletedResources:  len(delta.DeletedResourceIDs),
		flushedMetadata:   delta.FlushMeta,
		upsertedUploads:   len(delta.UpsertedUploads),
		deletedUploads:    len(delta.DeletedUploadIDs),
	}
	return nil
}

func (b *sqliteBackend) flushSnapshotStats() flushStats {
	b.flushMu.Lock()
	defer b.flushMu.Unlock()
	return b.lastFlush
}

func (b *sqliteBackend) Close() error {
	b.idx.setCleanShutdown(true)
	flushErr := b.Flush()
	closeErr := b.db.Close()
	if flushErr != nil {
		return flushErr
	}
	return closeErr
}

func (b *sqliteBackend) ClearMetadata() error {
	b.idx.clearAll()
	return b.Flush()
}

func (b *sqliteBackend) CheckCleanShutdown() bool {
	return b.idx.checkCleanShutdown()
}

func (b *sqliteBackend) SetCleanShutdown(clean bool) error {
	b.idx.setCleanShutdown(clean)
	return b.Flush()
}

func (b *sqliteBackend) SelectMetadata() *Metadata { return b.idx.selectMetadata() }

func (b *sqliteBackend) InsertMetadata(m Metadata) error {
	b.idx.insertMetadata(m)
	if !b.inMemory {
		return b.Flush()
	}
	return nil
}

func (b *sqliteBackend) UpdateCacheSize(deltaBytes int64) int64 {
	return b.idx.updateCacheSize(deltaBytes)
}

func (b *sqliteBackend) SetCacheSize(total int64) { b.idx.setCacheSize(total) }

func (b *sqliteBackend) SelectByPath(path string, trashed bool) *Resource {
	return b.idx.selectByPath(path, trashed)
}

func (b *sqliteBackend) SelectByID(id int64) *Resource { return b.idx.selectByID(id) }

func (b *sqliteBackend) SelectByRemoteID(remoteID string) []*Resource {
	return b.idx.selectByRemoteID(remoteID)
}

func (b *sqliteBackend) SelectFirstByRemoteID(remoteID string) *Resource {
	return b.idx.selectFirstByRemoteID(remoteID)
}

func (b *sqliteBackend) SelectByParent(parentPath string, trashed bool) []*Resource {
	return b.idx.selectByParent(parentPath, trashed)
}

func (b *sqliteBackend) InsertResource(r *Resource) (*Resource, error) {
	out := b.idx.insertResource(r)
	if !b.inMemory {
		if err := b.Flush(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (b *sqliteBackend) UpdateResource(r *Resource) error {
	b.idx.updateResource(r)
	if !b.inMemory {
		return b.Flush()
	}
	return nil
}

func (b *sqliteBackend) UpdateResourceState(id int64, state ResourceState) error {
	b.idx.updateResourceState(id, state)
	if !b.inMemory {
		return b.Flush()
	}
	return nil
}

func (b *sqliteBackend) CompareAndSwapState(id int64, expected, next ResourceState) bool {
	return b.idx.compareAndSwapState(id, expected, next)
}

func (b *sqliteBackend) UpdateResourceStateAndSize(id int64, state ResourceState, size int64) error {
	b.idx.updateResourceStateAndSize(id, state, size)
	if !b.inMemory {
		return b.Flush()
	}
	return nil
}

func (b *sqliteBackend) ReplaceDirectoryChildren(parentPath string, trashed bool, resources []*Resource) ([]*Resource, error) {
	inserted := b.idx.replaceDirectoryChildren(parentPath, trashed, resources)
	if !b.inMemory {
		if err := b.Flush(); err != nil {
			return nil, err
		}
	}
	return inserted, nil
}

func (b *sqliteBackend) DeleteResource(id int64) error {
	b.idx.deleteResource(id)
	if !b.inMemory {
		return b.Flush()
	}
	return nil
}

func (b *sqliteBackend) DeleteNotFound(path string, trashed bool) {
	b.idx.deleteNotFound(path, trashed)
}

func (b *sqliteBackend) DeleteDescendants(dirPath string, trashed bool) {
	b.idx.deleteDescendants(dirPath, trashed)
}

func (b *sqliteBackend) TouchAllResources(now float64) { b.idx.touchAllResources(now) }
func (b *sqliteBackend) InvalidateAllResources()       { b.idx.invalidateAllResources() }
func (b *sqliteBackend) InvalidatePath(path string, trashed bool) {
	b.idx.invalidatePath(path, trashed)
}
func (b *sqliteBackend) SelectNextFolderToFetch() *Resource { return b.idx.selectNextFolderToFetch() }

func (b *sqliteBackend) EvictSynchronized(maxCacheBytes, deltaBytes int64, removeFile EvictFileFunc) (int, int64) {
	return b.idx.evictSynchronized(maxCacheBytes, deltaBytes, removeFile)
}

func (b *sqliteBackend) EnqueueUpload(resourceID int64, now float64) (*UploadEntry, error) {
	e, created := b.idx.enqueueUpload(resourceID, now)
	if created && !b.inMemory {
		if err := b.Flush(); err != nil {
			return nil, err
		}
	}
	return e, nil
}

func (b *sqliteBackend) ClaimNextUpload() *UploadEntry { return b.idx.claimNextUpload() }
func (b *sqliteBackend) ResetUploadEntry(id int64)     { b.idx.resetUploadEntry(id) }
func (b *sqliteBackend) DeleteUploadEntry(id int64)    { b.idx.deleteUploadEntry(id) }
func (b *sqliteBackend) UploadQueueLength() int        { return b.idx.uploadQueueLength() }
func (b *sqliteBackend) ResourceCount() int            { return b.idx.resourceCount() }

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

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
