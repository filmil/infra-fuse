// SPDX-License-Identifier: Apache-2.0

package cache

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync"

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

const resourceSelectCols = `id, remote_id, name, mime_type, created_time, modified_time,
	viewed_by_me_time, file_extension, full_file_extension, md5_checksum, size, can_edit,
	trashed, web_view_link, export_links, version, resource_key, target_id, target_resource_key,
	file_mode_bits, uid, gid, link_target, xattrs, parent_path, path, state, last_update`

const resourceUpsertSQL = `INSERT OR REPLACE INTO resource (
	id, remote_id, name, mime_type, created_time, modified_time, viewed_by_me_time,
	file_extension, full_file_extension, md5_checksum, size, can_edit, trashed,
	web_view_link, export_links, version, resource_key, target_id, target_resource_key,
	file_mode_bits, uid, gid, link_target, xattrs, parent_path, path, state, last_update
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

func init() {
	RegisterBackend(BackendSQLite, newSQLiteBackend)
}

func openSQLiteDB(cacheDir string, busyTimeoutMS int) (*sql.DB, error) {
	if busyTimeoutMS <= 0 {
		busyTimeoutMS = 5000
	}
	dbPath := filepath.Join(cacheDir, "cache.db")
	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(%d)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)", dbPath, busyTimeoutMS)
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
	return db, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanResource(sc rowScanner) (*Resource, error) {
	var (
		r                                                           Resource
		remoteID, name, mimeType, fileExt, fullExt, md5Sum          sql.NullString
		webView, exportLinks, resKey, targetID, targetResKey, linkT sql.NullString
		xattrs, parentPath, resPath, stateStr                       sql.NullString
		created, modified, viewed, lastUpd                          sql.NullFloat64
		size, canEdit, trashed, version, modeBits, uid, gid         sql.NullInt64
	)
	if err := sc.Scan(
		&r.ID, &remoteID, &name, &mimeType, &created, &modified,
		&viewed, &fileExt, &fullExt, &md5Sum, &size, &canEdit,
		&trashed, &webView, &exportLinks, &version, &resKey, &targetID, &targetResKey,
		&modeBits, &uid, &gid, &linkT, &xattrs, &parentPath, &resPath, &stateStr, &lastUpd,
	); err != nil {
		return nil, err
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
	return &r, nil
}

func execUpsertResource(execFn func(args ...any) (sql.Result, error), r *Resource) error {
	_, err := execFn(
		r.ID, nullStr(r.RemoteID), nullStr(r.Name), nullStr(r.MimeType),
		r.CreatedTime, r.ModifiedTime, r.ViewedByMeTime,
		nullStr(r.FileExtension), nullStr(r.FullFileExtension), nullStr(r.MD5Checksum),
		nullInt(r.Size, r.HasSize), nullBool(r.CanEdit, r.HasCanEdit), boolInt(r.Trashed),
		nullStr(r.WebViewLink), nullStr(r.ExportLinks), r.Version,
		nullStr(r.ResourceKey), nullStr(r.TargetID), nullStr(r.TargetResourceKey),
		nullInt(r.FileModeBits, r.HasFileModeBits), nullInt(r.UID, r.HasUID), nullInt(r.GID, r.HasGID),
		nullStrCond(r.LinkTarget, r.HasLinkTarget), r.Xattrs, r.ParentPath, r.Path,
		string(r.State), r.LastUpdate,
	)
	return err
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

	var m Metadata
	var clean sql.NullInt64
	err = b.db.QueryRow(`SELECT display_name, storage_quota_limit, storage_quota_usage,
		start_page_token, cache_size, last_update, clean_shutdown FROM metadata WHERE id = 1`).Scan(
		&m.DisplayName, &m.StorageQuotaLimit, &m.StorageQuotaUsage,
		&m.StartPageToken, &m.CacheSize, &m.LastUpdate, &clean,
	)
	if err == nil {
		m.CleanShutdown = !clean.Valid || clean.Int64 != 0
		b.idx.metadata = &m
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}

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
		if delta.Meta == nil {
			if !delta.Cleared {
				if _, err := tx.Exec(`DELETE FROM metadata WHERE id = 1`); err != nil {
					b.idx.requeueDelta(delta)
					return err
				}
			}
		} else {
			if _, err := tx.Exec(`INSERT OR REPLACE INTO metadata (
				id, display_name, storage_quota_limit, storage_quota_usage,
				start_page_token, cache_size, last_update, clean_shutdown
			) VALUES (1, ?, ?, ?, ?, ?, ?, ?)`,
				delta.Meta.DisplayName, delta.Meta.StorageQuotaLimit, delta.Meta.StorageQuotaUsage,
				delta.Meta.StartPageToken, delta.Meta.CacheSize, delta.Meta.LastUpdate, boolInt(delta.Meta.CleanShutdown),
			); err != nil {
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
