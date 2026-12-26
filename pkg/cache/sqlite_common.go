// SPDX-License-Identifier: Apache-2.0

package cache

import (
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"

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

const metadataSelectSQL = `SELECT display_name, storage_quota_limit, storage_quota_usage,
	start_page_token, cache_size, last_update, clean_shutdown FROM metadata WHERE id = 1`

const metadataUpsertSQL = `INSERT OR REPLACE INTO metadata (
	id, display_name, storage_quota_limit, storage_quota_usage,
	start_page_token, cache_size, last_update, clean_shutdown
) VALUES (1, ?, ?, ?, ?, ?, ?, ?)`

const clearAllTablesSQL = `DELETE FROM resource; DELETE FROM metadata; DELETE FROM upload_queue;`

type sqlExecer interface {
	Exec(query string, args ...any) (sql.Result, error)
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

func loadMetadataRow(db *sql.DB) (*Metadata, error) {
	var m Metadata
	var clean sql.NullInt64
	err := db.QueryRow(metadataSelectSQL).Scan(
		&m.DisplayName, &m.StorageQuotaLimit, &m.StorageQuotaUsage,
		&m.StartPageToken, &m.CacheSize, &m.LastUpdate, &clean,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	m.CleanShutdown = !clean.Valid || clean.Int64 != 0
	return &m, nil
}

func upsertMetadataRow(ex sqlExecer, m *Metadata) error {
	if m == nil {
		_, err := ex.Exec(`DELETE FROM metadata WHERE id = 1`)
		return err
	}
	_, err := ex.Exec(metadataUpsertSQL,
		m.DisplayName, m.StorageQuotaLimit, m.StorageQuotaUsage,
		m.StartPageToken, m.CacheSize, m.LastUpdate, boolInt(m.CleanShutdown),
	)
	return err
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
