// SPDX-License-Identifier: Apache-2.0

// Package cache implements gdrive-fuse's multi-tier caching subsystem:
// an in-memory indexed metadata cache backed by a google-drive-ocamlfuse
// compatible SQLite database, a bounded LRU disk content cache with MD5
// verification, and a concurrent memory block buffer pool with read-ahead.
package cache

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/filmil/infra-fuse/internal/gdrive/config"
)

// FolderMimeType is the Google Drive MIME type for folders.
const FolderMimeType = "application/vnd.google-apps.folder"

// ShortcutMimeType is the Google Drive MIME type for Drive shortcuts.
const ShortcutMimeType = "application/vnd.google-apps.shortcut"

// ResourceState tracks the synchronization lifecycle of a cached resource.
type ResourceState string

const (
	// StateSynchronized means metadata and (if downloaded) local content match Drive.
	StateSynchronized ResourceState = "Synchronized"
	// StateToDownload means content or directory listing must be fetched from Drive.
	StateToDownload ResourceState = "ToDownload"
	// StateDownloading means a goroutine is actively fetching content from Drive.
	StateDownloading ResourceState = "Downloading"
	// StateToUpload means local writes await upload to Drive.
	StateToUpload ResourceState = "ToUpload"
	// StateUploading means a goroutine is actively uploading content to Drive.
	StateUploading ResourceState = "Uploading"
	// StateNotFound is a negative-cache tombstone for a missing path.
	StateNotFound ResourceState = "NotFound"
)

// UploadState tracks entries in the persistent async upload queue.
type UploadState string

const (
	// UploadStateToUpload indicates a queued resource waiting for a worker.
	UploadStateToUpload UploadState = "ToUpload"
	// UploadStateUploading indicates a worker is actively uploading the resource.
	UploadStateUploading UploadState = "Uploading"
)

// Resource mirrors a row in the google-drive-ocamlfuse SQLite resource table.
type Resource struct {
	ID                int64
	RemoteID          string
	Name              string
	MimeType          string
	CreatedTime       float64
	ModifiedTime      float64
	ViewedByMeTime    float64
	FileExtension     string
	FullFileExtension string
	MD5Checksum       string
	Size              int64
	HasSize           bool
	CanEdit           bool
	HasCanEdit        bool
	Trashed           bool
	WebViewLink       string
	ExportLinks       string
	Version           int64
	ResourceKey       string
	TargetID          string
	TargetResourceKey string
	FileModeBits      int64
	HasFileModeBits   bool
	UID               int64
	HasUID            bool
	GID               int64
	HasGID            bool
	LinkTarget        string
	HasLinkTarget     bool
	Xattrs            string
	ParentPath        string
	Path              string
	State             ResourceState
	LastUpdate        float64
}

// Clone returns a shallow copy of r.
func (r *Resource) Clone() *Resource {
	if r == nil {
		return nil
	}
	cp := *r
	return &cp
}

// IsFolder reports whether r represents a Google Drive folder.
func (r *Resource) IsFolder() bool {
	return r.MimeType == FolderMimeType
}

// IsShortcut reports whether r represents a Google Drive shortcut.
func (r *Resource) IsShortcut() bool {
	return r.MimeType == ShortcutMimeType
}

// IsSymlink reports whether r represents a POSIX symlink stored as appProperty.
func (r *Resource) IsSymlink() bool {
	return r.MimeType == "text/plain" && r.HasLinkTarget
}

// IsDocumentMimeType reports whether mimeType is a Google Workspace native document.
func IsDocumentMimeType(mimeType string) bool {
	switch mimeType {
	case "application/vnd.google-apps.document",
		"application/vnd.google-apps.drawing",
		"application/vnd.google-apps.form",
		"application/vnd.google-apps.presentation",
		"application/vnd.google-apps.spreadsheet",
		"application/vnd.google-apps.map",
		"application/vnd.google-apps.fusiontable",
		"application/vnd.google-apps.script":
		return true
	default:
		return false
	}
}

// IsDocument reports whether r is a Google Workspace native document.
func (r *Resource) IsDocument() bool {
	return IsDocumentMimeType(r.MimeType)
}

// IsValid reports whether r is still fresh relative to metadataLastUpdate.
func (r *Resource) IsValid(metadataLastUpdate float64) bool {
	return r.State == StateToUpload || r.State == StateUploading || r.LastUpdate >= metadataLastUpdate
}

// IsLargeFile reports whether r qualifies for streaming under cfg.
func (r *Resource) IsLargeFile(cfg *config.Config) bool {
	if !cfg.StreamLargeFiles || !r.HasSize {
		return false
	}
	threshold := int64(cfg.LargeFileThresholdMB) * 1024 * 1024
	return r.Size > threshold
}

// ShouldStream reports whether reads of r should stream via Range requests and
// whether MemoryBuffers should be used.
func (r *Resource) ShouldStream(cfg *config.Config) (stream bool, useMemBuf bool) {
	stream = !r.IsDocument() && r.State == StateToDownload && r.IsLargeFile(cfg)
	useMemBuf = cfg.MemoryBufferSize > 0
	return stream, useMemBuf
}

// ExportFormat returns the configured export format string for r's MIME type.
func (r *Resource) ExportFormat(cfg *config.Config) string {
	return ExportFormatForMime(r.MimeType, cfg)
}

// ExportFormatForMime returns the configured export format for mimeType.
func ExportFormatForMime(mimeType string, cfg *config.Config) string {
	switch mimeType {
	case "application/vnd.google-apps.document":
		return cfg.DocumentFormat
	case "application/vnd.google-apps.drawing":
		return cfg.DrawingFormat
	case "application/vnd.google-apps.form":
		return cfg.FormFormat
	case "application/vnd.google-apps.presentation":
		return cfg.PresentationFormat
	case "application/vnd.google-apps.spreadsheet":
		return cfg.SpreadsheetFormat
	case "application/vnd.google-apps.script":
		return cfg.AppsScriptFormat
	case "application/vnd.google-apps.map":
		return cfg.MapFormat
	case "application/vnd.google-apps.fusiontable":
		return cfg.FusionTableFormat
	default:
		return "html"
	}
}

// ExportIcon returns the configured desktop entry icon for r's MIME type.
func (r *Resource) ExportIcon(cfg *config.Config) string {
	switch r.MimeType {
	case "application/vnd.google-apps.document":
		return cfg.DocumentIcon
	case "application/vnd.google-apps.drawing":
		return cfg.DrawingIcon
	case "application/vnd.google-apps.form":
		return cfg.FormIcon
	case "application/vnd.google-apps.presentation":
		return cfg.PresentationIcon
	case "application/vnd.google-apps.spreadsheet":
		return cfg.SpreadsheetIcon
	case "application/vnd.google-apps.script":
		return cfg.AppsScriptIcon
	case "application/vnd.google-apps.map":
		return cfg.MapIcon
	case "application/vnd.google-apps.fusiontable":
		return cfg.FusionTableIcon
	default:
		return ""
	}
}

// MimeTypeOfFormat maps a Google Docs export format extension to its MIME type.
func MimeTypeOfFormat(format string) (string, error) {
	switch format {
	case "csv":
		return "text/csv", nil
	case "doc", "docx":
		return "application/vnd.openxmlformats-officedocument.wordprocessingml.document", nil
	case "epub":
		return "application/epub+zip", nil
	case "htm", "html":
		return "text/html", nil
	case "jpg", "jpeg":
		return "image/jpeg", nil
	case "json":
		return "application/vnd.google-apps.script+json", nil
	case "md", "markdown":
		return "text/markdown", nil
	case "ods":
		return "application/x-vnd.oasis.opendocument.spreadsheet", nil
	case "odt":
		return "application/vnd.oasis.opendocument.text", nil
	case "odp":
		return "application/vnd.oasis.opendocument.presentation", nil
	case "pdf":
		return "application/pdf", nil
	case "png":
		return "image/png", nil
	case "ppt", "pptx":
		return "application/vnd.openxmlformats-officedocument.presentationml.presentation", nil
	case "rtf":
		return "application/rtf", nil
	case "svg":
		return "image/svg+xml", nil
	case "tsv":
		return "text/tab-separated-values", nil
	case "txt":
		return "text/plain", nil
	case "xls", "xlsx":
		return "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", nil
	case "zip":
		return "application/zip", nil
	default:
		return "", fmt.Errorf("unsupported export format %q", format)
	}
}

// SerializeExportLinks encodes mime->url pairs in google-drive-ocamlfuse's
// "mime|url;" wire format.
func SerializeExportLinks(links map[string]string) string {
	if len(links) == 0 {
		return ""
	}
	var b strings.Builder
	for k, v := range links {
		b.WriteString(k)
		b.WriteByte('|')
		b.WriteString(v)
		b.WriteByte(';')
	}
	return b.String()
}

// ParseExportLinks decodes a serialized export_links column into a map.
func ParseExportLinks(s string) map[string]string {
	out := make(map[string]string)
	for _, entry := range strings.Split(s, ";") {
		if entry == "" {
			continue
		}
		k, v, ok := strings.Cut(entry, "|")
		if ok {
			out[k] = v
		}
	}
	return out
}

// RenderXattrs encodes extended attribute pairs in google-drive-ocamlfuse's
// quoted `"name":"value";` format.
func RenderXattrs(attrs map[string]string) string {
	if len(attrs) == 0 {
		return ""
	}
	var b strings.Builder
	for k, v := range attrs {
		fmt.Fprintf(&b, "%s:%s;", strconv.Quote(k), strconv.Quote(v))
	}
	return b.String()
}

// ParseXattrs decodes a serialized xattrs column into a name->value map.
func ParseXattrs(s string) map[string]string {
	out := make(map[string]string)
	rest := s
	for len(rest) > 0 {
		k, rem, ok := scanQuoted(rest)
		if !ok || !strings.HasPrefix(rem, ":") {
			break
		}
		v, rem2, ok := scanQuoted(rem[1:])
		if !ok || !strings.HasPrefix(rem2, ";") {
			break
		}
		out[k] = v
		rest = rem2[1:]
	}
	return out
}

func scanQuoted(s string) (val string, rest string, ok bool) {
	if len(s) < 2 || s[0] != '"' {
		return "", "", false
	}
	escaped := false
	for i := 1; i < len(s); i++ {
		if escaped {
			escaped = false
			continue
		}
		if s[i] == '\\' {
			escaped = true
			continue
		}
		if s[i] == '"' {
			unq, err := strconv.Unquote(s[:i+1])
			if err != nil {
				return "", "", false
			}
			return unq, s[i+1:], true
		}
	}
	return "", "", false
}

// Metadata mirrors the singleton row in the SQLite metadata table.
type Metadata struct {
	DisplayName       string
	StorageQuotaLimit int64
	StorageQuotaUsage int64
	StartPageToken    string
	CacheSize         int64
	LastUpdate        float64
	CleanShutdown     bool
}

// IsValid reports whether m is still within cacheTimeSec of now (Unix seconds).
func (m *Metadata) IsValid(cacheTimeSec int, now float64) bool {
	if m == nil {
		return false
	}
	return now-m.LastUpdate <= float64(cacheTimeSec)
}

// UploadEntry mirrors a row in the SQLite upload_queue table.
type UploadEntry struct {
	ID         int64
	ResourceID int64
	State      UploadState
	LastUpdate float64
}
