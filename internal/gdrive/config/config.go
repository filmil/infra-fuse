// SPDX-License-Identifier: Apache-2.0

// Package config loads, validates, and persists gdrive-fuse configuration,
// persistent OAuth state, and application directories using the exact file
// formats of google-drive-ocamlfuse (TOML v1 grouped tables and legacy
// key=value configs).
package config

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"syscall"
)

// ApplicationVersion matches the compatible google-drive-ocamlfuse state
// schema version.
const ApplicationVersion = "0.9.2"

// ConfigVersion is the TOML configuration format version.
const ConfigVersion = 1

// Config holds every runtime setting supported by gdrive-fuse, matching
// google-drive-ocamlfuse 0.9.x configuration keys and defaults.
type Config struct {
	// MetadataCacheTime is the lifetime in seconds of cached metadata before
	// polling Google Drive changes. Default 60.
	MetadataCacheTime int
	// ReadOnly mounts the filesystem read-only. Default false.
	ReadOnly bool
	// Umask masks default permission bits for files and directories.
	Umask int
	// SQLite3BusyTimeout is the SQLite busy handler timeout in milliseconds.
	// Default 5000.
	SQLite3BusyTimeout int
	// DownloadDocs enables exporting Google Docs/Sheets/Slides. Default true.
	DownloadDocs bool
	// DocumentFormat is the export format for Google Docs ("desktop", "docx",
	// "odt", "pdf", "html", "md", "txt", "rtf", "epub"). Default "desktop".
	DocumentFormat string
	// DocumentIcon is the icon path or name for desktop entries of Docs.
	DocumentIcon string
	// DrawingFormat is the export format for Google Drawings. Default "desktop".
	DrawingFormat string
	// DrawingIcon is the icon path or name for desktop entries of Drawings.
	DrawingIcon string
	// FormFormat is the export format for Google Forms. Default "desktop".
	FormFormat string
	// FormIcon is the icon path or name for desktop entries of Forms.
	FormIcon string
	// PresentationFormat is the export format for Google Slides. Default "desktop".
	PresentationFormat string
	// PresentationIcon is the icon path or name for desktop entries of Slides.
	PresentationIcon string
	// SpreadsheetFormat is the export format for Google Sheets. Default "desktop".
	SpreadsheetFormat string
	// SpreadsheetIcon is the icon path or name for desktop entries of Sheets.
	SpreadsheetIcon string
	// MapFormat is the export format for Google My Maps. Default "desktop".
	MapFormat string
	// MapIcon is the icon path or name for desktop entries of Maps.
	MapIcon string
	// FusionTableFormat is the export format for Fusion Tables. Default "desktop".
	FusionTableFormat string
	// FusionTableIcon is the icon path or name for desktop entries of Fusion Tables.
	FusionTableIcon string
	// AppsScriptFormat is the export format for Apps Script. Default "desktop".
	AppsScriptFormat string
	// AppsScriptIcon is the icon path or name for desktop entries of Apps Script.
	AppsScriptIcon string
	// ClientID is the Google OAuth2 client ID.
	ClientID string
	// ClientSecret is the Google OAuth2 client secret.
	ClientSecret string
	// VerificationCode is an optional pre-supplied OAuth2 authorization code.
	VerificationCode string
	// KeepDuplicates disables trashing existing destination files on rename.
	KeepDuplicates bool
	// DocsFileExtension appends export format extensions to Google Docs names.
	// Default true.
	DocsFileExtension bool
	// MaxCacheSizeMB caps the local disk content cache size in MiB. Default 512.
	MaxCacheSizeMB int
	// CurlDebugOff suppresses verbose HTTP trace logging in debug mode.
	CurlDebugOff bool
	// DeleteForeverInTrashFolder permanently deletes items unlinked from /.Trash.
	DeleteForeverInTrashFolder bool
	// StreamLargeFiles streams files larger than LargeFileThresholdMB via Range
	// requests instead of downloading them into the disk cache.
	StreamLargeFiles bool
	// LargeFileThresholdMB sets the size threshold in MiB for streaming. Default 16.
	LargeFileThresholdMB int
	// LargeFileReadOnly marks streamed large files read-only when true.
	LargeFileReadOnly bool
	// ConnectTimeoutMS sets HTTP dial/connect timeout in milliseconds. Default 5000.
	ConnectTimeoutMS int
	// MaxDownloadSpeed limits per-transfer download throughput in bytes/second (0 = unlimited).
	MaxDownloadSpeed int64
	// MaxUploadSpeed limits per-transfer upload throughput in bytes/second (0 = unlimited).
	MaxUploadSpeed int64
	// LowSpeedLimit sets the minimum acceptable transfer speed in bytes/second.
	LowSpeedLimit int
	// LowSpeedTime sets how many seconds a transfer may stay below LowSpeedLimit.
	LowSpeedTime int
	// MaxRetries caps retry attempts on transient API or network errors. Default 8.
	MaxRetries int
	// MaxUploadChunkSize sets the maximum resumable upload chunk size in bytes.
	MaxUploadChunkSize int64
	// MemoryBufferSize sets the block size in bytes for streaming/write memory buffers.
	// Must be at least 131072 (128 KiB). Default 1048576 (1 MiB).
	MemoryBufferSize int
	// MaxMemoryCacheSize sets total memory buffer pool capacity in bytes.
	// Must be >= MemoryBufferSize. Default 10485760 (10 MiB).
	MaxMemoryCacheSize int
	// ReadAheadBuffers sets how many blocks to prefetch sequentially during streaming. Default 3.
	ReadAheadBuffers int
	// LostAndFound exposes orphaned Drive files under /lost+found.
	LostAndFound bool
	// DataDirectory overrides the directory storing state and default cache.
	DataDirectory string
	// CacheDirectory overrides the directory storing cache.db and cached content files.
	CacheDirectory string
	// LogDirectory overrides the directory storing log files.
	LogDirectory string
	// LogTo sets the log destination ("stdout", "-", "stderr", or absolute path).
	LogTo string
	// RootFolder sets a Drive folder ID or remote path ("/sub/dir") as mount root.
	RootFolder string
	// MountSubdir overrides the subdirectory name exposed under the mount root
	// for this account (defaults to the account label).
	MountSubdir string
	// TeamDriveID mounts a specific Google Shared Drive by ID.
	TeamDriveID string
	// MetadataMemoryCache keeps metadata in memory and flushes periodically to SQLite. Default true.
	MetadataMemoryCache bool
	// MetadataMemoryCacheSavingInterval sets periodic flush interval in seconds. Default 30.
	MetadataMemoryCacheSavingInterval int
	// MetadataCacheBackend selects the metadata cache backend ("sqlite", "snapshot", or "sqlite-lru").
	// Default "sqlite".
	MetadataCacheBackend string
	// MetadataCacheLRUEntries sets the maximum in-memory entry count for the
	// sqlite-lru metadata cache backend. Default 10000.
	MetadataCacheLRUEntries int
	// AcknowledgeAbuse allows downloading files flagged by Drive as abusive.
	AcknowledgeAbuse bool
	// DesktopEntryExec sets an executable command for generated .desktop files.
	DesktopEntryExec string
	// WriteBuffers buffers file writes in memory before flushing to disk cache.
	WriteBuffers bool
	// DisableTrash hides the /.Trash virtual directory.
	DisableTrash bool
	// AutodetectMime lets Google Drive infer MIME types on upload. Default true.
	AutodetectMime bool
	// MvKeepTarget preserves Drive file version history when renaming over an existing file.
	MvKeepTarget bool
	// AsyncUploadQueue uploads dirty files asynchronously via a worker pool.
	AsyncUploadQueue bool
	// AsyncUploadThreads sets the number of concurrent async upload workers. Default 10.
	AsyncUploadThreads int
	// DebugBuffers enables verbose memory buffer pool diagnostics.
	DebugBuffers bool
	// ServiceAccountCredentialsPath points to a Google service account JSON key file.
	ServiceAccountCredentialsPath string
	// ServiceAccountUserToImpersonate names a Google Workspace user to impersonate.
	ServiceAccountUserToImpersonate string
	// TokenHelper is an external command that prints a bearer access token or
	// JSON token object to stdout (for example "gcloud auth print-access-token").
	TokenHelper string
	// TokenHelperTimeoutSec bounds execution time in seconds for TokenHelper. Default 30.
	TokenHelperTimeoutSec int
	// TokenHelperTTLSec sets the cache lifetime in seconds for plain-text tokens
	// returned by TokenHelper. Default 3000 (50 minutes).
	TokenHelperTTLSec int
	// Scope overrides the OAuth2 scope requested from Google Drive.
	Scope string
	// RedirectURI overrides the OAuth2 redirect URI.
	RedirectURI string
	// DesktopEntryAsHTML emits HTML redirect stubs instead of .desktop files.
	DesktopEntryAsHTML bool
	// EditableDocs permits writing back exported Google Docs in convertible formats.
	EditableDocs bool
	// AsyncUploadQueueMaxLength bounds queued async uploads before blocking (0 = unlimited).
	AsyncUploadQueueMaxLength int
	// BackgroundFolderFetching prefetches uncached directories in the background.
	BackgroundFolderFetching bool
	// OAuth2Loopback enables the local loopback HTTP server for OAuth2 authorization. Default true.
	OAuth2Loopback bool
	// OAuth2LoopbackPort sets the local loopback HTTP server port. Default 8080.
	OAuth2LoopbackPort int
}

const defaultMaxUploadChunkSize64 = int64(1024) * 1024 * 1024 * 1024 // 1 TiB

// ProcessUmask returns the current process umask without modifying it.
func ProcessUmask() int {
	prev := syscall.Umask(0)
	syscall.Umask(prev)
	return prev
}

// Default returns a Config initialized with google-drive-ocamlfuse defaults.
// When debug is true, LargeFileThresholdMB defaults to 1 instead of 16.
func Default(debug bool) *Config {
	threshold := 16
	if debug {
		threshold = 1
	}
	return &Config{
		MetadataCacheTime:                 60,
		ReadOnly:                          false,
		Umask:                             ProcessUmask(),
		SQLite3BusyTimeout:                5000,
		DownloadDocs:                      true,
		DocumentFormat:                    "desktop",
		DrawingFormat:                     "desktop",
		FormFormat:                        "desktop",
		PresentationFormat:                "desktop",
		SpreadsheetFormat:                 "desktop",
		MapFormat:                         "desktop",
		FusionTableFormat:                 "desktop",
		AppsScriptFormat:                  "desktop",
		KeepDuplicates:                    false,
		DocsFileExtension:                 true,
		MaxCacheSizeMB:                    512,
		LargeFileThresholdMB:              threshold,
		ConnectTimeoutMS:                  5000,
		MaxRetries:                        8,
		MaxUploadChunkSize:                defaultMaxUploadChunkSize64,
		MemoryBufferSize:                  1048576,
		MaxMemoryCacheSize:                10485760,
		ReadAheadBuffers:                  3,
		MetadataMemoryCache:               true,
		MetadataMemoryCacheSavingInterval: 30,
		MetadataCacheBackend:              "sqlite",
		MetadataCacheLRUEntries:           10000,
		AutodetectMime:                    true,
		AsyncUploadThreads:                10,
		OAuth2Loopback:                    true,
		OAuth2LoopbackPort:                8080,
		TokenHelperTimeoutSec:             30,
		TokenHelperTTLSec:                 3000,
	}
}

// Clone returns a shallow copy of c.
func (c *Config) Clone() *Config {
	cp := *c
	return &cp
}

// Validate checks numeric invariants matching google-drive-ocamlfuse.
func (c *Config) Validate() error {
	if c.MaxUploadChunkSize <= 0 {
		return errors.New("max_upload_chunk_size should be > 0")
	}
	if c.MemoryBufferSize < 128*1024 {
		return errors.New("memory_buffer_size should be >= 131072 (128k)")
	}
	if c.MaxMemoryCacheSize < c.MemoryBufferSize {
		return errors.New("max_memory_cache_size should be >= memory_buffer_size")
	}
	if c.AsyncUploadThreads < 0 {
		return errors.New("async_upload_threads should be >= 0")
	}
	switch c.MetadataCacheBackend {
	case "", "sqlite", "snapshot", "sqlite-lru":
	default:
		return fmt.Errorf("metadata_cache_backend must be one of sqlite, snapshot, or sqlite-lru (got %q)", c.MetadataCacheBackend)
	}
	if c.MetadataCacheLRUEntries < 0 {
		return errors.New("metadata_cache_lru_entries should be >= 0")
	}
	if c.TokenHelperTimeoutSec < 0 {
		return errors.New("token_helper_timeout_sec should be >= 0")
	}
	if c.TokenHelperTTLSec < 0 {
		return errors.New("token_helper_ttl_sec should be >= 0")
	}
	if c.MountSubdir != "" {
		if err := ValidateMountSubdir(c.MountSubdir); err != nil {
			return err
		}
	}
	return nil
}

// ValidateMountSubdir checks that name is a safe single directory component
// that does not collide with reserved mount root entries.
func ValidateMountSubdir(name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return errors.New("mount_subdir cannot be empty")
	}
	if strings.Contains(name, "/") || name == "." || name == ".." {
		return fmt.Errorf("invalid mount_subdir %q", name)
	}
	switch name {
	case ".status", "README.md", "AGENTS.md":
		return fmt.Errorf("mount_subdir %q conflicts with reserved mount root entry", name)
	}
	return nil
}

// EffectiveMountSubdir returns MountSubdir when configured, or label otherwise.
func (c *Config) EffectiveMountSubdir(label string) string {
	if s := strings.TrimSpace(c.MountSubdir); s != "" {
		return s
	}
	return label
}

// ApplyDocsMode applies a preset from -docsmode ("libreoffice", "msoffice",
// "desktop", or "off") and returns whether c was modified.
func ApplyDocsMode(c *Config, mode string) (bool, error) {
	if mode == "" {
		return false, nil
	}
	before := *c
	switch mode {
	case "libreoffice":
		c.DownloadDocs = true
		c.DocumentFormat = "odt"
		c.DrawingFormat = "png"
		c.FormFormat = "zip"
		c.PresentationFormat = "odp"
		c.SpreadsheetFormat = "ods"
		c.AppsScriptFormat = "json"
	case "msoffice":
		c.DownloadDocs = true
		c.DocumentFormat = "docx"
		c.DrawingFormat = "png"
		c.FormFormat = "zip"
		c.PresentationFormat = "pptx"
		c.SpreadsheetFormat = "xlsx"
		c.AppsScriptFormat = "json"
	case "desktop":
		c.DownloadDocs = true
		c.DocumentFormat = "desktop"
		c.DrawingFormat = "desktop"
		c.FormFormat = "desktop"
		c.PresentationFormat = "desktop"
		c.SpreadsheetFormat = "desktop"
		c.AppsScriptFormat = "desktop"
	case "off":
		c.DownloadDocs = false
	default:
		return false, fmt.Errorf("unsupported docs mode %q (expected libreoffice, msoffice, desktop, or off)", mode)
	}
	return *c != before, nil
}

// ParseUmask parses a umask string in OCaml octal ("0o022"), C octal ("022"),
// or decimal format.
func ParseUmask(s string) (int, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("empty umask")
	}
	v, err := strconv.ParseInt(s, 0, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid umask %q: %w", s, err)
	}
	if v < 0 || v > math.MaxInt32 {
		return 0, fmt.Errorf("umask out of range: %d", v)
	}
	return int(v), nil
}

// FormatUmask renders u in OCaml's "0o%03o" format.
func FormatUmask(u int) string {
	return fmt.Sprintf("0o%03o", u)
}
