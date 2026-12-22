// SPDX-License-Identifier: Apache-2.0

// Package driveapi defines the Google Drive v3 client interface, HTTP REST
// implementation with retries and throttling, and an in-memory fake for tests.
package driveapi

import (
	"context"
	"errors"
	"io"
	"strconv"
	"time"
)

// Sentinel errors mapped to POSIX errno values by the FUSE layer.
var (
	ErrNotFound         = errors.New("driveapi: not found")
	ErrPermissionDenied = errors.New("driveapi: permission denied")
	ErrTemporary        = errors.New("driveapi: temporary error")
	ErrInvalidGrant     = errors.New("driveapi: invalid grant")
)

// StringInt64 unmarshals Drive v3 JSON fields encoded as quoted decimal strings
// (such as File.size, File.version, and StorageQuota.limit).
type StringInt64 int64

// UnmarshalJSON parses either a JSON string or JSON integer into StringInt64.
func (s *StringInt64) UnmarshalJSON(b []byte) error {
	if string(b) == "null" {
		*s = 0
		return nil
	}
	if len(b) >= 2 && b[0] == '"' && b[len(b)-1] == '"' {
		v, err := strconv.ParseInt(string(b[1:len(b)-1]), 10, 64)
		if err != nil {
			return err
		}
		*s = StringInt64(v)
		return nil
	}
	v, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return err
	}
	*s = StringInt64(v)
	return nil
}

// FileCapabilities represents the subset of Drive file capabilities used by gdrive-fuse.
type FileCapabilities struct {
	CanEdit bool `json:"canEdit"`
}

// ShortcutDetails describes the target of a Google Drive shortcut.
type ShortcutDetails struct {
	TargetID          string `json:"targetId,omitempty"`
	TargetResourceKey string `json:"targetResourceKey,omitempty"`
}

// File represents a Google Drive API v3 file resource.
type File struct {
	ID                string            `json:"id,omitempty"`
	Name              string            `json:"name,omitempty"`
	MimeType          string            `json:"mimeType,omitempty"`
	Parents           []string          `json:"parents,omitempty"`
	CreatedTime       string            `json:"createdTime,omitempty"`
	ModifiedTime      string            `json:"modifiedTime,omitempty"`
	ViewedByMeTime    string            `json:"viewedByMeTime,omitempty"`
	FileExtension     string            `json:"fileExtension,omitempty"`
	FullFileExtension string            `json:"fullFileExtension,omitempty"`
	MD5Checksum       string            `json:"md5Checksum,omitempty"`
	Size              *StringInt64      `json:"size,omitempty"`
	Trashed           bool              `json:"trashed,omitempty"`
	ExplicitlyTrashed bool              `json:"explicitlyTrashed,omitempty"`
	WebViewLink       string            `json:"webViewLink,omitempty"`
	ExportLinks       map[string]string `json:"exportLinks,omitempty"`
	Version           StringInt64       `json:"version,omitempty"`
	ResourceKey       string            `json:"resourceKey,omitempty"`
	Shared            bool              `json:"shared,omitempty"`
	Capabilities      *FileCapabilities `json:"capabilities,omitempty"`
	ShortcutDetails   *ShortcutDetails  `json:"shortcutDetails,omitempty"`
	AppProperties     map[string]string `json:"appProperties,omitempty"`
}

// SizeInt64 returns the file size and whether the field was populated by Drive.
func (f *File) SizeInt64() (int64, bool) {
	if f == nil || f.Size == nil {
		return 0, false
	}
	return int64(*f.Size), true
}

// CanEditBool returns capabilities.canEdit and whether capabilities was present.
func (f *File) CanEditBool() (bool, bool) {
	if f == nil || f.Capabilities == nil {
		return true, false
	}
	return f.Capabilities.CanEdit, true
}

// ParseDriveTime parses an RFC3339 timestamp from Drive into Unix seconds.
func ParseDriveTime(ts string) float64 {
	if ts == "" {
		return 0
	}
	t, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		t, err = time.Parse(time.RFC3339, ts)
		if err != nil {
			return 0
		}
	}
	return float64(t.UnixNano()) / 1e9
}

// FormatDriveTime formats Unix seconds into RFC3339 UTC for Drive API requests.
func FormatDriveTime(sec float64) string {
	ns := int64(sec * 1e9)
	return time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
}

// About holds account user display name and storage quota totals.
type About struct {
	DisplayName       string
	StorageQuotaLimit int64
	StorageQuotaUsage int64
}

// Change represents a single item from Google Drive changes.list.
type Change struct {
	Removed bool   `json:"removed"`
	FileID  string `json:"fileId"`
	File    *File  `json:"file,omitempty"`
}

// ChangeList holds a page of changes from Google Drive changes.list.
type ChangeList struct {
	Changes           []Change `json:"changes"`
	NextPageToken     string   `json:"nextPageToken"`
	NewStartPageToken string   `json:"newStartPageToken"`
}

// ResourceKeyPair pairs a file ID with its Drive resource key for the
// X-Goog-Drive-Resource-Keys header.
type ResourceKeyPair struct {
	ID  string
	Key string
}

// ListOptions configures a Drive files.list query.
type ListOptions struct {
	Query       string
	PageSize    int
	PageToken   string
	Fields      string
	TeamDriveID string
}

// FileList holds one page of files.list results.
type FileList struct {
	Files         []*File `json:"files"`
	NextPageToken string  `json:"nextPageToken"`
}

// CreateRequest specifies metadata for files.create.
type CreateRequest struct {
	Name            string            `json:"name"`
	Parents         []string          `json:"parents,omitempty"`
	MimeType        string            `json:"mimeType,omitempty"`
	AppProperties   map[string]string `json:"appProperties,omitempty"`
	ShortcutDetails *ShortcutDetails  `json:"shortcutDetails,omitempty"`
}

// UpdateRequest specifies metadata mutations for files.update.
type UpdateRequest struct {
	Name          *string            `json:"name,omitempty"`
	Trashed       *bool              `json:"trashed,omitempty"`
	ModifiedTime  *string            `json:"modifiedTime,omitempty"`
	AppProperties map[string]*string `json:"appProperties,omitempty"`
	AddParents    []string           `json:"-"`
	RemoveParents []string           `json:"-"`
	ResourceKeys  []ResourceKeyPair  `json:"-"`
}

// Client is the interface used by the gdrive-fuse filesystem to talk to Google Drive.
type Client interface {
	GetAbout(ctx context.Context) (*About, error)
	GetStartPageToken(ctx context.Context, teamDriveID string) (string, error)
	ListChanges(ctx context.Context, pageToken, teamDriveID string, pageSize int, fields string) (*ChangeList, error)
	GetFile(ctx context.Context, fileID string, keys []ResourceKeyPair) (*File, error)
	ListFiles(ctx context.Context, opts ListOptions) (*FileList, error)
	CreateFile(ctx context.Context, req CreateRequest) (*File, error)
	UpdateMetadata(ctx context.Context, fileID string, req UpdateRequest) (*File, error)
	UploadContent(ctx context.Context, fileID string, content io.Reader, size int64, contentType string, modifiedTime string, keys []ResourceKeyPair) (*File, error)
	DeleteFile(ctx context.Context, fileID string, keys []ResourceKeyPair) error
	Download(ctx context.Context, fileID string, w io.Writer, keys []ResourceKeyPair) error
	DownloadRange(ctx context.Context, fileID string, offset, length int64, keys []ResourceKeyPair) ([]byte, error)
	Export(ctx context.Context, fileID, mimeType, exportURL string, w io.Writer, keys []ResourceKeyPair) error
}
