// SPDX-License-Identifier: Apache-2.0

package driveapi

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// FakeClient is an in-memory Google Drive v3 implementation used in unit and
// restart tests without requiring network access or Google credentials.
type FakeClient struct {
	mu           sync.Mutex
	nextID       int
	about        About
	files        map[string]*File
	contents     map[string][]byte
	exports      map[string]map[string][]byte // fileID -> mimeType -> bytes
	changes      []Change
	listCalls    int
	downloadHits int
}

// NewFakeClient creates a FakeClient pre-seeded with a "root" folder.
func NewFakeClient() *FakeClient {
	now := FormatDriveTime(float64(time.Now().Unix()))
	f := &FakeClient{
		about: About{
			DisplayName:       "Test User",
			StorageQuotaLimit: 15 * 1024 * 1024 * 1024,
			StorageQuotaUsage: 1024,
		},
		files:    make(map[string]*File),
		contents: make(map[string][]byte),
		exports:  make(map[string]map[string][]byte),
	}
	f.files["root"] = &File{
		ID:           "root",
		Name:         "My Drive",
		MimeType:     "application/vnd.google-apps.folder",
		CreatedTime:  now,
		ModifiedTime: now,
		Version:      1,
		Capabilities: &FileCapabilities{CanEdit: true},
	}
	return f
}

// SeedFile inserts a file and optional content directly into the fake Drive,
// recording a change event so changes.list sees it.
func (f *FakeClient) SeedFile(file *File, content []byte) *File {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := cloneFile(file)
	if cp.ID == "" {
		f.nextID++
		cp.ID = fmt.Sprintf("fake-%d", f.nextID)
	}
	if cp.Version == 0 {
		cp.Version = 1
	}
	if cp.Capabilities == nil {
		cp.Capabilities = &FileCapabilities{CanEdit: true}
	}
	now := FormatDriveTime(float64(time.Now().Unix()))
	if cp.CreatedTime == "" {
		cp.CreatedTime = now
	}
	if cp.ModifiedTime == "" {
		cp.ModifiedTime = now
	}
	if content != nil {
		b := append([]byte(nil), content...)
		f.contents[cp.ID] = b
		sz := StringInt64(len(b))
		cp.Size = &sz
		sum := md5.Sum(b)
		cp.MD5Checksum = hex.EncodeToString(sum[:])
	}
	f.files[cp.ID] = cp
	f.changes = append(f.changes, Change{FileID: cp.ID, File: cloneFile(cp)})
	return cloneFile(cp)
}

// SeedExport registers exported content for a Google Docs fileID and mimeType.
func (f *FakeClient) SeedExport(fileID, mimeType string, content []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.exports[fileID] == nil {
		f.exports[fileID] = make(map[string][]byte)
	}
	f.exports[fileID][mimeType] = append([]byte(nil), content...)
}

// Content returns a copy of the stored content bytes for fileID.
func (f *FakeClient) Content(fileID string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.contents[fileID]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), b...), true
}

// Stats returns counts of ListFiles and Download/DownloadRange calls for cache assertions.
func (f *FakeClient) Stats() (listCalls, downloadCalls int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.listCalls, f.downloadHits
}

func (f *FakeClient) GetAbout(_ context.Context) (*About, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := f.about
	return &cp, nil
}

func (f *FakeClient) GetStartPageToken(_ context.Context, _ string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strconv.Itoa(len(f.changes) + 1), nil
}

func (f *FakeClient) ListChanges(_ context.Context, pageToken, _ string, _ int, _ string) (*ChangeList, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	idx := 1
	if pageToken != "" {
		if n, err := strconv.Atoi(pageToken); err == nil && n > 0 {
			idx = n
		}
	}
	var out []Change
	for i := idx - 1; i < len(f.changes); i++ {
		c := f.changes[i]
		if c.File != nil {
			c.File = cloneFile(c.File)
		}
		out = append(out, c)
	}
	return &ChangeList{
		Changes:           out,
		NewStartPageToken: strconv.Itoa(len(f.changes) + 1),
	}, nil
}

func (f *FakeClient) GetFile(_ context.Context, fileID string, _ []ResourceKeyPair) (*File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	file, ok := f.files[fileID]
	if !ok {
		return nil, ErrNotFound
	}
	return cloneFile(file), nil
}

var (
	reParent = regexp.MustCompile(`'([^']+)' in parents`)
	reName   = regexp.MustCompile(`name='((?:\\'|[^'])*)'`)
)

func (f *FakeClient) ListFiles(_ context.Context, opts ListOptions) (*FileList, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls++

	q := opts.Query
	wantShared := strings.Contains(q, "sharedWithMe = true")
	wantOwners := strings.Contains(q, "'me' in owners")
	notParent := strings.Contains(q, "not '") && strings.Contains(q, "' in parents")
	var parentID string
	if m := reParent.FindStringSubmatch(q); len(m) == 2 {
		parentID = m[1]
	}
	var wantName string
	hasName := false
	if m := reName.FindStringSubmatch(q); len(m) == 2 {
		wantName = strings.ReplaceAll(m[1], `\'`, `'`)
		hasName = true
	}
	wantTrashedTrue := strings.Contains(q, "trashed = true") || strings.Contains(q, "trashed=true")
	wantTrashedFalse := strings.Contains(q, "trashed = false") || strings.Contains(q, "trashed=false")

	var matched []*File
	for _, file := range f.files {
		if file.ID == "root" {
			continue
		}
		if wantShared && !file.Shared {
			continue
		}
		if wantTrashedTrue && !file.Trashed {
			continue
		}
		if wantTrashedFalse && file.Trashed {
			continue
		}
		if hasName && file.Name != wantName {
			continue
		}
		if parentID != "" {
			inParent := containsStr(file.Parents, parentID)
			if notParent {
				if inParent {
					continue
				}
			} else if !inParent {
				continue
			}
		}
		if wantOwners && len(file.Parents) > 0 {
			continue
		}
		matched = append(matched, cloneFile(file))
		if opts.PageSize > 0 && len(matched) >= opts.PageSize {
			break
		}
	}
	return &FileList{Files: matched}, nil
}

func (f *FakeClient) CreateFile(_ context.Context, req CreateRequest) (*File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	now := FormatDriveTime(float64(time.Now().Unix()))
	sz := StringInt64(0)
	file := &File{
		ID:              fmt.Sprintf("fake-%d", f.nextID),
		Name:            req.Name,
		MimeType:        req.MimeType,
		Parents:         append([]string(nil), req.Parents...),
		CreatedTime:     now,
		ModifiedTime:    now,
		ViewedByMeTime:  now,
		Version:         1,
		Size:            &sz,
		Capabilities:    &FileCapabilities{CanEdit: true},
		AppProperties:   copyMap(req.AppProperties),
		ShortcutDetails: req.ShortcutDetails,
	}
	if file.MimeType == "" {
		file.MimeType = "application/octet-stream"
	}
	f.files[file.ID] = file
	f.contents[file.ID] = nil
	f.changes = append(f.changes, Change{FileID: file.ID, File: cloneFile(file)})
	return cloneFile(file), nil
}

func (f *FakeClient) UpdateMetadata(_ context.Context, fileID string, req UpdateRequest) (*File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	file, ok := f.files[fileID]
	if !ok {
		return nil, ErrNotFound
	}
	if req.Name != nil {
		file.Name = *req.Name
	}
	if req.Trashed != nil {
		file.Trashed = *req.Trashed
		file.ExplicitlyTrashed = *req.Trashed
	}
	if req.ModifiedTime != nil {
		file.ModifiedTime = *req.ModifiedTime
	}
	if req.AppProperties != nil {
		if file.AppProperties == nil {
			file.AppProperties = make(map[string]string)
		}
		for k, v := range req.AppProperties {
			if v == nil || *v == "" {
				delete(file.AppProperties, k)
			} else {
				file.AppProperties[k] = *v
			}
		}
	}
	if len(req.RemoveParents) > 0 {
		var kept []string
		for _, p := range file.Parents {
			if !containsStr(req.RemoveParents, p) {
				kept = append(kept, p)
			}
		}
		file.Parents = kept
	}
	for _, p := range req.AddParents {
		if !containsStr(file.Parents, p) {
			file.Parents = append(file.Parents, p)
		}
	}
	file.Version++
	f.changes = append(f.changes, Change{FileID: file.ID, File: cloneFile(file)})
	return cloneFile(file), nil
}

func (f *FakeClient) UploadContent(_ context.Context, fileID string, content io.Reader, _ int64, _ string, modifiedTime string, _ []ResourceKeyPair) (*File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	file, ok := f.files[fileID]
	if !ok {
		return nil, ErrNotFound
	}
	var data []byte
	if content != nil {
		var err error
		data, err = io.ReadAll(content)
		if err != nil {
			return nil, err
		}
	}
	f.contents[fileID] = data
	sz := StringInt64(len(data))
	file.Size = &sz
	sum := md5.Sum(data)
	file.MD5Checksum = hex.EncodeToString(sum[:])
	if modifiedTime != "" {
		file.ModifiedTime = modifiedTime
	} else {
		file.ModifiedTime = FormatDriveTime(float64(time.Now().Unix()))
	}
	file.Version++
	f.changes = append(f.changes, Change{FileID: file.ID, File: cloneFile(file)})
	return cloneFile(file), nil
}

func (f *FakeClient) DeleteFile(_ context.Context, fileID string, _ []ResourceKeyPair) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.files[fileID]; !ok {
		return ErrNotFound
	}
	delete(f.files, fileID)
	delete(f.contents, fileID)
	f.changes = append(f.changes, Change{Removed: true, FileID: fileID})
	return nil
}

func (f *FakeClient) Download(_ context.Context, fileID string, w io.Writer, _ []ResourceKeyPair) error {
	f.mu.Lock()
	data, ok := f.contents[fileID]
	_, exists := f.files[fileID]
	f.downloadHits++
	f.mu.Unlock()
	if !exists {
		return ErrNotFound
	}
	if !ok {
		return nil
	}
	_, err := w.Write(data)
	return err
}

func (f *FakeClient) DownloadRange(_ context.Context, fileID string, offset, length int64, _ []ResourceKeyPair) ([]byte, error) {
	f.mu.Lock()
	data, exists := f.contents[fileID]
	_, fileExists := f.files[fileID]
	f.downloadHits++
	f.mu.Unlock()
	if !fileExists {
		return nil, ErrNotFound
	}
	if !exists || offset >= int64(len(data)) {
		return nil, nil
	}
	end := offset + length
	if end > int64(len(data)) {
		end = int64(len(data))
	}
	out := make([]byte, end-offset)
	copy(out, data[offset:end])
	return out, nil
}

func (f *FakeClient) Export(_ context.Context, fileID, mimeType, _ string, w io.Writer, _ []ResourceKeyPair) error {
	f.mu.Lock()
	byMime := f.exports[fileID]
	data, ok := byMime[mimeType]
	f.mu.Unlock()
	if !ok {
		return ErrNotFound
	}
	_, err := w.Write(data)
	return err
}

func cloneFile(src *File) *File {
	if src == nil {
		return nil
	}
	cp := *src
	cp.Parents = append([]string(nil), src.Parents...)
	if src.Size != nil {
		sz := *src.Size
		cp.Size = &sz
	}
	if src.Capabilities != nil {
		capCopy := *src.Capabilities
		cp.Capabilities = &capCopy
	}
	if src.ShortcutDetails != nil {
		sd := *src.ShortcutDetails
		cp.ShortcutDetails = &sd
	}
	cp.ExportLinks = copyMap(src.ExportLinks)
	cp.AppProperties = copyMap(src.AppProperties)
	return &cp
}

func copyMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func containsStr(ss []string, target string) bool {
	for _, s := range ss {
		if s == target {
			return true
		}
	}
	return false
}
