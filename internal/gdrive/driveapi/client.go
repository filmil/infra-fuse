// SPDX-License-Identifier: Apache-2.0

package driveapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	defaultBaseURL   = "https://www.googleapis.com/drive/v3"
	defaultUploadURL = "https://www.googleapis.com/upload/drive/v3"

	// FileFields matches google-drive-ocamlfuse's Drive v3 field projection.
	FileFields = "appProperties,capabilities(canEdit),createdTime,explicitlyTrashed,fileExtension,fullFileExtension,id,md5Checksum,mimeType,modifiedTime,name,parents,size,trashed,version,viewedByMeTime,webViewLink,exportLinks,shortcutDetails(targetId,targetResourceKey),shared,resourceKey"
	// FileListFields is the standard files.list field projection.
	FileListFields = "files(" + FileFields + "),nextPageToken"
	// ChangesFields is the full changes.list field projection.
	ChangesFields = "changes(removed,file(" + FileFields + "),fileId),nextPageToken,newStartPageToken"
)

// HTTPClientOptions configures the production Google Drive v3 REST client.
type HTTPClientOptions struct {
	// HTTPClient is the authorized HTTP client (e.g. with oauth2.Transport).
	HTTPClient *http.Client
	// BaseURL overrides the Drive v3 API base URL (defaults to googleapis.com).
	BaseURL string
	// UploadURL overrides the Drive v3 upload base URL.
	UploadURL string
	// MaxRetries controls exponential backoff retries on transient errors.
	MaxRetries int
	// AcknowledgeAbuse retries downloads flagged by Drive as abusive.
	AcknowledgeAbuse bool
	// MaxDownloadSpeed caps download rate in bytes/second (0 = unlimited).
	MaxDownloadSpeed int64
	// MaxUploadSpeed caps upload rate in bytes/second (0 = unlimited).
	MaxUploadSpeed int64
	// MaxUploadChunkSize limits resumable upload chunk size in bytes.
	MaxUploadChunkSize int64
}

// HTTPClient implements Client over Google Drive API v3 REST endpoints.
type HTTPClient struct {
	hc                 *http.Client
	baseURL            string
	uploadURL          string
	maxRetries         int
	acknowledgeAbuse   bool
	maxDownloadSpeed   int64
	maxUploadSpeed     int64
	maxUploadChunkSize int64
}

// NewHTTPClient creates a Drive v3 REST client from opts.
func NewHTTPClient(opts HTTPClientOptions) *HTTPClient {
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 60 * time.Second}
	}
	base := strings.TrimRight(opts.BaseURL, "/")
	if base == "" {
		base = defaultBaseURL
	}
	upload := strings.TrimRight(opts.UploadURL, "/")
	if upload == "" {
		upload = defaultUploadURL
	}
	retries := opts.MaxRetries
	if retries <= 0 {
		retries = 4
	}
	return &HTTPClient{
		hc:                 hc,
		baseURL:            base,
		uploadURL:          upload,
		maxRetries:         retries,
		acknowledgeAbuse:   opts.AcknowledgeAbuse,
		maxDownloadSpeed:   opts.MaxDownloadSpeed,
		maxUploadSpeed:     opts.MaxUploadSpeed,
		maxUploadChunkSize: opts.MaxUploadChunkSize,
	}
}

// BuildResourceKeysHeader formats X-Goog-Drive-Resource-Keys from pairs.
func BuildResourceKeysHeader(pairs []ResourceKeyPair) string {
	var parts []string
	seen := make(map[string]bool)
	for _, p := range pairs {
		if p.ID == "" || p.Key == "" {
			continue
		}
		tok := p.ID + "/" + p.Key
		if !seen[tok] {
			seen[tok] = true
			parts = append(parts, tok)
		}
	}
	return strings.Join(parts, ",")
}

// GetAbout fetches user display name and storage quota totals.
func (c *HTTPClient) GetAbout(ctx context.Context) (*About, error) {
	u := c.baseURL + "/about?fields=" + url.QueryEscape("user(displayName),storageQuota(limit,usage)")
	var resp struct {
		User struct {
			DisplayName string `json:"displayName"`
		} `json:"user"`
		StorageQuota struct {
			Limit StringInt64 `json:"limit"`
			Usage StringInt64 `json:"usage"`
		} `json:"storageQuota"`
	}
	if err := c.doJSON(ctx, http.MethodGet, u, nil, nil, &resp); err != nil {
		return nil, err
	}
	return &About{
		DisplayName:       resp.User.DisplayName,
		StorageQuotaLimit: int64(resp.StorageQuota.Limit),
		StorageQuotaUsage: int64(resp.StorageQuota.Usage),
	}, nil
}

// GetStartPageToken fetches the current Drive changes start page token.
func (c *HTTPClient) GetStartPageToken(ctx context.Context, teamDriveID string) (string, error) {
	q := url.Values{"supportsAllDrives": {"true"}}
	if teamDriveID != "" {
		q.Set("driveId", teamDriveID)
	}
	var resp struct {
		StartPageToken string `json:"startPageToken"`
	}
	if err := c.doJSON(ctx, http.MethodGet, c.baseURL+"/changes/startPageToken?"+q.Encode(), nil, nil, &resp); err != nil {
		return "", err
	}
	return resp.StartPageToken, nil
}

// ListChanges fetches one page of Drive changes starting at pageToken.
func (c *HTTPClient) ListChanges(ctx context.Context, pageToken, teamDriveID string, pageSize int, fields string) (*ChangeList, error) {
	if fields == "" {
		fields = ChangesFields
	}
	q := url.Values{
		"pageToken":         {pageToken},
		"supportsAllDrives": {"true"},
		"includeRemoved":    {"true"},
		"fields":            {fields},
	}
	if pageSize > 0 {
		q.Set("pageSize", strconv.Itoa(pageSize))
	}
	if teamDriveID != "" {
		q.Set("driveId", teamDriveID)
		q.Set("includeItemsFromAllDrives", "true")
	}
	var out ChangeList
	if err := c.doJSON(ctx, http.MethodGet, c.baseURL+"/changes?"+q.Encode(), nil, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetFile fetches metadata for fileID.
func (c *HTTPClient) GetFile(ctx context.Context, fileID string, keys []ResourceKeyPair) (*File, error) {
	q := url.Values{
		"supportsAllDrives": {"true"},
		"fields":            {FileFields},
	}
	var out File
	if err := c.doJSON(ctx, http.MethodGet, c.baseURL+"/files/"+url.PathEscape(fileID)+"?"+q.Encode(), nil, keys, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListFiles executes a files.list query.
func (c *HTTPClient) ListFiles(ctx context.Context, opts ListOptions) (*FileList, error) {
	fields := opts.Fields
	if fields == "" {
		fields = FileListFields
	}
	q := url.Values{
		"supportsAllDrives": {"true"},
		"fields":            {fields},
	}
	if opts.Query != "" {
		q.Set("q", opts.Query)
	}
	if opts.PageSize > 0 {
		q.Set("pageSize", strconv.Itoa(opts.PageSize))
	}
	if opts.PageToken != "" {
		q.Set("pageToken", opts.PageToken)
	}
	if opts.TeamDriveID != "" {
		q.Set("driveId", opts.TeamDriveID)
		q.Set("includeItemsFromAllDrives", "true")
		q.Set("corpora", "drive")
	} else {
		q.Set("corpora", "user")
	}
	var out FileList
	if err := c.doJSON(ctx, http.MethodGet, c.baseURL+"/files?"+q.Encode(), nil, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// CreateFile creates a new remote Drive file or folder.
func (c *HTTPClient) CreateFile(ctx context.Context, req CreateRequest) (*File, error) {
	q := url.Values{
		"supportsAllDrives":   {"true"},
		"enforceSingleParent": {"true"},
		"fields":              {FileFields},
	}
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	var out File
	if err := c.doJSON(ctx, http.MethodPost, c.baseURL+"/files?"+q.Encode(), body, nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// UpdateMetadata patches file metadata and/or parent memberships on fileID.
func (c *HTTPClient) UpdateMetadata(ctx context.Context, fileID string, req UpdateRequest) (*File, error) {
	q := url.Values{
		"supportsAllDrives":   {"true"},
		"enforceSingleParent": {"true"},
		"fields":              {FileFields},
	}
	if len(req.AddParents) > 0 {
		q.Set("addParents", strings.Join(req.AddParents, ","))
	}
	if len(req.RemoveParents) > 0 {
		q.Set("removeParents", strings.Join(req.RemoveParents, ","))
	}
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	var out File
	if err := c.doJSON(ctx, http.MethodPatch, c.baseURL+"/files/"+url.PathEscape(fileID)+"?"+q.Encode(), body, req.ResourceKeys, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// UploadContent uploads new file content for fileID using Drive v3 media upload.
func (c *HTTPClient) UploadContent(ctx context.Context, fileID string, content io.Reader, size int64, contentType, modifiedTime string, keys []ResourceKeyPair) (*File, error) {
	// Zero-byte files update metadata only (matching google-drive-ocamlfuse).
	if size == 0 || content == nil {
		var mt *string
		if modifiedTime != "" {
			mt = &modifiedTime
		}
		return c.UpdateMetadata(ctx, fileID, UpdateRequest{
			ModifiedTime: mt,
			ResourceKeys: keys,
		})
	}
	data, err := io.ReadAll(content)
	if err != nil {
		return nil, err
	}
	q := url.Values{
		"uploadType":        {"media"},
		"supportsAllDrives": {"true"},
		"fields":            {FileFields},
	}
	u := c.uploadURL + "/files/" + url.PathEscape(fileID) + "?" + q.Encode()
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	var out File
	err = c.withRetry(ctx, func() error {
		var bodyReader io.Reader = bytes.NewReader(data)
		if c.maxUploadSpeed > 0 {
			bodyReader = newThrottledReader(bodyReader, c.maxUploadSpeed)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPatch, u, bodyReader)
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", contentType)
		req.ContentLength = int64(len(data))
		if rk := BuildResourceKeysHeader(keys); rk != "" {
			req.Header.Set("X-Goog-Drive-Resource-Keys", rk)
		}
		resp, err := c.hc.Do(req)
		if err != nil {
			return classifyTransportErr(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return classifyHTTPResponse(resp)
		}
		return json.NewDecoder(resp.Body).Decode(&out)
	})
	if err != nil {
		return nil, err
	}
	return &out, nil
}

// DeleteFile permanently deletes fileID from Google Drive.
func (c *HTTPClient) DeleteFile(ctx context.Context, fileID string, keys []ResourceKeyPair) error {
	q := url.Values{"supportsAllDrives": {"true"}}
	u := c.baseURL + "/files/" + url.PathEscape(fileID) + "?" + q.Encode()
	return c.withRetry(ctx, func() error {
		req, err := http.NewRequestWithContext(ctx, http.MethodDelete, u, nil)
		if err != nil {
			return err
		}
		if rk := BuildResourceKeysHeader(keys); rk != "" {
			req.Header.Set("X-Goog-Drive-Resource-Keys", rk)
		}
		resp, err := c.hc.Do(req)
		if err != nil {
			return classifyTransportErr(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return classifyHTTPResponse(resp)
		}
		return nil
	})
}

// Download streams the full media content of fileID into w.
func (c *HTTPClient) Download(ctx context.Context, fileID string, w io.Writer, keys []ResourceKeyPair) error {
	err := c.downloadInternal(ctx, fileID, w, keys, false)
	if err != nil && c.acknowledgeAbuse && strings.Contains(err.Error(), "cannotDownloadAbusiveFile") {
		return c.downloadInternal(ctx, fileID, w, keys, true)
	}
	return err
}

func (c *HTTPClient) downloadInternal(ctx context.Context, fileID string, w io.Writer, keys []ResourceKeyPair, ackAbuse bool) error {
	q := url.Values{
		"alt":               {"media"},
		"supportsAllDrives": {"true"},
	}
	if ackAbuse {
		q.Set("acknowledgeAbuse", "true")
	}
	u := c.baseURL + "/files/" + url.PathEscape(fileID) + "?" + q.Encode()
	return c.withRetry(ctx, func() error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return err
		}
		if rk := BuildResourceKeysHeader(keys); rk != "" {
			req.Header.Set("X-Goog-Drive-Resource-Keys", rk)
		}
		resp, err := c.hc.Do(req)
		if err != nil {
			return classifyTransportErr(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return classifyHTTPResponse(resp)
		}
		var src io.Reader = resp.Body
		if c.maxDownloadSpeed > 0 {
			src = newThrottledReader(src, c.maxDownloadSpeed)
		}
		_, err = io.Copy(w, src)
		return err
	})
}

// DownloadRange fetches bytes [offset, offset+length) of fileID via HTTP Range.
func (c *HTTPClient) DownloadRange(ctx context.Context, fileID string, offset, length int64, keys []ResourceKeyPair) ([]byte, error) {
	if length <= 0 {
		return nil, nil
	}
	q := url.Values{
		"alt":               {"media"},
		"supportsAllDrives": {"true"},
	}
	if c.acknowledgeAbuse {
		q.Set("acknowledgeAbuse", "true")
	}
	u := c.baseURL + "/files/" + url.PathEscape(fileID) + "?" + q.Encode()
	end := offset + length - 1
	var out []byte
	err := c.withRetry(ctx, func() error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, end))
		if rk := BuildResourceKeysHeader(keys); rk != "" {
			req.Header.Set("X-Goog-Drive-Resource-Keys", rk)
		}
		resp, err := c.hc.Do(req)
		if err != nil {
			return classifyTransportErr(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
			return classifyHTTPResponse(resp)
		}
		var src io.Reader = resp.Body
		if c.maxDownloadSpeed > 0 {
			src = newThrottledReader(src, c.maxDownloadSpeed)
		}
		data, err := io.ReadAll(src)
		if err != nil {
			return err
		}
		// If server returned 200 OK instead of 206, slice requested range.
		if resp.StatusCode == http.StatusOK {
			if offset >= int64(len(data)) {
				out = nil
				return nil
			}
			hi := offset + length
			if hi > int64(len(data)) {
				hi = int64(len(data))
			}
			out = data[offset:hi]
			return nil
		}
		out = data
		return nil
	})
	return out, err
}

// Export downloads an exported Google Workspace document using exportURL if
// non-empty, otherwise falling back to files/{fileID}/export.
func (c *HTTPClient) Export(ctx context.Context, fileID, mimeType, exportURL string, w io.Writer, keys []ResourceKeyPair) error {
	u := exportURL
	if u == "" {
		q := url.Values{"mimeType": {mimeType}}
		u = c.baseURL + "/files/" + url.PathEscape(fileID) + "/export?" + q.Encode()
	}
	return c.withRetry(ctx, func() error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return err
		}
		if rk := BuildResourceKeysHeader(keys); rk != "" {
			req.Header.Set("X-Goog-Drive-Resource-Keys", rk)
		}
		resp, err := c.hc.Do(req)
		if err != nil {
			return classifyTransportErr(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return classifyHTTPResponse(resp)
		}
		_, err = io.Copy(w, resp.Body)
		return err
	})
}

func (c *HTTPClient) doJSON(ctx context.Context, method, targetURL string, body []byte, keys []ResourceKeyPair, dst any) error {
	return c.withRetry(ctx, func() error {
		var rdr io.Reader
		if body != nil {
			rdr = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, targetURL, rdr)
		if err != nil {
			return err
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json; charset=utf-8")
		}
		if rk := BuildResourceKeysHeader(keys); rk != "" {
			req.Header.Set("X-Goog-Drive-Resource-Keys", rk)
		}
		resp, err := c.hc.Do(req)
		if err != nil {
			return classifyTransportErr(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return classifyHTTPResponse(resp)
		}
		if dst == nil {
			return nil
		}
		return json.NewDecoder(resp.Body).Decode(dst)
	})
}

func (c *HTTPClient) withRetry(ctx context.Context, fn func() error) error {
	var err error
	backoff := 200 * time.Millisecond
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		err = fn()
		if err == nil || !errors.Is(err, ErrTemporary) {
			return err
		}
		if attempt == c.maxRetries {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > 8*time.Second {
			backoff = 8 * time.Second
		}
	}
	return err
}

func classifyTransportErr(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return fmt.Errorf("%w: %v", ErrTemporary, err)
}

func classifyHTTPResponse(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	var apiErr struct {
		Error struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Errors  []struct {
				Reason  string `json:"reason"`
				Message string `json:"message"`
			} `json:"errors"`
		} `json:"error"`
	}
	_ = json.Unmarshal(body, &apiErr)
	reason := ""
	if len(apiErr.Error.Errors) > 0 {
		reason = apiErr.Error.Errors[0].Reason
	}

	switch reason {
	case "userRateLimitExceeded", "rateLimitExceeded", "backendError", "downloadQuotaExceeded":
		return fmt.Errorf("%w: %s (%s)", ErrTemporary, reason, apiErr.Error.Message)
	case "insufficientFilePermissions", "insufficientPermissions":
		return fmt.Errorf("%w: %s (%s)", ErrPermissionDenied, reason, apiErr.Error.Message)
	}

	switch resp.StatusCode {
	case http.StatusNotFound:
		return fmt.Errorf("%w: HTTP 404: %s", ErrNotFound, strings.TrimSpace(string(body)))
	case http.StatusForbidden:
		if strings.Contains(string(body), "cannotDownloadAbusiveFile") {
			return fmt.Errorf("cannotDownloadAbusiveFile: %s", strings.TrimSpace(string(body)))
		}
		return fmt.Errorf("%w: HTTP 403: %s", ErrPermissionDenied, strings.TrimSpace(string(body)))
	case http.StatusTooManyRequests, http.StatusRequestTimeout, http.StatusConflict, http.StatusPreconditionFailed,
		http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return fmt.Errorf("%w: HTTP %d: %s", ErrTemporary, resp.StatusCode, strings.TrimSpace(string(body)))
	default:
		return fmt.Errorf("driveapi: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
}

type throttledReader struct {
	r      io.Reader
	bps    int64
	start  time.Time
	copied int64
}

func newThrottledReader(r io.Reader, bytesPerSec int64) *throttledReader {
	return &throttledReader{r: r, bps: bytesPerSec, start: time.Now()}
}

func (t *throttledReader) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if n > 0 && t.bps > 0 {
		t.copied += int64(n)
		wantElapsed := time.Duration(float64(t.copied)/float64(t.bps)*float64(time.Second))
		if actual := time.Since(t.start); wantElapsed > actual {
			time.Sleep(wantElapsed - actual)
		}
	}
	return n, err
}
