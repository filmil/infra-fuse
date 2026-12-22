// SPDX-License-Identifier: Apache-2.0

// Package api implements a Dropbox HTTP API v2 client supporting static
// tokens, OAuth2 refresh tokens, and pkg/tokenhelper credential sources.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/filmil/infra-fuse/internal/dropbox/config"
	"github.com/filmil/infra-fuse/pkg/tokenhelper"
	"golang.org/x/oauth2"
)

const (
	// DefaultAPIBaseURL is the production Dropbox RPC API base URL.
	DefaultAPIBaseURL = "https://api.dropboxapi.com"
	// DefaultContentBaseURL is the production Dropbox content API base URL.
	DefaultContentBaseURL = "https://content.dropboxapi.com"
	// DefaultTokenURL is the Dropbox OAuth2 token refresh endpoint.
	DefaultTokenURL = "https://api.dropboxapi.com/oauth2/token"

	simpleUploadMaxBytes = 150 * 1024 * 1024 // 150 MiB Dropbox single-shot limit
	uploadChunkBytes     = 8 * 1024 * 1024   // 8 MiB upload session chunks
)

// ErrNotFound indicates a remote Dropbox path does not exist.
var ErrNotFound = errors.New("dropbox: path not found")

// Entry represents a file, folder, or deletion tombstone returned by Dropbox API v2.
type Entry struct {
	Tag            string    `json:".tag"`
	ID             string    `json:"id"`
	Name           string    `json:"name"`
	PathLower      string    `json:"path_lower"`
	PathDisplay    string    `json:"path_display"`
	Size           int64     `json:"size"`
	Rev            string    `json:"rev"`
	ContentHash    string    `json:"content_hash"`
	ClientModified time.Time `json:"client_modified"`
	ServerModified time.Time `json:"server_modified"`
}

// IsFolder reports whether e represents a Dropbox folder.
func (e Entry) IsFolder() bool { return e.Tag == "folder" }

// IsDeleted reports whether e represents a deletion entry from list_folder/continue.
func (e Entry) IsDeleted() bool { return e.Tag == "deleted" }

// AccountInfo summarizes the authenticated Dropbox account.
type AccountInfo struct {
	AccountID string `json:"account_id"`
	Email     string `json:"email"`
	Name      struct {
		DisplayName string `json:"display_name"`
	} `json:"name"`
}

// ListFolderResult holds one page or full listing from files/list_folder.
type ListFolderResult struct {
	Entries []Entry `json:"entries"`
	Cursor  string  `json:"cursor"`
	HasMore bool    `json:"has_more"`
}

// Client abstracts Dropbox API v2 operations for Engine and unit tests.
type Client interface {
	// GetCurrentAccount verifies credentials and returns account info.
	GetCurrentAccount(ctx context.Context) (*AccountInfo, error)
	// ListFolder lists entries inside remotePath ("" for Dropbox root).
	ListFolder(ctx context.Context, remotePath string, recursive bool) (*ListFolderResult, error)
	// ListFolderContinue fetches incremental changes since cursor.
	ListFolderContinue(ctx context.Context, cursor string) (*ListFolderResult, error)
	// GetMetadata fetches metadata for a single remote file or folder.
	GetMetadata(ctx context.Context, remotePath string) (*Entry, error)
	// Download streams the full contents of remotePath into dst.
	Download(ctx context.Context, remotePath string, dst io.Writer) (int64, error)
	// DownloadRange downloads inclusive byte range [start, end] of remotePath.
	DownloadRange(ctx context.Context, remotePath string, start, end int64) ([]byte, error)
	// Upload writes contents from r to remotePath, overwriting any existing file.
	Upload(ctx context.Context, remotePath string, r io.Reader, size int64) (*Entry, error)
	// CreateFolder creates a folder at remotePath.
	CreateFolder(ctx context.Context, remotePath string) (*Entry, error)
	// Delete removes a file or folder at remotePath.
	Delete(ctx context.Context, remotePath string) error
	// Move renames or moves fromPath to toPath.
	Move(ctx context.Context, fromPath, toPath string) (*Entry, error)
}

// BuildTokenSource creates an oauth2.TokenSource from an AccountConfig using
// token_helper, OAuth2 refresh_token, or static access_token in that order.
func BuildTokenSource(ctx context.Context, acct *config.AccountConfig, httpClient *http.Client) (oauth2.TokenSource, error) {
	if acct.TokenHelper != "" {
		return tokenhelper.New(tokenhelper.Options{
			Command: acct.TokenHelper,
			Timeout: time.Duration(acct.TokenHelperTimeoutSec) * time.Second,
			TTL:     time.Duration(acct.TokenHelperTTLSec) * time.Second,
			Env:     []string{"INFRA_FUSE_ACCOUNT=" + acct.Name},
		})
	}
	if acct.RefreshToken != "" && acct.AppKey != "" {
		tokenURL := DefaultTokenURL
		if acct.APIBaseURL != "" {
			tokenURL = strings.TrimRight(acct.APIBaseURL, "/") + "/oauth2/token"
		}
		ocfg := &oauth2.Config{
			ClientID:     acct.AppKey,
			ClientSecret: acct.AppSecret,
			Endpoint: oauth2.Endpoint{
				TokenURL: tokenURL,
			},
		}
		baseCtx := ctx
		if httpClient != nil {
			baseCtx = context.WithValue(ctx, oauth2.HTTPClient, httpClient)
		}
		seed := &oauth2.Token{
			AccessToken:  acct.AccessToken,
			RefreshToken: acct.RefreshToken,
			TokenType:    "Bearer",
			Expiry:       time.Now().Add(-time.Minute),
		}
		return ocfg.TokenSource(baseCtx, seed), nil
	}
	if acct.AccessToken != "" {
		return oauth2.StaticTokenSource(&oauth2.Token{
			AccessToken: acct.AccessToken,
			TokenType:   "Bearer",
		}), nil
	}
	return nil, fmt.Errorf("dropbox %q: configure access_token, token_helper, or refresh_token + app_key", acct.Name)
}

// HTTPClientOptions configures an HTTPClient targeting Dropbox API v2.
type HTTPClientOptions struct {
	TokenSource    oauth2.TokenSource
	APIBaseURL     string
	ContentBaseURL string
	MaxRetries     int
	HTTPClient     *http.Client
}

// HTTPClient implements Client against the Dropbox HTTP API v2.
type HTTPClient struct {
	ts             oauth2.TokenSource
	apiBaseURL     string
	contentBaseURL string
	maxRetries     int
	httpClient     *http.Client
}

// NewHTTPClient creates a Dropbox API v2 client from opts.
func NewHTTPClient(opts HTTPClientOptions) *HTTPClient {
	apiBase := strings.TrimRight(opts.APIBaseURL, "/")
	if apiBase == "" {
		apiBase = DefaultAPIBaseURL
	}
	contentBase := strings.TrimRight(opts.ContentBaseURL, "/")
	if contentBase == "" {
		contentBase = DefaultContentBaseURL
	}
	retries := opts.MaxRetries
	if retries <= 0 {
		retries = config.DefaultMaxRetries
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 2 * time.Minute}
	}
	return &HTTPClient{
		ts:             opts.TokenSource,
		apiBaseURL:     apiBase,
		contentBaseURL: contentBase,
		maxRetries:     retries,
		httpClient:     hc,
	}
}

// GetCurrentAccount calls /2/users/get_current_account.
func (c *HTTPClient) GetCurrentAccount(ctx context.Context) (*AccountInfo, error) {
	var out AccountInfo
	if err := c.doRPC(ctx, "/2/users/get_current_account", nil, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListFolder calls /2/files/list_folder and paginates until has_more is false.
func (c *HTTPClient) ListFolder(ctx context.Context, remotePath string, recursive bool) (*ListFolderResult, error) {
	reqBody := map[string]any{
		"path":      normalizeDropboxPath(remotePath),
		"recursive": recursive,
	}
	var page ListFolderResult
	if err := c.doRPC(ctx, "/2/files/list_folder", reqBody, &page); err != nil {
		return nil, err
	}
	all := page.Entries
	cursor := page.Cursor
	for page.HasMore {
		next, err := c.listFolderContinuePage(ctx, cursor)
		if err != nil {
			return nil, err
		}
		all = append(all, next.Entries...)
		cursor = next.Cursor
		page.HasMore = next.HasMore
	}
	return &ListFolderResult{Entries: all, Cursor: cursor}, nil
}

// ListFolderContinue fetches all incremental changes since cursor.
func (c *HTTPClient) ListFolderContinue(ctx context.Context, cursor string) (*ListFolderResult, error) {
	var all []Entry
	cur := cursor
	for {
		page, err := c.listFolderContinuePage(ctx, cur)
		if err != nil {
			return nil, err
		}
		all = append(all, page.Entries...)
		cur = page.Cursor
		if !page.HasMore {
			break
		}
	}
	return &ListFolderResult{Entries: all, Cursor: cur}, nil
}

func (c *HTTPClient) listFolderContinuePage(ctx context.Context, cursor string) (*ListFolderResult, error) {
	var page ListFolderResult
	if err := c.doRPC(ctx, "/2/files/list_folder/continue", map[string]string{"cursor": cursor}, &page); err != nil {
		return nil, err
	}
	return &page, nil
}

// GetMetadata calls /2/files/get_metadata.
func (c *HTTPClient) GetMetadata(ctx context.Context, remotePath string) (*Entry, error) {
	p := normalizeDropboxPath(remotePath)
	if p == "" {
		return &Entry{Tag: "folder", Name: "", PathLower: "", PathDisplay: "/"}, nil
	}
	var out Entry
	if err := c.doRPC(ctx, "/2/files/get_metadata", map[string]any{"path": p}, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Download streams /2/files/download into dst.
func (c *HTTPClient) Download(ctx context.Context, remotePath string, dst io.Writer) (int64, error) {
	argBytes, _ := json.Marshal(map[string]string{"path": normalizeDropboxPath(remotePath)})
	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.contentBaseURL+"/2/files/download", nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Dropbox-API-Arg", string(argBytes))
		return req, nil
	})
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return 0, classifyAPIError(resp)
	}
	return io.Copy(dst, resp.Body)
}

// DownloadRange fetches bytes [start, end] inclusive via HTTP Range.
func (c *HTTPClient) DownloadRange(ctx context.Context, remotePath string, start, end int64) ([]byte, error) {
	argBytes, _ := json.Marshal(map[string]string{"path": normalizeDropboxPath(remotePath)})
	rangeHeader := fmt.Sprintf("bytes=%d-%d", start, end)
	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.contentBaseURL+"/2/files/download", nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Dropbox-API-Arg", string(argBytes))
		req.Header.Set("Range", rangeHeader)
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		return nil, nil
	}
	if resp.StatusCode >= 400 {
		return nil, classifyAPIError(resp)
	}
	return io.ReadAll(resp.Body)
}

// Upload writes a file using /2/files/upload (or upload_session for large files).
func (c *HTTPClient) Upload(ctx context.Context, remotePath string, r io.Reader, size int64) (*Entry, error) {
	p := normalizeDropboxPath(remotePath)
	if size >= 0 && size <= simpleUploadMaxBytes {
		payload, err := io.ReadAll(r)
		if err != nil {
			return nil, err
		}
		return c.simpleUpload(ctx, p, payload)
	}
	return c.sessionUpload(ctx, p, r)
}

func (c *HTTPClient) simpleUpload(ctx context.Context, remotePath string, payload []byte) (*Entry, error) {
	argBytes, _ := json.Marshal(map[string]any{
		"path": remotePath,
		"mode": "overwrite",
		"mute": true,
	})
	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.contentBaseURL+"/2/files/upload", bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("Dropbox-API-Arg", string(argBytes))
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, classifyAPIError(resp)
	}
	var out Entry
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	if out.Tag == "" {
		out.Tag = "file"
	}
	return &out, nil
}

func (c *HTTPClient) sessionUpload(ctx context.Context, remotePath string, r io.Reader) (*Entry, error) {
	buf := make([]byte, uploadChunkBytes)
	var sessionID string
	var offset int64

	for {
		n, readErr := io.ReadFull(r, buf)
		if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			return nil, readErr
		}
		chunk := buf[:n]
		eof := errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF)

		if sessionID == "" {
			if eof {
				return c.simpleUpload(ctx, remotePath, chunk)
			}
			argBytes, _ := json.Marshal(map[string]any{"close": false})
			resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.contentBaseURL+"/2/files/upload_session/start", bytes.NewReader(chunk))
				if err != nil {
					return nil, err
				}
				req.Header.Set("Content-Type", "application/octet-stream")
				req.Header.Set("Dropbox-API-Arg", string(argBytes))
				return req, nil
			})
			if err != nil {
				return nil, err
			}
			if resp.StatusCode >= 400 {
				err := classifyAPIError(resp)
				_ = resp.Body.Close()
				return nil, err
			}
			var started struct {
				SessionID string `json:"session_id"`
			}
			err = json.NewDecoder(resp.Body).Decode(&started)
			_ = resp.Body.Close()
			if err != nil {
				return nil, err
			}
			sessionID = started.SessionID
			offset += int64(len(chunk))
			continue
		}

		if eof {
			argBytes, _ := json.Marshal(map[string]any{
				"cursor": map[string]any{"session_id": sessionID, "offset": offset},
				"commit": map[string]any{"path": remotePath, "mode": "overwrite", "mute": true},
			})
			resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.contentBaseURL+"/2/files/upload_session/finish", bytes.NewReader(chunk))
				if err != nil {
					return nil, err
				}
				req.Header.Set("Content-Type", "application/octet-stream")
				req.Header.Set("Dropbox-API-Arg", string(argBytes))
				return req, nil
			})
			if err != nil {
				return nil, err
			}
			defer resp.Body.Close()
			if resp.StatusCode >= 400 {
				return nil, classifyAPIError(resp)
			}
			var out Entry
			if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
				return nil, err
			}
			if out.Tag == "" {
				out.Tag = "file"
			}
			return &out, nil
		}

		argBytes, _ := json.Marshal(map[string]any{
			"cursor": map[string]any{"session_id": sessionID, "offset": offset},
			"close":  false,
		})
		resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.contentBaseURL+"/2/files/upload_session/append_v2", bytes.NewReader(chunk))
			if err != nil {
				return nil, err
			}
			req.Header.Set("Content-Type", "application/octet-stream")
			req.Header.Set("Dropbox-API-Arg", string(argBytes))
			return req, nil
		})
		if err != nil {
			return nil, err
		}
		if resp.StatusCode >= 400 {
			err := classifyAPIError(resp)
			_ = resp.Body.Close()
			return nil, err
		}
		_ = resp.Body.Close()
		offset += int64(len(chunk))
	}
}

// CreateFolder calls /2/files/create_folder_v2.
func (c *HTTPClient) CreateFolder(ctx context.Context, remotePath string) (*Entry, error) {
	var wrapper struct {
		Metadata Entry `json:"metadata"`
	}
	if err := c.doRPC(ctx, "/2/files/create_folder_v2", map[string]any{
		"path":       normalizeDropboxPath(remotePath),
		"autorename": false,
	}, &wrapper); err != nil {
		return nil, err
	}
	wrapper.Metadata.Tag = "folder"
	return &wrapper.Metadata, nil
}

// Delete calls /2/files/delete_v2.
func (c *HTTPClient) Delete(ctx context.Context, remotePath string) error {
	return c.doRPC(ctx, "/2/files/delete_v2", map[string]string{
		"path": normalizeDropboxPath(remotePath),
	}, nil)
}

// Move calls /2/files/move_v2.
func (c *HTTPClient) Move(ctx context.Context, fromPath, toPath string) (*Entry, error) {
	var wrapper struct {
		Metadata Entry `json:"metadata"`
	}
	if err := c.doRPC(ctx, "/2/files/move_v2", map[string]any{
		"from_path":  normalizeDropboxPath(fromPath),
		"to_path":    normalizeDropboxPath(toPath),
		"autorename": false,
	}, &wrapper); err != nil {
		return nil, err
	}
	return &wrapper.Metadata, nil
}

func (c *HTTPClient) doRPC(ctx context.Context, endpoint string, body any, out any) error {
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		var r io.Reader
		if len(payload) > 0 {
			r = bytes.NewReader(payload)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.apiBaseURL+endpoint, r)
		if err != nil {
			return nil, err
		}
		if len(payload) > 0 {
			req.Header.Set("Content-Type", "application/json")
		}
		return req, nil
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return classifyAPIError(resp)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (c *HTTPClient) doWithRetry(ctx context.Context, buildReq func() (*http.Request, error)) (*http.Response, error) {
	var lastErr error
	backoff := 100 * time.Millisecond
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		tok, err := c.ts.Token()
		if err != nil {
			return nil, fmt.Errorf("dropbox auth token: %w", err)
		}
		req, err := buildReq()
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+tok.AccessToken)
		resp, err := c.httpClient.Do(req)
		if err == nil {
			if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
				lastErr = fmt.Errorf("dropbox HTTP %d", resp.StatusCode)
				_ = resp.Body.Close()
			} else {
				return resp, nil
			}
		} else {
			lastErr = err
		}
		if attempt == c.maxRetries {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
	return nil, lastErr
}

func classifyAPIError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	text := strings.TrimSpace(string(body))
	if resp.StatusCode == http.StatusConflict && strings.Contains(text, "not_found") {
		return fmt.Errorf("%w: %s", ErrNotFound, text)
	}
	if resp.StatusCode == http.StatusNotFound {
		return fmt.Errorf("%w: %s", ErrNotFound, text)
	}
	return fmt.Errorf("dropbox API HTTP %d: %s", resp.StatusCode, text)
}

func normalizeDropboxPath(p string) string {
	p = strings.TrimSpace(p)
	p = strings.TrimRight(p, "/")
	if p == "" || p == "/" {
		return ""
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}
