// SPDX-License-Identifier: Apache-2.0

// Package client implements a pure-Go RFC 4918 WebDAV HTTP client supporting
// Basic authentication (via password file or password command), Bearer token
// helpers, Range downloads, PROPFIND XML parsing, and transient retries.
package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/filmil/infra-fuse/internal/webdav/config"
	"github.com/filmil/infra-fuse/pkg/tokenhelper"
	"golang.org/x/oauth2"
)

// ErrNotFound indicates a remote WebDAV resource does not exist.
var ErrNotFound = errors.New("webdav: resource not found")

// Entry describes one remote WebDAV file or collection returned by PROPFIND.
type Entry struct {
	Name        string
	Path        string
	IsDir       bool
	Size        int64
	ModTime     time.Time
	ETag        string
	ContentType string
}

// Client abstracts WebDAV HTTP operations for Engine and unit tests.
type Client interface {
	// Probe verifies connectivity and authentication against the endpoint root.
	Probe(ctx context.Context) error
	// Stat fetches metadata for relPath via PROPFIND Depth: 0.
	Stat(ctx context.Context, relPath string) (*Entry, error)
	// ListDir lists direct children of relPath via PROPFIND Depth: 1.
	ListDir(ctx context.Context, relPath string) ([]Entry, error)
	// Download streams the full file contents at relPath into dst.
	Download(ctx context.Context, relPath string, dst io.Writer) (int64, error)
	// DownloadRange fetches inclusive byte range [start, end] of relPath.
	DownloadRange(ctx context.Context, relPath string, start, end int64) ([]byte, error)
	// Upload writes contents from r to relPath via PUT.
	Upload(ctx context.Context, relPath string, r io.Reader, size int64) error
	// Mkdir creates a WebDAV collection at relPath via MKCOL.
	Mkdir(ctx context.Context, relPath string) error
	// Delete removes a resource or collection at relPath via DELETE.
	Delete(ctx context.Context, relPath string) error
	// Move renames or moves fromPath to toPath via MOVE.
	Move(ctx context.Context, fromPath, toPath string) error
}

// HTTPClient implements Client using net/http and encoding/xml.
type HTTPClient struct {
	baseURL    *url.URL
	username   string
	password   string
	tokenSrc   oauth2.TokenSource
	maxRetries int
	httpClient *http.Client
}

// NewHTTPClient builds a WebDAV HTTPClient from cfg.
func NewHTTPClient(cfg *config.MountConfig, customClient *http.Client) (*HTTPClient, error) {
	u, err := url.Parse(strings.TrimRight(cfg.URL, "/"))
	if err != nil {
		return nil, fmt.Errorf("webdav %q: parsing url: %w", cfg.Name, err)
	}

	var tokenSrc oauth2.TokenSource
	if cfg.TokenHelper != "" {
		ts, err := tokenhelper.New(tokenhelper.Options{
			Command: cfg.TokenHelper,
			Timeout: time.Duration(cfg.TokenHelperTimeoutSec) * time.Second,
			TTL:     time.Duration(cfg.TokenHelperTTLSec) * time.Second,
			Env:     []string{"INFRA_FUSE_MOUNT=" + cfg.Name},
		})
		if err != nil {
			return nil, fmt.Errorf("webdav %q: configuring token_helper: %w", cfg.Name, err)
		}
		tokenSrc = ts
	}

	password, err := resolvePassword(cfg)
	if err != nil {
		return nil, fmt.Errorf("webdav %q: resolving password: %w", cfg.Name, err)
	}

	hc := customClient
	if hc == nil {
		dialTimeout := time.Duration(cfg.ConnectTimeoutSec) * time.Second
		if dialTimeout <= 0 {
			dialTimeout = 15 * time.Second
		}
		tr := &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			DialContext: (&net.Dialer{
				Timeout:   dialTimeout,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     90 * time.Second,
			TLSClientConfig:     &tls.Config{InsecureSkipVerify: cfg.InsecureSkipVerify}, //nolint:gosec
		}
		hc = &http.Client{Transport: tr, Timeout: 2 * time.Minute}
	}
	retries := cfg.MaxRetries
	if retries <= 0 {
		retries = config.DefaultMaxRetries
	}
	return &HTTPClient{
		baseURL:    u,
		username:   cfg.Username,
		password:   password,
		tokenSrc:   tokenSrc,
		maxRetries: retries,
		httpClient: hc,
	}, nil
}

func resolvePassword(cfg *config.MountConfig) (string, error) {
	if cfg.PasswordFile != "" {
		data, err := os.ReadFile(cfg.PasswordFile)
		if err != nil {
			return "", fmt.Errorf("reading password_file %s: %w", cfg.PasswordFile, err)
		}
		return strings.TrimRight(string(data), "\r\n"), nil
	}
	if cfg.PasswordCommand != "" {
		argv, err := tokenhelper.SplitCommand(cfg.PasswordCommand)
		if err != nil || len(argv) == 0 {
			return "", fmt.Errorf("invalid password_command: %w", err)
		}
		timeout := time.Duration(cfg.TokenHelperTimeoutSec) * time.Second
		if timeout <= 0 {
			timeout = 30 * time.Second
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		out, err := exec.CommandContext(ctx, argv[0], argv[1:]...).Output()
		if err != nil {
			return "", fmt.Errorf("running password_command: %w", err)
		}
		return strings.TrimRight(string(out), "\r\n"), nil
	}
	return "", nil
}

func (c *HTTPClient) resolveURL(relPath string) string {
	clean := path.Clean("/" + relPath)
	basePath := strings.TrimRight(c.baseURL.Path, "/")
	u := *c.baseURL
	if clean == "/" {
		if basePath == "" {
			u.Path = "/"
		} else {
			u.Path = basePath + "/"
		}
		return u.String()
	}
	u.Path = basePath + clean
	return u.String()
}

// Probe tests connectivity and authentication via PROPFIND Depth: 0 on root.
func (c *HTTPClient) Probe(ctx context.Context) error {
	_, err := c.Stat(ctx, "/")
	return err
}

// Stat retrieves metadata for relPath via PROPFIND Depth: 0.
func (c *HTTPClient) Stat(ctx context.Context, relPath string) (*Entry, error) {
	entries, err := c.propfind(ctx, relPath, "0")
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, ErrNotFound
	}
	e := entries[0]
	e.Path = path.Clean("/" + relPath)
	if e.Path == "/" {
		e.Name = "/"
		e.IsDir = true
	} else {
		e.Name = path.Base(e.Path)
	}
	return &e, nil
}

// ListDir retrieves direct children of relPath via PROPFIND Depth: 1.
func (c *HTTPClient) ListDir(ctx context.Context, relPath string) ([]Entry, error) {
	cleanDir := path.Clean("/" + relPath)
	entries, err := c.propfind(ctx, cleanDir, "1")
	if err != nil {
		return nil, err
	}
	out := make([]Entry, 0, len(entries))
	for _, e := range entries {
		if e.Path == cleanDir {
			continue
		}
		if e.Name == "" {
			e.Name = path.Base(e.Path)
		}
		out = append(out, e)
	}
	return out, nil
}

const propfindBody = `<?xml version="1.0" encoding="utf-8"?>
<D:propfind xmlns:D="DAV:">
  <D:prop>
    <D:resourcetype/>
    <D:getcontentlength/>
    <D:getlastmodified/>
    <D:getetag/>
    <D:getcontenttype/>
  </D:prop>
</D:propfind>`

func (c *HTTPClient) propfind(ctx context.Context, relPath, depth string) ([]Entry, error) {
	target := c.resolveURL(relPath)
	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, "PROPFIND", target, strings.NewReader(propfindBody))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Depth", depth)
		req.Header.Set("Content-Type", "application/xml; charset=utf-8")
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if resp.StatusCode != http.StatusMultiStatus && resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return nil, fmt.Errorf("webdav PROPFIND %s: HTTP %d: %s", relPath, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return parseMultistatus(resp.Body, c.baseURL.Path)
}

type davMultistatus struct {
	Responses []davResponse `xml:"response"`
}

type davResponse struct {
	Href      string        `xml:"href"`
	Propstats []davPropstat `xml:"propstat"`
}

type davPropstat struct {
	Prop   davProp `xml:"prop"`
	Status string  `xml:"status"`
}

type davProp struct {
	ResourceType  davResourceType `xml:"resourcetype"`
	ContentLength string          `xml:"getcontentlength"`
	LastModified  string          `xml:"getlastmodified"`
	ETag          string          `xml:"getetag"`
	ContentType   string          `xml:"getcontenttype"`
}

type davResourceType struct {
	Collection *struct{} `xml:"collection"`
}

func parseMultistatus(r io.Reader, basePath string) ([]Entry, error) {
	var ms davMultistatus
	dec := xml.NewDecoder(r)
	if err := dec.Decode(&ms); err != nil {
		return nil, fmt.Errorf("parsing WebDAV multistatus XML: %w", err)
	}
	cleanBase := strings.TrimRight(basePath, "/")
	out := make([]Entry, 0, len(ms.Responses))
	for _, resp := range ms.Responses {
		rawHref := strings.TrimSpace(resp.Href)
		if rawHref == "" {
			continue
		}
		parsedPath := rawHref
		if strings.HasPrefix(rawHref, "http://") || strings.HasPrefix(rawHref, "https://") {
			if u, err := url.Parse(rawHref); err == nil {
				parsedPath = u.Path
			}
		} else if unesc, err := url.PathUnescape(rawHref); err == nil {
			parsedPath = unesc
		}
		isTrailingSlash := strings.HasSuffix(parsedPath, "/")
		rel := strings.TrimRight(parsedPath, "/")
		if cleanBase != "" && strings.HasPrefix(rel, cleanBase) {
			rel = strings.TrimPrefix(rel, cleanBase)
		}
		if rel == "" {
			rel = "/"
		} else if !strings.HasPrefix(rel, "/") {
			rel = "/" + rel
		}
		rel = path.Clean(rel)

		var chosen *davProp
		for i := range resp.Propstats {
			ps := &resp.Propstats[i]
			if ps.Status == "" || strings.Contains(ps.Status, "200") {
				chosen = &ps.Prop
				break
			}
		}
		if chosen == nil && len(resp.Propstats) > 0 {
			chosen = &resp.Propstats[0].Prop
		}

		e := Entry{
			Path:  rel,
			Name:  path.Base(rel),
			IsDir: isTrailingSlash,
		}
		if rel == "/" {
			e.Name = "/"
			e.IsDir = true
		}
		if chosen != nil {
			if chosen.ResourceType.Collection != nil {
				e.IsDir = true
			}
			if s := strings.TrimSpace(chosen.ContentLength); s != "" {
				if sz, err := strconv.ParseInt(s, 10, 64); err == nil && sz >= 0 {
					e.Size = sz
				}
			}
			if lm := strings.TrimSpace(chosen.LastModified); lm != "" {
				if t, err := http.ParseTime(lm); err == nil {
					e.ModTime = t.UTC()
				} else if t, err := time.Parse(time.RFC3339, lm); err == nil {
					e.ModTime = t.UTC()
				}
			}
			e.ETag = strings.Trim(strings.TrimSpace(chosen.ETag), `"`)
			e.ContentType = strings.TrimSpace(chosen.ContentType)
		}
		out = append(out, e)
	}
	return out, nil
}

// Download streams GET relPath into dst.
func (c *HTTPClient) Download(ctx context.Context, relPath string, dst io.Writer) (int64, error) {
	target := c.resolveURL(relPath)
	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	})
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return 0, ErrNotFound
	}
	if resp.StatusCode >= 400 {
		return 0, fmt.Errorf("webdav GET %s: HTTP %d", relPath, resp.StatusCode)
	}
	return io.Copy(dst, resp.Body)
}

// DownloadRange fetches inclusive byte range [start, end] of relPath via HTTP Range.
func (c *HTTPClient) DownloadRange(ctx context.Context, relPath string, start, end int64) ([]byte, error) {
	target := c.resolveURL(relPath)
	rng := fmt.Sprintf("bytes=%d-%d", start, end)
	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Range", rng)
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		return nil, nil
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("webdav GET Range %s: HTTP %d", relPath, resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	// If the server ignored Range and returned 200 OK with full body, slice locally.
	if resp.StatusCode == http.StatusOK {
		if start >= int64(len(data)) {
			return nil, nil
		}
		if end >= int64(len(data)) {
			end = int64(len(data)) - 1
		}
		return data[start : end+1], nil
	}
	return data, nil
}

// Upload writes contents from r to relPath via HTTP PUT.
func (c *HTTPClient) Upload(ctx context.Context, relPath string, r io.Reader, _ int64) error {
	payload, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	target := c.resolveURL(relPath)
	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, target, bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.ContentLength = int64(len(payload))
		return req, nil
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("webdav PUT %s: HTTP %d", relPath, resp.StatusCode)
	}
	return nil
}

// Mkdir creates a directory collection via WebDAV MKCOL.
func (c *HTTPClient) Mkdir(ctx context.Context, relPath string) error {
	target := c.resolveURL(relPath)
	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, "MKCOL", target, nil)
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("webdav MKCOL %s: HTTP %d", relPath, resp.StatusCode)
	}
	return nil
}

// Delete removes relPath via HTTP DELETE.
func (c *HTTPClient) Delete(ctx context.Context, relPath string) error {
	target := c.resolveURL(relPath)
	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		return http.NewRequestWithContext(ctx, http.MethodDelete, target, nil)
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("webdav DELETE %s: HTTP %d", relPath, resp.StatusCode)
	}
	return nil
}

// Move renames or moves fromPath to toPath via WebDAV MOVE.
func (c *HTTPClient) Move(ctx context.Context, fromPath, toPath string) error {
	srcURL := c.resolveURL(fromPath)
	dstURL := c.resolveURL(toPath)
	resp, err := c.doWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, "MOVE", srcURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Destination", dstURL)
		req.Header.Set("Overwrite", "T")
		return req, nil
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("webdav MOVE %s -> %s: HTTP %d", fromPath, toPath, resp.StatusCode)
	}
	return nil
}

func (c *HTTPClient) doWithRetry(ctx context.Context, buildReq func() (*http.Request, error)) (*http.Response, error) {
	var lastErr error
	backoff := 100 * time.Millisecond
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		req, err := buildReq()
		if err != nil {
			return nil, err
		}
		if c.tokenSrc != nil {
			tok, err := c.tokenSrc.Token()
			if err != nil {
				return nil, fmt.Errorf("webdav token_helper: %w", err)
			}
			req.Header.Set("Authorization", "Bearer "+tok.AccessToken)
		} else if c.username != "" || c.password != "" {
			req.SetBasicAuth(c.username, c.password)
		}
		resp, err := c.httpClient.Do(req)
		if err == nil {
			if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
				lastErr = fmt.Errorf("webdav HTTP %d", resp.StatusCode)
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
		if backoff < 3*time.Second {
			backoff *= 2
		}
	}
	return nil, lastErr
}
