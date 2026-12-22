// SPDX-License-Identifier: Apache-2.0

package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/filmil/infra-fuse/internal/cloud/config"
	"github.com/filmil/infra-fuse/pkg/tokenhelper"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

const (
	defaultGCSEndpoint = "https://storage.googleapis.com"
	gcsScope           = "https://www.googleapis.com/auth/devstorage.read_write"
)

// GCSClient implements ObjectStore against the Google Cloud Storage JSON API v1.
type GCSClient struct {
	endpoint   string
	projectID  string
	ts         oauth2.TokenSource
	maxRetries int
	httpClient *http.Client
}

// NewGCSClient constructs a GCSClient using token_helper, service_account_path,
// or Google Application Default Credentials.
func NewGCSClient(ctx context.Context, profile *config.ProfileConfig, customHTTP *http.Client) (*GCSClient, error) {
	endpoint := strings.TrimRight(profile.Endpoint, "/")
	if endpoint == "" {
		endpoint = defaultGCSEndpoint
	}
	var ts oauth2.TokenSource
	switch {
	case profile.TokenHelper != "":
		var err error
		ts, err = tokenhelper.New(tokenhelper.Options{
			Command: profile.TokenHelper,
			Timeout: time.Duration(profile.TokenHelperTimeoutSec) * time.Second,
			TTL:     time.Duration(profile.TokenHelperTTLSec) * time.Second,
			Env:     []string{"INFRA_FUSE_PROFILE=" + profile.Name},
		})
		if err != nil {
			return nil, fmt.Errorf("gcs %q: token_helper: %w", profile.Name, err)
		}
	case profile.ServiceAccountPath != "":
		data, err := os.ReadFile(profile.ServiceAccountPath)
		if err != nil {
			return nil, fmt.Errorf("gcs %q: reading service account %s: %w", profile.Name, profile.ServiceAccountPath, err)
		}
		jwtCfg, err := google.JWTConfigFromJSON(data, gcsScope)
		if err != nil {
			return nil, fmt.Errorf("gcs %q: parsing service account JSON: %w", profile.Name, err)
		}
		ts = jwtCfg.TokenSource(ctx)
	default:
		if customHTTP != nil && profile.Endpoint != "" {
			ts = oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "test"})
		} else {
			var err error
			ts, err = google.DefaultTokenSource(ctx, gcsScope)
			if err != nil {
				return nil, fmt.Errorf("gcs %q: obtaining default credentials (configure token_helper or service_account_path): %w", profile.Name, err)
			}
		}
	}

	hc := customHTTP
	if hc == nil {
		hc = &http.Client{Timeout: 5 * time.Minute}
	}
	retries := profile.MaxRetries
	if retries <= 0 {
		retries = config.DefaultMaxRetries
	}
	return &GCSClient{
		endpoint:   endpoint,
		projectID:  profile.ProjectID,
		ts:         ts,
		maxRetries: retries,
		httpClient: hc,
	}, nil
}

// ListBuckets calls GCS buckets.list for projectID.
func (c *GCSClient) ListBuckets(ctx context.Context) ([]string, error) {
	if c.projectID == "" {
		return nil, fmt.Errorf("gcs ListBuckets requires project_id or explicit buckets list")
	}
	var names []string
	var pageToken string
	for {
		q := url.Values{"project": {c.projectID}}
		if pageToken != "" {
			q.Set("pageToken", pageToken)
		}
		target := fmt.Sprintf("%s/storage/v1/b?%s", c.endpoint, q.Encode())
		resp, err := c.doAuth(ctx, http.MethodGet, target, nil, nil)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode >= 400 {
			err := gcsHTTPError("ListBuckets", resp)
			_ = resp.Body.Close()
			return nil, err
		}
		var page struct {
			Items []struct {
				Name string `json:"name"`
			} `json:"items"`
			NextPageToken string `json:"nextPageToken"`
		}
		decErr := json.NewDecoder(resp.Body).Decode(&page)
		_ = resp.Body.Close()
		if decErr != nil {
			return nil, decErr
		}
		for _, item := range page.Items {
			if item.Name != "" {
				names = append(names, item.Name)
			}
		}
		if page.NextPageToken == "" {
			break
		}
		pageToken = page.NextPageToken
	}
	sort.Strings(names)
	return names, nil
}

// ListObjects calls GCS objects.list with delimiter="/".
func (c *GCSClient) ListObjects(ctx context.Context, bucket, prefix string) (*ListResult, error) {
	prefix = strings.TrimPrefix(prefix, "/")
	res := &ListResult{}
	var pageToken string
	for {
		q := url.Values{"delimiter": {"/"}}
		if prefix != "" {
			q.Set("prefix", prefix)
		}
		if pageToken != "" {
			q.Set("pageToken", pageToken)
		}
		target := fmt.Sprintf("%s/storage/v1/b/%s/o?%s", c.endpoint, url.PathEscape(bucket), q.Encode())
		resp, err := c.doAuth(ctx, http.MethodGet, target, nil, nil)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusNotFound {
			_ = resp.Body.Close()
			return nil, ErrNotFound
		}
		if resp.StatusCode >= 400 {
			err := gcsHTTPError("ListObjects", resp)
			_ = resp.Body.Close()
			return nil, err
		}
		var page struct {
			Prefixes      []string `json:"prefixes"`
			NextPageToken string   `json:"nextPageToken"`
			Items         []struct {
				Name        string `json:"name"`
				Size        string `json:"size"`
				ETag        string `json:"etag"`
				Updated     string `json:"updated"`
				ContentType string `json:"contentType"`
			} `json:"items"`
		}
		decErr := json.NewDecoder(resp.Body).Decode(&page)
		_ = resp.Body.Close()
		if decErr != nil {
			return nil, decErr
		}
		for _, p := range page.Prefixes {
			trimmed := strings.TrimSuffix(strings.TrimPrefix(p, prefix), "/")
			if trimmed != "" {
				res.Dirs = append(res.Dirs, trimmed)
			}
		}
		for _, item := range page.Items {
			if item.Name == prefix {
				continue
			}
			if strings.HasSuffix(item.Name, "/") {
				trimmed := strings.TrimSuffix(strings.TrimPrefix(item.Name, prefix), "/")
				if trimmed != "" {
					res.Dirs = append(res.Dirs, trimmed)
				}
				continue
			}
			sz, _ := strconv.ParseInt(item.Size, 10, 64)
			mt, _ := time.Parse(time.RFC3339Nano, item.Updated)
			res.Objects = append(res.Objects, ObjectInfo{
				Key:         item.Name,
				Name:        path.Base(item.Name),
				Size:        sz,
				ModTime:     mt.UTC(),
				ETag:        item.ETag,
				ContentType: item.ContentType,
			})
		}
		if page.NextPageToken == "" {
			break
		}
		pageToken = page.NextPageToken
	}
	return res, nil
}

// StatObject retrieves object metadata from GCS.
func (c *GCSClient) StatObject(ctx context.Context, bucket, key string) (*ObjectInfo, error) {
	cleanKey := strings.TrimPrefix(key, "/")
	target := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", c.endpoint, url.PathEscape(bucket), url.PathEscape(cleanKey))
	resp, err := c.doAuth(ctx, http.MethodGet, target, nil, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if resp.StatusCode >= 400 {
		return nil, gcsHTTPError("StatObject", resp)
	}
	var meta struct {
		Name        string `json:"name"`
		Size        string `json:"size"`
		ETag        string `json:"etag"`
		Updated     string `json:"updated"`
		ContentType string `json:"contentType"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&meta); err != nil {
		return nil, err
	}
	sz, _ := strconv.ParseInt(meta.Size, 10, 64)
	mt, _ := time.Parse(time.RFC3339Nano, meta.Updated)
	return &ObjectInfo{
		Key:         cleanKey,
		Name:        path.Base(cleanKey),
		IsDir:       strings.HasSuffix(cleanKey, "/"),
		Size:        sz,
		ModTime:     mt.UTC(),
		ETag:        meta.ETag,
		ContentType: meta.ContentType,
	}, nil
}

// GetObject streams GCS alt=media download into dst.
func (c *GCSClient) GetObject(ctx context.Context, bucket, key string, dst io.Writer) (int64, error) {
	cleanKey := strings.TrimPrefix(key, "/")
	target := fmt.Sprintf("%s/storage/v1/b/%s/o/%s?alt=media", c.endpoint, url.PathEscape(bucket), url.PathEscape(cleanKey))
	resp, err := c.doAuth(ctx, http.MethodGet, target, nil, nil)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return 0, ErrNotFound
	}
	if resp.StatusCode >= 400 {
		return 0, gcsHTTPError("GetObject", resp)
	}
	return io.Copy(dst, resp.Body)
}

// GetObjectRange fetches inclusive byte range [start, end] via HTTP Range.
func (c *GCSClient) GetObjectRange(ctx context.Context, bucket, key string, start, end int64) ([]byte, error) {
	cleanKey := strings.TrimPrefix(key, "/")
	target := fmt.Sprintf("%s/storage/v1/b/%s/o/%s?alt=media", c.endpoint, url.PathEscape(bucket), url.PathEscape(cleanKey))
	resp, err := c.doAuth(ctx, http.MethodGet, target, nil, map[string]string{
		"Range": fmt.Sprintf("bytes=%d-%d", start, end),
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
		return nil, gcsHTTPError("GetObjectRange", resp)
	}
	return io.ReadAll(resp.Body)
}

// PutObject uploads media to GCS via uploadType=media.
func (c *GCSClient) PutObject(ctx context.Context, bucket, key string, r io.Reader, _ int64) error {
	payload, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	cleanKey := strings.TrimPrefix(key, "/")
	q := url.Values{"uploadType": {"media"}, "name": {cleanKey}}
	target := fmt.Sprintf("%s/upload/storage/v1/b/%s/o?%s", c.endpoint, url.PathEscape(bucket), q.Encode())
	resp, err := c.doAuth(ctx, http.MethodPost, target, payload, map[string]string{
		"Content-Type": "application/octet-stream",
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return gcsHTTPError("PutObject", resp)
	}
	return nil
}

// DeleteObject deletes bucket/key in GCS.
func (c *GCSClient) DeleteObject(ctx context.Context, bucket, key string) error {
	cleanKey := strings.TrimPrefix(key, "/")
	target := fmt.Sprintf("%s/storage/v1/b/%s/o/%s", c.endpoint, url.PathEscape(bucket), url.PathEscape(cleanKey))
	resp, err := c.doAuth(ctx, http.MethodDelete, target, nil, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	if resp.StatusCode >= 400 {
		return gcsHTTPError("DeleteObject", resp)
	}
	return nil
}

// CopyObject copies srcKey to dstKey within bucket via GCS copyTo.
func (c *GCSClient) CopyObject(ctx context.Context, bucket, srcKey, dstKey string) error {
	s := strings.TrimPrefix(srcKey, "/")
	d := strings.TrimPrefix(dstKey, "/")
	target := fmt.Sprintf("%s/storage/v1/b/%s/o/%s/copyTo/b/%s/o/%s",
		c.endpoint, url.PathEscape(bucket), url.PathEscape(s), url.PathEscape(bucket), url.PathEscape(d))
	resp, err := c.doAuth(ctx, http.MethodPost, target, nil, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	if resp.StatusCode >= 400 {
		return gcsHTTPError("CopyObject", resp)
	}
	return nil
}

func (c *GCSClient) doAuth(ctx context.Context, method, target string, body []byte, extraHeaders map[string]string) (*http.Response, error) {
	var lastErr error
	backoff := 100 * time.Millisecond
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		tok, err := c.ts.Token()
		if err != nil {
			return nil, fmt.Errorf("gcs token: %w", err)
		}
		var r io.Reader
		if len(body) > 0 {
			r = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, target, r)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+tok.AccessToken)
		for k, v := range extraHeaders {
			req.Header.Set(k, v)
		}
		resp, err := c.httpClient.Do(req)
		if err == nil {
			if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
				lastErr = fmt.Errorf("gcs HTTP %d", resp.StatusCode)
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

func gcsHTTPError(op string, resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
	return fmt.Errorf("gcs %s HTTP %d: %s", op, resp.StatusCode, strings.TrimSpace(string(body)))
}
