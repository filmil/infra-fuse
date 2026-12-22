// SPDX-License-Identifier: Apache-2.0

package client

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/filmil/infra-fuse/internal/cloud/config"
	"github.com/filmil/infra-fuse/pkg/tokenhelper"
)

// S3Client implements ObjectStore against AWS S3, Cloudflare R2, and MinIO
// using pure-Go AWS Signature Version 4 signing and S3 XML REST endpoints.
type S3Client struct {
	endpoint           string
	region             string
	pathStyle          bool
	accessKeyID        string
	secretAccessKey    string
	sessionToken       string
	multipartThreshold int64
	multipartPartSize  int64
	maxRetries         int
	httpClient         *http.Client
	now                func() time.Time
}

// NewS3Client constructs an S3Client from profile.
func NewS3Client(profile *config.ProfileConfig, customHTTP *http.Client) (*S3Client, error) {
	accessKey := profile.AccessKeyID
	if accessKey == "" {
		accessKey = os.Getenv("AWS_ACCESS_KEY_ID")
	}
	secretKey, err := resolveS3Secret(profile)
	if err != nil {
		return nil, fmt.Errorf("s3 %q: resolving secret key: %w", profile.Name, err)
	}
	sessionToken := profile.SessionToken
	if sessionToken == "" {
		sessionToken = os.Getenv("AWS_SESSION_TOKEN")
	}
	region := profile.Region
	if region == "" {
		region = "us-east-1"
	}
	endpoint := strings.TrimRight(profile.Endpoint, "/")
	if endpoint == "" {
		endpoint = fmt.Sprintf("https://s3.%s.amazonaws.com", region)
	}
	hc := customHTTP
	if hc == nil {
		hc = &http.Client{Timeout: 5 * time.Minute}
	}
	thresh := int64(profile.MultipartThresholdMB) * 1024 * 1024
	if thresh <= 0 {
		thresh = int64(config.DefaultMultipartThresholdMB) * 1024 * 1024
	}
	partSz := int64(profile.MultipartPartSizeMB) * 1024 * 1024
	if partSz < 5*1024*1024 {
		partSz = int64(config.DefaultMultipartPartSizeMB) * 1024 * 1024
	}
	retries := profile.MaxRetries
	if retries <= 0 {
		retries = config.DefaultMaxRetries
	}
	return &S3Client{
		endpoint:           endpoint,
		region:             region,
		pathStyle:          profile.PathStyle || profile.Endpoint != "",
		accessKeyID:        accessKey,
		secretAccessKey:    secretKey,
		sessionToken:       sessionToken,
		multipartThreshold: thresh,
		multipartPartSize:  partSz,
		maxRetries:         retries,
		httpClient:         hc,
		now:                time.Now,
	}, nil
}

func resolveS3Secret(p *config.ProfileConfig) (string, error) {
	if p.SecretAccessKeyFile != "" {
		data, err := os.ReadFile(p.SecretAccessKeyFile)
		if err != nil {
			return "", err
		}
		return strings.TrimRight(string(data), "\r\n"), nil
	}
	if p.SecretAccessKeyCommand != "" {
		argv, err := tokenhelper.SplitCommand(p.SecretAccessKeyCommand)
		if err != nil || len(argv) == 0 {
			return "", fmt.Errorf("invalid secret_access_key_command: %w", err)
		}
		timeout := time.Duration(p.TokenHelperTimeoutSec) * time.Second
		if timeout <= 0 {
			timeout = 30 * time.Second
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		out, err := exec.CommandContext(ctx, argv[0], argv[1:]...).Output()
		if err != nil {
			return "", err
		}
		return strings.TrimRight(string(out), "\r\n"), nil
	}
	return os.Getenv("AWS_SECRET_ACCESS_KEY"), nil
}

func (c *S3Client) objectURL(bucket, key string, query url.Values) string {
	u, err := url.Parse(c.endpoint)
	if err != nil {
		return c.endpoint
	}
	cleanKey := strings.TrimPrefix(key, "/")
	if bucket == "" {
		u.Path = "/"
	} else if c.pathStyle {
		if cleanKey == "" {
			u.Path = "/" + bucket + "/"
		} else {
			u.Path = "/" + bucket + "/" + cleanKey
		}
	} else {
		u.Host = bucket + "." + u.Host
		if cleanKey == "" {
			u.Path = "/"
		} else {
			u.Path = "/" + cleanKey
		}
	}
	if len(query) > 0 {
		u.RawQuery = query.Encode()
	}
	return u.String()
}

// ListBuckets calls S3 ListAllMyBuckets (GET /).
func (c *S3Client) ListBuckets(ctx context.Context) ([]string, error) {
	target := c.objectURL("", "", nil)
	resp, err := c.doSigned(ctx, http.MethodGet, target, nil, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return nil, s3HTTPError("ListBuckets", resp)
	}
	var out struct {
		Buckets []struct {
			Name string `xml:"Name"`
		} `xml:"Buckets>Bucket"`
	}
	if err := xml.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("s3 ListBuckets XML: %w", err)
	}
	names := make([]string, 0, len(out.Buckets))
	for _, b := range out.Buckets {
		if b.Name != "" {
			names = append(names, b.Name)
		}
	}
	sort.Strings(names)
	return names, nil
}

// ListObjects calls S3 ListObjectsV2 with delimiter="/".
func (c *S3Client) ListObjects(ctx context.Context, bucket, prefix string) (*ListResult, error) {
	prefix = strings.TrimPrefix(prefix, "/")
	res := &ListResult{}
	var token string
	for {
		q := url.Values{
			"list-type": {"2"},
			"delimiter": {"/"},
		}
		if prefix != "" {
			q.Set("prefix", prefix)
		}
		if token != "" {
			q.Set("continuation-token", token)
		}
		target := c.objectURL(bucket, "", q)
		resp, err := c.doSigned(ctx, http.MethodGet, target, nil, nil)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusNotFound {
			_ = resp.Body.Close()
			return nil, ErrNotFound
		}
		if resp.StatusCode >= 400 {
			err := s3HTTPError("ListObjectsV2", resp)
			_ = resp.Body.Close()
			return nil, err
		}
		var page struct {
			IsTruncated           bool   `xml:"IsTruncated"`
			NextContinuationToken string `xml:"NextContinuationToken"`
			Contents              []struct {
				Key          string `xml:"Key"`
				Size         int64  `xml:"Size"`
				ETag         string `xml:"ETag"`
				LastModified string `xml:"LastModified"`
			} `xml:"Contents"`
			CommonPrefixes []struct {
				Prefix string `xml:"Prefix"`
			} `xml:"CommonPrefixes"`
		}
		decErr := xml.NewDecoder(resp.Body).Decode(&page)
		_ = resp.Body.Close()
		if decErr != nil {
			return nil, fmt.Errorf("s3 ListObjectsV2 XML: %w", decErr)
		}
		for _, cp := range page.CommonPrefixes {
			trimmed := strings.TrimSuffix(strings.TrimPrefix(cp.Prefix, prefix), "/")
			if trimmed != "" {
				res.Dirs = append(res.Dirs, trimmed)
			}
		}
		for _, obj := range page.Contents {
			if obj.Key == prefix {
				continue
			}
			if strings.HasSuffix(obj.Key, "/") {
				trimmed := strings.TrimSuffix(strings.TrimPrefix(obj.Key, prefix), "/")
				if trimmed != "" {
					res.Dirs = append(res.Dirs, trimmed)
				}
				continue
			}
			mt, _ := time.Parse(time.RFC3339Nano, obj.LastModified)
			res.Objects = append(res.Objects, ObjectInfo{
				Key:     obj.Key,
				Name:    path.Base(obj.Key),
				Size:    obj.Size,
				ModTime: mt.UTC(),
				ETag:    strings.Trim(obj.ETag, `"`),
			})
		}
		if !page.IsTruncated || page.NextContinuationToken == "" {
			break
		}
		token = page.NextContinuationToken
	}
	return res, nil
}

// StatObject calls S3 HeadObject.
func (c *S3Client) StatObject(ctx context.Context, bucket, key string) (*ObjectInfo, error) {
	target := c.objectURL(bucket, key, nil)
	resp, err := c.doSigned(ctx, http.MethodHead, target, nil, nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if resp.StatusCode >= 400 {
		return nil, s3HTTPError("HeadObject", resp)
	}
	sz, _ := strconv.ParseInt(resp.Header.Get("Content-Length"), 10, 64)
	mt, _ := http.ParseTime(resp.Header.Get("Last-Modified"))
	return &ObjectInfo{
		Key:         strings.TrimPrefix(key, "/"),
		Name:        path.Base(key),
		IsDir:       strings.HasSuffix(key, "/"),
		Size:        sz,
		ModTime:     mt.UTC(),
		ETag:        strings.Trim(resp.Header.Get("ETag"), `"`),
		ContentType: resp.Header.Get("Content-Type"),
	}, nil
}

// GetObject streams S3 GetObject into dst.
func (c *S3Client) GetObject(ctx context.Context, bucket, key string, dst io.Writer) (int64, error) {
	target := c.objectURL(bucket, key, nil)
	resp, err := c.doSigned(ctx, http.MethodGet, target, nil, nil)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return 0, ErrNotFound
	}
	if resp.StatusCode >= 400 {
		return 0, s3HTTPError("GetObject", resp)
	}
	return io.Copy(dst, resp.Body)
}

// GetObjectRange fetches inclusive byte range [start, end] via HTTP Range.
func (c *S3Client) GetObjectRange(ctx context.Context, bucket, key string, start, end int64) ([]byte, error) {
	target := c.objectURL(bucket, key, nil)
	hdrs := map[string]string{"Range": fmt.Sprintf("bytes=%d-%d", start, end)}
	resp, err := c.doSigned(ctx, http.MethodGet, target, nil, hdrs)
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
		return nil, s3HTTPError("GetObjectRange", resp)
	}
	return io.ReadAll(resp.Body)
}

// PutObject uploads r using PutObject or S3 Multipart Upload when size > multipartThreshold.
func (c *S3Client) PutObject(ctx context.Context, bucket, key string, r io.Reader, size int64) error {
	if size > c.multipartThreshold {
		return c.multipartUpload(ctx, bucket, key, r)
	}
	payload, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if int64(len(payload)) > c.multipartThreshold {
		return c.multipartUpload(ctx, bucket, key, bytes.NewReader(payload))
	}
	target := c.objectURL(bucket, key, nil)
	resp, err := c.doSigned(ctx, http.MethodPut, target, payload, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return s3HTTPError("PutObject", resp)
	}
	return nil
}

func (c *S3Client) multipartUpload(ctx context.Context, bucket, key string, r io.Reader) error {
	initURL := c.objectURL(bucket, key, url.Values{"uploads": {""}})
	initResp, err := c.doSigned(ctx, http.MethodPost, initURL, nil, nil)
	if err != nil {
		return err
	}
	if initResp.StatusCode >= 400 {
		err := s3HTTPError("CreateMultipartUpload", initResp)
		_ = initResp.Body.Close()
		return err
	}
	var initOut struct {
		UploadID string `xml:"UploadId"`
	}
	decErr := xml.NewDecoder(initResp.Body).Decode(&initOut)
	_ = initResp.Body.Close()
	if decErr != nil || initOut.UploadID == "" {
		return fmt.Errorf("s3 CreateMultipartUpload: %w", decErr)
	}

	type completedPart struct {
		XMLName    xml.Name `xml:"Part"`
		PartNumber int      `xml:"PartNumber"`
		ETag       string   `xml:"ETag"`
	}
	var parts []completedPart
	buf := make([]byte, c.multipartPartSize)
	partNum := 1
	for {
		n, readErr := io.ReadFull(r, buf)
		if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			c.abortMultipart(ctx, bucket, key, initOut.UploadID)
			return readErr
		}
		if n == 0 && len(parts) > 0 {
			break
		}
		chunk := make([]byte, n)
		copy(chunk, buf[:n])
		partURL := c.objectURL(bucket, key, url.Values{
			"partNumber": {strconv.Itoa(partNum)},
			"uploadId":   {initOut.UploadID},
		})
		resp, err := c.doSigned(ctx, http.MethodPut, partURL, chunk, nil)
		if err != nil {
			c.abortMultipart(ctx, bucket, key, initOut.UploadID)
			return err
		}
		if resp.StatusCode >= 400 {
			err := s3HTTPError("UploadPart", resp)
			_ = resp.Body.Close()
			c.abortMultipart(ctx, bucket, key, initOut.UploadID)
			return err
		}
		etag := resp.Header.Get("ETag")
		_ = resp.Body.Close()
		parts = append(parts, completedPart{PartNumber: partNum, ETag: etag})
		partNum++
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			break
		}
	}

	type completeReq struct {
		XMLName xml.Name        `xml:"CompleteMultipartUpload"`
		Parts   []completedPart `xml:"Part"`
	}
	body, err := xml.Marshal(completeReq{Parts: parts})
	if err != nil {
		return err
	}
	compURL := c.objectURL(bucket, key, url.Values{"uploadId": {initOut.UploadID}})
	compResp, err := c.doSigned(ctx, http.MethodPost, compURL, body, nil)
	if err != nil {
		return err
	}
	defer compResp.Body.Close()
	if compResp.StatusCode >= 400 {
		return s3HTTPError("CompleteMultipartUpload", compResp)
	}
	return nil
}

func (c *S3Client) abortMultipart(ctx context.Context, bucket, key, uploadID string) {
	abortURL := c.objectURL(bucket, key, url.Values{"uploadId": {uploadID}})
	if resp, err := c.doSigned(ctx, http.MethodDelete, abortURL, nil, nil); err == nil {
		_ = resp.Body.Close()
	}
}

// DeleteObject calls S3 DeleteObject.
func (c *S3Client) DeleteObject(ctx context.Context, bucket, key string) error {
	target := c.objectURL(bucket, key, nil)
	resp, err := c.doSigned(ctx, http.MethodDelete, target, nil, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	if resp.StatusCode >= 400 {
		return s3HTTPError("DeleteObject", resp)
	}
	return nil
}

// CopyObject copies srcKey to dstKey within bucket via x-amz-copy-source.
func (c *S3Client) CopyObject(ctx context.Context, bucket, srcKey, dstKey string) error {
	target := c.objectURL(bucket, dstKey, nil)
	copySource := "/" + bucket + "/" + strings.TrimPrefix(srcKey, "/")
	resp, err := c.doSigned(ctx, http.MethodPut, target, nil, map[string]string{
		"x-amz-copy-source": copySource,
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	if resp.StatusCode >= 400 {
		return s3HTTPError("CopyObject", resp)
	}
	return nil
}

func (c *S3Client) doSigned(ctx context.Context, method, target string, body []byte, extraHeaders map[string]string) (*http.Response, error) {
	var lastErr error
	backoff := 100 * time.Millisecond
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		var r io.Reader
		if len(body) > 0 {
			r = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, target, r)
		if err != nil {
			return nil, err
		}
		req.ContentLength = int64(len(body))
		for k, v := range extraHeaders {
			req.Header.Set(k, v)
		}
		if c.accessKeyID != "" && c.secretAccessKey != "" {
			c.signV4(req, body)
		}
		resp, err := c.httpClient.Do(req)
		if err == nil {
			if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
				lastErr = fmt.Errorf("s3 HTTP %d", resp.StatusCode)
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

// signV4 signs req with AWS Signature Version 4 (HMAC-SHA256).
func (c *S3Client) signV4(req *http.Request, body []byte) {
	now := c.now().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	payloadHash := sha256Hex(body)

	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-content-sha256", payloadHash)
	if c.sessionToken != "" {
		req.Header.Set("x-amz-security-token", c.sessionToken)
	}

	headers := map[string]string{
		"host":                 req.URL.Host,
		"x-amz-content-sha256": payloadHash,
		"x-amz-date":           amzDate,
	}
	if c.sessionToken != "" {
		headers["x-amz-security-token"] = c.sessionToken
	}
	if cs := req.Header.Get("x-amz-copy-source"); cs != "" {
		headers["x-amz-copy-source"] = cs
	}

	keys := make([]string, 0, len(headers))
	for k := range headers {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var canonHeaders strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&canonHeaders, "%s:%s\n", k, strings.TrimSpace(headers[k]))
	}
	signedHeaders := strings.Join(keys, ";")

	canonURI := req.URL.EscapedPath()
	if canonURI == "" {
		canonURI = "/"
	}
	canonQuery := canonicalQuery(req.URL.Query())
	canonRequest := strings.Join([]string{
		req.Method,
		canonURI,
		canonQuery,
		canonHeaders.String(),
		signedHeaders,
		payloadHash,
	}, "\n")

	scope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, c.region)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		sha256Hex([]byte(canonRequest)),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+c.secretAccessKey), dateStamp)
	kRegion := hmacSHA256(kDate, c.region)
	kService := hmacSHA256(kRegion, "s3")
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		c.accessKeyID, scope, signedHeaders, signature,
	))
}

func canonicalQuery(q url.Values) string {
	if len(q) == 0 {
		return ""
	}
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		vals := append([]string(nil), q[k]...)
		sort.Strings(vals)
		for _, v := range vals {
			parts = append(parts, awsEncode(k)+"="+awsEncode(v))
		}
	}
	return strings.Join(parts, "&")
}

func awsEncode(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(data))
	return mac.Sum(nil)
}

func s3HTTPError(op string, resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
	return fmt.Errorf("s3 %s HTTP %d: %s", op, resp.StatusCode, strings.TrimSpace(string(body)))
}
