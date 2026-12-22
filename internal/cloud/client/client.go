// SPDX-License-Identifier: Apache-2.0

// Package client implements pure-Go S3-compatible (AWS S3, Cloudflare R2,
// MinIO) and Google Cloud Storage object-storage backends for cloud-fuse.
package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/filmil/infra-fuse/internal/cloud/config"
)

// ErrNotFound indicates a remote bucket or object does not exist.
var ErrNotFound = errors.New("cloud: object not found")

// ObjectInfo describes one remote object or virtual directory prefix.
type ObjectInfo struct {
	Key         string
	Name        string
	IsDir       bool
	Size        int64
	ModTime     time.Time
	ETag        string
	ContentType string
}

// ListResult holds direct child prefixes (directories) and objects under one
// bucket prefix.
type ListResult struct {
	Dirs    []string
	Objects []ObjectInfo
}

// ObjectStore abstracts S3, R2, and GCS operations for cloud-fuse Engine and tests.
type ObjectStore interface {
	// ListBuckets returns the bucket names accessible under this profile.
	ListBuckets(ctx context.Context) ([]string, error)
	// ListObjects lists direct child prefixes and objects under bucket/prefix using delimiter "/".
	ListObjects(ctx context.Context, bucket, prefix string) (*ListResult, error)
	// StatObject retrieves metadata for a single object key.
	StatObject(ctx context.Context, bucket, key string) (*ObjectInfo, error)
	// GetObject streams the full object into dst.
	GetObject(ctx context.Context, bucket, key string, dst io.Writer) (int64, error)
	// GetObjectRange fetches inclusive byte range [start, end] of bucket/key.
	GetObjectRange(ctx context.Context, bucket, key string, start, end int64) ([]byte, error)
	// PutObject uploads r (of size bytes) to bucket/key, using multipart upload
	// when size exceeds the profile's multipart threshold.
	PutObject(ctx context.Context, bucket, key string, r io.Reader, size int64) error
	// DeleteObject deletes bucket/key.
	DeleteObject(ctx context.Context, bucket, key string) error
	// CopyObject copies srcKey to dstKey within bucket.
	CopyObject(ctx context.Context, bucket, srcKey, dstKey string) error
}

// New constructs an ObjectStore for profile using S3/R2 or GCS backends.
func New(ctx context.Context, profile *config.ProfileConfig, customHTTP *http.Client) (ObjectStore, error) {
	switch profile.Provider {
	case config.ProviderS3, config.ProviderR2:
		return NewS3Client(profile, customHTTP)
	case config.ProviderGCS:
		return NewGCSClient(ctx, profile, customHTTP)
	default:
		return nil, fmt.Errorf("cloud: unsupported provider %q", profile.Provider)
	}
}
