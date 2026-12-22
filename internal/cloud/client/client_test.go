// SPDX-License-Identifier: Apache-2.0

package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/filmil/infra-fuse/internal/cloud/config"
)

func TestS3ClientSigV4CRUDMultipartAndRange(t *testing.T) {
	var mu sync.Mutex
	objects := map[string][]byte{
		"assets/hello.txt": []byte("0123456789abcdef"),
	}
	uploads := map[string]map[int][]byte{}
	var sawSigV4 bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			sawSigV4 = true
		}
		mu.Lock()
		defer mu.Unlock()
		trimmed := strings.TrimPrefix(r.URL.Path, "/")
		if trimmed == "" {
			_, _ = io.WriteString(w, `<ListAllMyBucketsResult><Buckets><Bucket><Name>assets</Name></Bucket></Buckets></ListAllMyBucketsResult>`)
			return
		}
		bucket, key, _ := strings.Cut(trimmed, "/")
		if key == "" && r.URL.Query().Get("list-type") == "2" {
			prefix := r.URL.Query().Get("prefix")
			var b strings.Builder
			b.WriteString(`<ListBucketResult><IsTruncated>false</IsTruncated>`)
			for k, v := range objects {
				if !strings.HasPrefix(k, bucket+"/") {
					continue
				}
				rel := strings.TrimPrefix(k, bucket+"/")
				if !strings.HasPrefix(rel, prefix) {
					continue
				}
				fmt.Fprintf(&b, `<Contents><Key>%s</Key><Size>%d</Size><ETag>"e1"</ETag><LastModified>%s</LastModified></Contents>`,
					rel, len(v), time.Now().UTC().Format(time.RFC3339))
			}
			b.WriteString(`</ListBucketResult>`)
			_, _ = io.WriteString(w, b.String())
			return
		}
		fullKey := bucket + "/" + key
		switch r.Method {
		case http.MethodPost:
			if r.URL.Query().Has("uploads") {
				uploads["up-1"] = map[int][]byte{}
				_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><UploadId>up-1</UploadId></InitiateMultipartUploadResult>`)
				return
			}
			if uid := r.URL.Query().Get("uploadId"); uid != "" {
				var combined bytes.Buffer
				for i := 1; i <= len(uploads[uid]); i++ {
					combined.Write(uploads[uid][i])
				}
				objects[fullKey] = combined.Bytes()
				delete(uploads, uid)
				_, _ = io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"mp1"</ETag></CompleteMultipartUploadResult>`)
				return
			}
		case http.MethodHead:
			data, ok := objects[fullKey]
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("ETag", `"e1"`)
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		case http.MethodGet:
			data, ok := objects[fullKey]
			if !ok {
				http.NotFound(w, r)
				return
			}
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				parts := strings.Split(strings.TrimPrefix(rng, "bytes="), "-")
				s, _ := strconv.Atoi(parts[0])
				e, _ := strconv.Atoi(parts[1])
				if e >= len(data) {
					e = len(data) - 1
				}
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(data[s : e+1])
				return
			}
			_, _ = w.Write(data)
		case http.MethodPut:
			if src := r.Header.Get("x-amz-copy-source"); src != "" {
				srcKey := strings.TrimPrefix(src, "/")
				objects[fullKey] = append([]byte(nil), objects[srcKey]...)
				_, _ = io.WriteString(w, `<CopyObjectResult><ETag>"c1"</ETag></CopyObjectResult>`)
				return
			}
			if uid := r.URL.Query().Get("uploadId"); uid != "" {
				pn, _ := strconv.Atoi(r.URL.Query().Get("partNumber"))
				body, _ := io.ReadAll(r.Body)
				uploads[uid][pn] = body
				w.Header().Set("ETag", fmt.Sprintf(`"p%d"`, pn))
				return
			}
			body, _ := io.ReadAll(r.Body)
			objects[fullKey] = body
		case http.MethodDelete:
			delete(objects, fullKey)
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()

	secFile := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(secFile, []byte("secret-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := NewS3Client(&config.ProfileConfig{
		Name:                "r2",
		Provider:            config.ProviderR2,
		Endpoint:            srv.URL,
		Region:              "auto",
		PathStyle:           true,
		AccessKeyID:         "AKIA_TEST",
		SecretAccessKeyFile: secFile,
	}, srv.Client())
	if err != nil {
		t.Fatalf("NewS3Client: %v", err)
	}
	// Force small multipart threshold/part size in test to exercise multipart path cleanly.
	c.multipartThreshold = 10
	c.multipartPartSize = 6

	ctx := context.Background()
	buckets, err := c.ListBuckets(ctx)
	if err != nil || len(buckets) != 1 || buckets[0] != "assets" {
		t.Fatalf("ListBuckets = (%v, %v)", buckets, err)
	}
	if !sawSigV4 {
		t.Fatalf("expected AWS4-HMAC-SHA256 Authorization header")
	}
	part, err := c.GetObjectRange(ctx, "assets", "hello.txt", 3, 8)
	if err != nil || string(part) != "345678" {
		t.Fatalf("GetObjectRange = (%q, %v)", string(part), err)
	}
	// Trigger multipart upload (> 10 bytes).
	if err := c.PutObject(ctx, "assets", "big.bin", strings.NewReader("0123456789ABCDEF"), 16); err != nil {
		t.Fatalf("PutObject(multipart): %v", err)
	}
	var got bytes.Buffer
	if _, err := c.GetObject(ctx, "assets", "big.bin", &got); err != nil || got.String() != "0123456789ABCDEF" {
		t.Fatalf("GetObject(big.bin) = (%q, %v)", got.String(), err)
	}
	if err := c.CopyObject(ctx, "assets", "big.bin", "big2.bin"); err != nil {
		t.Fatalf("CopyObject: %v", err)
	}
	if err := c.DeleteObject(ctx, "assets", "big.bin"); err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}
	if _, err := c.StatObject(ctx, "assets", "big.bin"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after Delete, got %v", err)
	}
}

func TestGCSClientCRUDAndRange(t *testing.T) {
	var mu sync.Mutex
	objects := map[string][]byte{"b1/a.txt": []byte("hello gcs world")}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer gcs-tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.URL.Path == "/storage/v1/b":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]string{{"name": "b1"}},
			})
		case r.URL.Path == "/storage/v1/b/b1/o" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"prefixes": []string{"sub/"},
				"items":    []map[string]any{{"name": "a.txt", "size": strconv.Itoa(len(objects["b1/a.txt"])), "etag": "e1"}},
			})
		case r.URL.Path == "/upload/storage/v1/b/b1/o" && r.Method == http.MethodPost:
			name := r.URL.Query().Get("name")
			payload, _ := io.ReadAll(r.Body)
			objects["b1/"+name] = payload
			_ = json.NewEncoder(w).Encode(map[string]string{"name": name})
		case strings.HasPrefix(r.URL.Path, "/storage/v1/b/b1/o/"):
			name := strings.TrimPrefix(r.URL.Path, "/storage/v1/b/b1/o/")
			if r.Method == http.MethodDelete {
				delete(objects, "b1/"+name)
				w.WriteHeader(http.StatusNoContent)
				return
			}
			data, ok := objects["b1/"+name]
			if !ok {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
					parts := strings.Split(strings.TrimPrefix(rng, "bytes="), "-")
					s, _ := strconv.Atoi(parts[0])
					e, _ := strconv.Atoi(parts[1])
					if e >= len(data) {
						e = len(data) - 1
					}
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(data[s : e+1])
					return
				}
				_, _ = w.Write(data)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"name": name, "size": strconv.Itoa(len(data)), "etag": "e1"})
		}
	}))
	defer srv.Close()

	helper := filepath.Join(t.TempDir(), "tok.sh")
	if err := os.WriteFile(helper, []byte("#!/bin/sh\necho gcs-tok\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	c, err := NewGCSClient(context.Background(), &config.ProfileConfig{
		Name:        "gcp",
		Provider:    config.ProviderGCS,
		Endpoint:    srv.URL,
		ProjectID:   "proj-1",
		TokenHelper: helper,
	}, srv.Client())
	if err != nil {
		t.Fatalf("NewGCSClient: %v", err)
	}
	ctx := context.Background()
	buckets, err := c.ListBuckets(ctx)
	if err != nil || len(buckets) != 1 || buckets[0] != "b1" {
		t.Fatalf("ListBuckets = (%v, %v)", buckets, err)
	}
	listed, err := c.ListObjects(ctx, "b1", "")
	if err != nil || len(listed.Dirs) != 1 || len(listed.Objects) != 1 {
		t.Fatalf("ListObjects = (%+v, %v)", listed, err)
	}
	part, err := c.GetObjectRange(ctx, "b1", "a.txt", 6, 8)
	if err != nil || string(part) != "gcs" {
		t.Fatalf("GetObjectRange = (%q, %v)", string(part), err)
	}
	if err := c.PutObject(ctx, "b1", "new.txt", strings.NewReader("uploaded"), 8); err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	if err := c.DeleteObject(ctx, "b1", "new.txt"); err != nil {
		t.Fatalf("DeleteObject: %v", err)
	}
}
