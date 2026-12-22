// SPDX-License-Identifier: Apache-2.0

package driveapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestHTTPClientRetryAndResourceKeys(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if got := r.Header.Get("X-Goog-Drive-Resource-Keys"); got != "f1/keyA" {
			t.Errorf("X-Goog-Drive-Resource-Keys = %q, want f1/keyA", got)
		}
		if n == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"code":429,"errors":[{"reason":"rateLimitExceeded"}]}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":       "f1",
			"name":     "report.pdf",
			"mimeType": "application/pdf",
			"size":     "42",
		})
	}))
	defer srv.Close()

	c := NewHTTPClient(HTTPClientOptions{
		HTTPClient: srv.Client(),
		BaseURL:    srv.URL,
		MaxRetries: 3,
	})
	file, err := c.GetFile(context.Background(), "f1", []ResourceKeyPair{{ID: "f1", Key: "keyA"}})
	if err != nil {
		t.Fatalf("GetFile: %v", err)
	}
	if file.Name != "report.pdf" {
		t.Fatalf("Name = %q, want report.pdf", file.Name)
	}
	sz, ok := file.SizeInt64()
	if !ok || sz != 42 {
		t.Fatalf("Size = (%d, %v), want (42, true)", sz, ok)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
}

func TestHTTPClientDownloadRangeAndNotFound(t *testing.T) {
	payload := []byte("0123456789abcdef")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/files/missing" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if rng := r.Header.Get("Range"); rng != "bytes=4-9" {
			t.Errorf("Range = %q, want bytes=4-9", rng)
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[4:10])
	}))
	defer srv.Close()

	c := NewHTTPClient(HTTPClientOptions{HTTPClient: srv.Client(), BaseURL: srv.URL})
	got, err := c.DownloadRange(context.Background(), "f1", 4, 6, nil)
	if err != nil {
		t.Fatalf("DownloadRange: %v", err)
	}
	if !bytes.Equal(got, []byte("456789")) {
		t.Fatalf("DownloadRange = %q, want 456789", string(got))
	}
	if _, err := c.GetFile(context.Background(), "missing", nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetFile(missing) err = %v, want ErrNotFound", err)
	}
}
