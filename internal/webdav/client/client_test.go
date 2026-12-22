// SPDX-License-Identifier: Apache-2.0

package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/filmil/infra-fuse/internal/webdav/config"
)

func newTestWebDAVServer(t *testing.T, wantUser, wantPass string) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	files := map[string][]byte{
		"/hello.txt": []byte("0123456789abcdef"),
	}
	dirs := map[string]bool{
		"/":     true,
		"/docs": true,
	}
	const prefix = "/dav"

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if wantUser != "" {
			u, p, ok := r.BasicAuth()
			if !ok || u != wantUser || p != wantPass {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}
		rel := strings.TrimPrefix(r.URL.Path, prefix)
		rel = path.Clean("/" + rel)

		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case "PROPFIND":
			depth := r.Header.Get("Depth")
			var b strings.Builder
			b.WriteString(`<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">`)
			writeEntry := func(p string, isDir bool, sz int) {
				href := prefix + p
				if isDir && !strings.HasSuffix(href, "/") {
					href += "/"
				}
				rt := ""
				if isDir {
					rt = "<D:collection/>"
				}
				fmt.Fprintf(&b, `<D:response><D:href>%s</D:href><D:propstat><D:prop><D:resourcetype>%s</D:resourcetype><D:getcontentlength>%d</D:getcontentlength><D:getlastmodified>%s</D:getlastmodified><D:getetag>"e-%d"</D:getetag></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`,
					href, rt, sz, time.Now().UTC().Format(http.TimeFormat), sz)
			}
			if dirs[rel] {
				writeEntry(rel, true, 0)
				if depth == "1" {
					for d := range dirs {
						if d != rel && path.Dir(d) == rel {
							writeEntry(d, true, 0)
						}
					}
					for f, data := range files {
						if path.Dir(f) == rel {
							writeEntry(f, false, len(data))
						}
					}
				}
			} else if data, ok := files[rel]; ok {
				writeEntry(rel, false, len(data))
			} else {
				http.NotFound(w, r)
				return
			}
			b.WriteString(`</D:multistatus>`)
			w.WriteHeader(http.StatusMultiStatus)
			_, _ = io.WriteString(w, b.String())
		case http.MethodGet:
			data, ok := files[rel]
			if !ok {
				http.NotFound(w, r)
				return
			}
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				parts := strings.Split(strings.TrimPrefix(rng, "bytes="), "-")
				start, _ := strconv.Atoi(parts[0])
				end, _ := strconv.Atoi(parts[1])
				if end >= len(data) {
					end = len(data) - 1
				}
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(data[start : end+1])
				return
			}
			_, _ = w.Write(data)
		case http.MethodPut:
			payload, _ := io.ReadAll(r.Body)
			files[rel] = payload
			w.WriteHeader(http.StatusCreated)
		case "MKCOL":
			dirs[rel] = true
			w.WriteHeader(http.StatusCreated)
		case http.MethodDelete:
			delete(files, rel)
			delete(dirs, rel)
			w.WriteHeader(http.StatusNoContent)
		case "MOVE":
			dstURL, _ := url.Parse(r.Header.Get("Destination"))
			dstRel := path.Clean("/" + strings.TrimPrefix(dstURL.Path, prefix))
			data, ok := files[rel]
			if !ok {
				http.NotFound(w, r)
				return
			}
			delete(files, rel)
			files[dstRel] = data
			w.WriteHeader(http.StatusCreated)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
}

func TestWebDAVClientCRUDAndRange(t *testing.T) {
	srv := newTestWebDAVServer(t, "alice", "s3cr3t")
	defer srv.Close()

	pwFile := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(pwFile, []byte("s3cr3t\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	c, err := NewHTTPClient(&config.MountConfig{
		Name:         "nas",
		URL:          srv.URL + "/dav",
		Username:     "alice",
		PasswordFile: pwFile,
	}, srv.Client())
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}

	ctx := context.Background()
	if err := c.Probe(ctx); err != nil {
		t.Fatalf("Probe: %v", err)
	}
	entries, err := c.ListDir(ctx, "/")
	if err != nil || len(entries) != 2 {
		t.Fatalf("ListDir(/) = (%+v, %v), want 2", entries, err)
	}
	var buf bytes.Buffer
	if _, err := c.Download(ctx, "/hello.txt", &buf); err != nil || buf.String() != "0123456789abcdef" {
		t.Fatalf("Download = (%q, %v)", buf.String(), err)
	}
	rng, err := c.DownloadRange(ctx, "/hello.txt", 2, 7)
	if err != nil || string(rng) != "234567" {
		t.Fatalf("DownloadRange = (%q, %v)", string(rng), err)
	}
	if err := c.Mkdir(ctx, "/notes"); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	if err := c.Upload(ctx, "/notes/a.txt", strings.NewReader("hi dav"), 6); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if err := c.Move(ctx, "/notes/a.txt", "/notes/b.txt"); err != nil {
		t.Fatalf("Move: %v", err)
	}
	if err := c.Delete(ctx, "/notes/b.txt"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := c.Stat(ctx, "/notes/b.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after Delete, got %v", err)
	}
}
