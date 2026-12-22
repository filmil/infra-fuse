// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/filmil/infra-fuse/internal/dropbox/config"
)

func TestHTTPClientCRUDAndRangeDownload(t *testing.T) {
	files := map[string][]byte{
		"/docs/readme.txt": []byte("0123456789abcdef"),
	}
	folders := map[string]bool{
		"/docs": true,
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/2/users/get_current_account":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"account_id": "dbid:123",
				"email":      "alice@example.com",
				"name":       map[string]string{"display_name": "Alice"},
			})
		case "/2/files/list_folder":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entries": []map[string]any{
					{".tag": "folder", "id": "id:docs", "name": "docs", "path_lower": "/docs", "path_display": "/docs"},
				},
				"cursor":   "cur-1",
				"has_more": true,
			})
		case "/2/files/list_folder/continue":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"entries": []map[string]any{
					{".tag": "file", "id": "id:readme", "name": "readme.txt", "path_lower": "/docs/readme.txt", "path_display": "/docs/readme.txt", "size": len(files["/docs/readme.txt"])},
				},
				"cursor":   "cur-2",
				"has_more": false,
			})
		case "/2/files/get_metadata":
			var req struct {
				Path string `json:"path"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			if data, ok := files[req.Path]; ok {
				_ = json.NewEncoder(w).Encode(map[string]any{
					".tag": "file", "id": "id:" + req.Path, "name": req.Path[strings.LastIndex(req.Path, "/")+1:],
					"path_lower": strings.ToLower(req.Path), "path_display": req.Path, "size": len(data),
				})
				return
			}
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, `{"error_summary":"path/not_found/"}`)
		case "/2/files/download":
			var arg struct {
				Path string `json:"path"`
			}
			_ = json.Unmarshal([]byte(r.Header.Get("Dropbox-API-Arg")), &arg)
			data, ok := files[arg.Path]
			if !ok {
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `{"error_summary":"path/not_found/"}`)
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
		case "/2/files/upload":
			var arg struct {
				Path string `json:"path"`
			}
			_ = json.Unmarshal([]byte(r.Header.Get("Dropbox-API-Arg")), &arg)
			payload, _ := io.ReadAll(r.Body)
			files[arg.Path] = payload
			_ = json.NewEncoder(w).Encode(map[string]any{
				".tag": "file", "id": "id:" + arg.Path, "name": arg.Path[strings.LastIndex(arg.Path, "/")+1:],
				"path_lower": strings.ToLower(arg.Path), "path_display": arg.Path, "size": len(payload),
			})
		case "/2/files/create_folder_v2":
			var req struct {
				Path string `json:"path"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			folders[req.Path] = true
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"id": "id:" + req.Path, "name": req.Path[strings.LastIndex(req.Path, "/")+1:],
					"path_lower": strings.ToLower(req.Path), "path_display": req.Path,
				},
			})
		case "/2/files/move_v2":
			var req struct {
				FromPath string `json:"from_path"`
				ToPath   string `json:"to_path"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			files[req.ToPath] = files[req.FromPath]
			delete(files, req.FromPath)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					".tag": "file", "id": "id:" + req.ToPath, "name": req.ToPath[strings.LastIndex(req.ToPath, "/")+1:],
					"path_lower": strings.ToLower(req.ToPath), "path_display": req.ToPath, "size": len(files[req.ToPath]),
				},
			})
		case "/2/files/delete_v2":
			var req struct {
				Path string `json:"path"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			delete(files, req.Path)
			delete(folders, req.Path)
			_ = json.NewEncoder(w).Encode(map[string]any{})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	acct := &config.AccountConfig{
		Name:           "personal",
		AccessToken:    "test-token",
		APIBaseURL:     srv.URL,
		ContentBaseURL: srv.URL,
	}
	ts, err := BuildTokenSource(context.Background(), acct, srv.Client())
	if err != nil {
		t.Fatalf("BuildTokenSource: %v", err)
	}
	c := NewHTTPClient(HTTPClientOptions{
		TokenSource:    ts,
		APIBaseURL:     srv.URL,
		ContentBaseURL: srv.URL,
		HTTPClient:     srv.Client(),
	})

	info, err := c.GetCurrentAccount(context.Background())
	if err != nil || info.Email != "alice@example.com" {
		t.Fatalf("GetCurrentAccount = (%+v, %v)", info, err)
	}
	listed, err := c.ListFolder(context.Background(), "", false)
	if err != nil || len(listed.Entries) != 2 || listed.Cursor != "cur-2" {
		t.Fatalf("ListFolder = (%+v, %v)", listed, err)
	}
	var buf bytes.Buffer
	if _, err := c.Download(context.Background(), "/docs/readme.txt", &buf); err != nil || buf.String() != "0123456789abcdef" {
		t.Fatalf("Download = (%q, %v)", buf.String(), err)
	}
	part, err := c.DownloadRange(context.Background(), "/docs/readme.txt", 4, 9)
	if err != nil || string(part) != "456789" {
		t.Fatalf("DownloadRange = (%q, %v)", string(part), err)
	}
	if _, err := c.CreateFolder(context.Background(), "/notes"); err != nil {
		t.Fatalf("CreateFolder: %v", err)
	}
	if _, err := c.Upload(context.Background(), "/notes/a.txt", strings.NewReader("hello"), 5); err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if _, err := c.Move(context.Background(), "/notes/a.txt", "/notes/b.txt"); err != nil {
		t.Fatalf("Move: %v", err)
	}
	if err := c.Delete(context.Background(), "/notes/b.txt"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := c.GetMetadata(context.Background(), "/notes/b.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}
