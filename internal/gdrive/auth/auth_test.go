// SPDX-License-Identifier: Apache-2.0

package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/filmil/infra-fuse/internal/gdrive/config"
	"golang.org/x/oauth2"
)

func TestRefreshPersistsAccessToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Errorf("ParseForm: %v", err)
		}
		if got := r.Form.Get("refresh_token"); got != "old-refresh" {
			t.Errorf("refresh_token = %q, want old-refresh", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "fresh-access-token",
			"token_type":   "Bearer",
			"expires_in":   3600,
		})
	}))
	defer srv.Close()

	statePath := filepath.Join(t.TempDir(), "state")
	cfg := config.Default(false)
	cfg.ClientID = "cid"
	cfg.ClientSecret = "csec"
	st := config.EmptyState()
	st.RefreshToken = "old-refresh"

	mgr := NewManager(Options{
		Config:    cfg,
		State:     st,
		StatePath: statePath,
		Endpoint: oauth2.Endpoint{
			AuthURL:  srv.URL + "/auth",
			TokenURL: srv.URL + "/token",
		},
		HTTPClient: srv.Client(),
	})

	ts, err := mgr.EnsureAuthorized(context.Background())
	if err != nil {
		t.Fatalf("EnsureAuthorized: %v", err)
	}
	tok, err := ts.Token()
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	if tok.AccessToken != "fresh-access-token" {
		t.Fatalf("AccessToken = %q, want fresh-access-token", tok.AccessToken)
	}

	reloaded, err := config.LoadStateFile(statePath)
	if err != nil {
		t.Fatalf("LoadStateFile: %v", err)
	}
	if reloaded.LastAccessToken != "fresh-access-token" || reloaded.RefreshToken != "old-refresh" {
		t.Fatalf("persisted state mismatch: %+v", reloaded)
	}
}

func TestHeadlessAuthCodeFlow(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if got := r.Form.Get("code"); got != "secret-code-123" {
			t.Errorf("code = %q, want secret-code-123", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  "initial-access",
			"refresh_token": "initial-refresh",
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	defer srv.Close()

	statePath := filepath.Join(t.TempDir(), "state")
	cfg := config.Default(false)
	cfg.ClientID = "cid"
	cfg.ClientSecret = "csec"
	var out bytes.Buffer
	mgr := NewManager(Options{
		Config:    cfg,
		State:     config.EmptyState(),
		StatePath: statePath,
		Headless:  true,
		Stdin:     strings.NewReader("secret-code-123\n"),
		Stdout:    &out,
		Endpoint: oauth2.Endpoint{
			AuthURL:  srv.URL + "/auth",
			TokenURL: srv.URL + "/token",
		},
		HTTPClient: srv.Client(),
	})

	ts, err := mgr.EnsureAuthorized(context.Background())
	if err != nil {
		t.Fatalf("EnsureAuthorized: %v", err)
	}
	tok, err := ts.Token()
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	if tok.AccessToken != "initial-access" {
		t.Fatalf("AccessToken = %q, want initial-access", tok.AccessToken)
	}
	reloaded, err := config.LoadStateFile(statePath)
	if err != nil {
		t.Fatalf("LoadStateFile: %v", err)
	}
	if reloaded.RefreshToken != "initial-refresh" {
		t.Fatalf("RefreshToken = %q, want initial-refresh", reloaded.RefreshToken)
	}
}

func TestGAEProxyRefresh(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %q, want GET", r.Method)
		}
		if r.URL.Path != "/refreshtoken" {
			t.Errorf("path = %q, want /refreshtoken", r.URL.Path)
		}
		if got := r.URL.Query().Get("token"); got != "gae-refresh" {
			t.Errorf("token query = %q, want gae-refresh", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "gae-access-token",
			"refresh_date": time.Now().UTC().Format(time.RFC3339Nano),
		})
	}))
	defer srv.Close()

	statePath := filepath.Join(t.TempDir(), "state")
	cfg := config.Default(false)
	st := config.EmptyState()
	st.RefreshToken = "gae-refresh"
	st.AccessTokenDate = time.Now().Add(-2 * time.Hour)

	mgr := NewManager(Options{
		Config:      cfg,
		State:       st,
		StatePath:   statePath,
		GAEProxyURL: srv.URL,
		HTTPClient:  srv.Client(),
	})
	ts, err := mgr.EnsureAuthorized(context.Background())
	if err != nil {
		t.Fatalf("EnsureAuthorized: %v", err)
	}
	tok, err := ts.Token()
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	if tok.AccessToken != "gae-access-token" {
		t.Fatalf("AccessToken = %q, want gae-access-token", tok.AccessToken)
	}
}

func TestGAEProxyInitialAuthFlow(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/gettokens" {
			t.Errorf("path = %q, want /gettokens", r.URL.Path)
		}
		reqID := r.URL.Query().Get("requestid")
		if reqID == "" {
			t.Errorf("missing requestid query parameter")
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"request_id":    reqID,
			"refresh_token": "gae-new-refresh",
			"access_token":  "gae-new-access",
			"refresh_date":  time.Now().UTC().Format(time.RFC3339Nano),
		})
	}))
	defer srv.Close()

	statePath := filepath.Join(t.TempDir(), "state")
	cfg := config.Default(false)
	var out bytes.Buffer
	mgr := NewManager(Options{
		Config:      cfg,
		State:       config.EmptyState(),
		StatePath:   statePath,
		Headless:    true,
		Stdout:      &out,
		GAEProxyURL: srv.URL,
		HTTPClient:  srv.Client(),
	})
	ts, err := mgr.EnsureAuthorized(context.Background())
	if err != nil {
		t.Fatalf("EnsureAuthorized: %v", err)
	}
	tok, err := ts.Token()
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	if tok.AccessToken != "gae-new-access" {
		t.Fatalf("AccessToken = %q, want gae-new-access", tok.AccessToken)
	}
	reloaded, err := config.LoadStateFile(statePath)
	if err != nil {
		t.Fatalf("LoadStateFile: %v", err)
	}
	if reloaded.RefreshToken != "gae-new-refresh" || reloaded.LastAccessToken != "gae-new-access" {
		t.Fatalf("persisted GAE state mismatch: %+v", reloaded)
	}
}

func TestTokenHelperAuthAndServiceAccountRetained(t *testing.T) {
	dir := t.TempDir()
	helperPath := filepath.Join(dir, "print-token.sh")
	if err := os.WriteFile(helperPath, []byte("#!/bin/sh\nprintf 'helper-token-%s\\n' \"$INFRA_FUSE_ACCOUNT\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}

	cfg := config.Default(false)
	cfg.TokenHelper = helperPath
	cfg.TokenHelperTimeoutSec = 10
	cfg.TokenHelperTTLSec = 600

	mgr := NewManager(Options{
		Config:       cfg,
		AccountLabel: "work@example.com",
	})
	ts, err := mgr.EnsureAuthorized(context.Background())
	if err != nil {
		t.Fatalf("EnsureAuthorized(token_helper): %v", err)
	}
	tok, err := ts.Token()
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	if tok.AccessToken != "helper-token-work@example.com" {
		t.Fatalf("AccessToken = %q, want helper-token-work@example.com", tok.AccessToken)
	}

	// Verify service account path still routes to service account auth when TokenHelper is unset.
	saCfg := config.Default(false)
	saCfg.ServiceAccountCredentialsPath = filepath.Join(dir, "nonexistent-sa.json")
	saMgr := NewManager(Options{Config: saCfg})
	_, err = saMgr.EnsureAuthorized(context.Background())
	if err == nil || !strings.Contains(err.Error(), "service account credentials") {
		t.Fatalf("expected service account credential error, got: %v", err)
	}
}
