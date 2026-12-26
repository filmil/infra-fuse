// SPDX-License-Identifier: Apache-2.0

package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

func TestExtractAuthCode(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    string
		wantErr string
	}{
		{
			name:  "raw code",
			input: "  4/0A-raw-code-123  \n",
			want:  "4/0A-raw-code-123",
		},
		{
			name:  "full loopback redirect URL",
			input: "http://127.0.0.1:8080/oauth2callback?state=state&code=4%2F0A-url-code&scope=https://www.googleapis.com/auth/drive\n",
			want:  "4/0A-url-code",
		},
		{
			name:  "query fragment",
			input: "state=abc&code=frag-code-99&scope=drive",
			want:  "frag-code-99",
		},
		{
			name:    "redirect URL with error",
			input:   "http://127.0.0.1:8080/oauth2callback?error=access_denied",
			wantErr: "access_denied",
		},
		{
			name:    "redirect URL with error description",
			input:   "http://127.0.0.1:8080/oauth2callback?error=access_denied&error_description=user+cancelled",
			wantErr: "user cancelled",
		},
		{
			name:    "redirect URL missing code",
			input:   "http://127.0.0.1:8080/oauth2callback?state=state",
			wantErr: "does not contain a code",
		},
		{
			name:    "empty input",
			input:   "   \n",
			wantErr: "empty verification code",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := extractAuthCode(tc.input)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("extractAuthCode(%q) err = %v, want substring %q", tc.input, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("extractAuthCode(%q) unexpected error: %v", tc.input, err)
			}
			if got != tc.want {
				t.Fatalf("extractAuthCode(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestHeadlessAuthCodeFlowWithRedirectURL(t *testing.T) {
	var gotRedirectURI string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		gotRedirectURI = r.Form.Get("redirect_uri")
		if got := r.Form.Get("code"); got != "pasted-url-code" {
			t.Errorf("code = %q, want pasted-url-code", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  "headless-url-access",
			"refresh_token": "headless-url-refresh",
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
	browserCalled := false
	mgr := NewManager(Options{
		Config:    cfg,
		State:     config.EmptyState(),
		StatePath: statePath,
		Headless:  true,
		Stdin:     strings.NewReader("http://127.0.0.1:8080/oauth2callback?state=state&code=pasted-url-code&scope=drive\n"),
		Stdout:    &out,
		OpenBrowser: func(browser, targetURL string) error {
			browserCalled = true
			return nil
		},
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
	if browserCalled {
		t.Fatalf("OpenBrowser must not be called in headless mode")
	}
	if gotRedirectURI != "http://127.0.0.1:8080/oauth2callback" {
		t.Fatalf("redirect_uri = %q, want http://127.0.0.1:8080/oauth2callback", gotRedirectURI)
	}
	if strings.Contains(out.String(), "urn:ietf:wg:oauth:2.0:oob") {
		t.Fatalf("headless auth URL must not use deprecated OOB redirect URI:\n%s", out.String())
	}
	tok, err := ts.Token()
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	if tok.AccessToken != "headless-url-access" {
		t.Fatalf("AccessToken = %q, want headless-url-access", tok.AccessToken)
	}
}

func TestAutoHeadlessEnvironmentSkipsBrowser(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if got := r.Form.Get("code"); got != "auto-headless-code" {
			t.Errorf("code = %q, want auto-headless-code", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  "auto-access",
			"refresh_token": "auto-refresh",
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	defer srv.Close()

	cfg := config.Default(false)
	cfg.ClientID = "cid"
	cfg.ClientSecret = "csec"
	var out bytes.Buffer
	browserCalled := false
	mgr := NewManager(Options{
		Config:      cfg,
		State:       config.EmptyState(),
		Headless:    false,
		HeadlessEnv: func() bool { return true },
		Stdin:       strings.NewReader("http://127.0.0.1:8080/oauth2callback?code=auto-headless-code\n"),
		Stdout:      &out,
		OpenBrowser: func(browser, targetURL string) error {
			browserCalled = true
			return nil
		},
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
	if browserCalled {
		t.Fatalf("OpenBrowser must not be called when HeadlessEnv is true")
	}
	tok, err := ts.Token()
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	if tok.AccessToken != "auto-access" {
		t.Fatalf("AccessToken = %q, want auto-access", tok.AccessToken)
	}
}

func TestLoopbackFallsBackToManualPromptWhenBrowserFails(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if got := r.Form.Get("code"); got != "fallback-code" {
			t.Errorf("code = %q, want fallback-code", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  "fallback-access",
			"refresh_token": "fallback-refresh",
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	defer srv.Close()

	cfg := config.Default(false)
	cfg.ClientID = "cid"
	cfg.ClientSecret = "csec"
	var out bytes.Buffer
	mgr := NewManager(Options{
		Config:      cfg,
		State:       config.EmptyState(),
		Headless:    false,
		HeadlessEnv: func() bool { return false },
		Port:        18923,
		Stdin:       strings.NewReader("http://127.0.0.1:18923/oauth2callback?code=fallback-code\n"),
		Stdout:      &out,
		OpenBrowser: func(browser, targetURL string) error {
			return errors.New("no browser installed")
		},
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
	if tok.AccessToken != "fallback-access" {
		t.Fatalf("AccessToken = %q, want fallback-access", tok.AccessToken)
	}
}
