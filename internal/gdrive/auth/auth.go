// SPDX-License-Identifier: Apache-2.0

// Package auth manages Google Drive OAuth2 desktop, loopback, headless,
// device, service account, and legacy GAE proxy credentials, persisting
// refreshed tokens in the google-drive-ocamlfuse state file format.
package auth

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/filmil/infra-fuse/internal/gdrive/config"
	"github.com/filmil/infra-fuse/pkg/tokenhelper"
	"github.com/golang/glog"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

const (
	// DriveScope is the default full Google Drive API scope.
	DriveScope = "https://www.googleapis.com/auth/drive"
	// DeviceScope is the restricted scope required by OAuth2 for Devices.
	DeviceScope = "https://www.googleapis.com/auth/drive.file"
	// GAEProxyMode is the sentinel value used in google-drive-ocamlfuse configs
	// that delegate OAuth token refresh to the GAE proxy.
	GAEProxyMode = "gaeproxy"
	// defaultGAEProxyURL is the legacy GAE proxy base URL.
	defaultGAEProxyURL = "https://gd-ocaml-auth.appspot.com"
)

// Options configures credential acquisition and refresh behavior.
type Options struct {
	// Config holds the active gdrive-fuse configuration.
	Config *config.Config
	// State holds loaded persistent OAuth tokens and timestamps.
	State *config.State
	// StatePath is the file path where refreshed tokens are atomically saved.
	StatePath string
	// AccountLabel identifies the account passed to external token helpers via
	// the INFRA_FUSE_ACCOUNT environment variable.
	AccountLabel string
	// Headless prints the authorization URL and reads the code (or full
	// redirected callback URL) from Stdin without launching a browser.
	Headless bool
	// HeadlessEnv reports whether the current process has no graphical display
	// (defaults to checking DISPLAY and WAYLAND_DISPLAY on Linux). When true and
	// Browser is empty, interactive flows use headless mode automatically.
	HeadlessEnv func() bool
	// Device enables the OAuth2 device authorization grant flow.
	Device bool
	// Browser overrides the browser executable launched during desktop OAuth.
	Browser string
	// Port overrides Config.OAuth2LoopbackPort when > 0.
	Port int
	// Stdin supplies manual verification codes in headless mode (defaults to os.Stdin).
	Stdin io.Reader
	// Stdout receives interactive authorization prompts (defaults to os.Stdout).
	Stdout io.Writer
	// OpenBrowser launches url in browser (defaults to platform browser opener).
	OpenBrowser func(browser, targetURL string) error
	// Endpoint overrides Google's OAuth2 endpoints (for unit tests).
	Endpoint oauth2.Endpoint
	// GAEProxyURL overrides the GAE proxy base URL (for unit tests).
	GAEProxyURL string
	// HTTPClient overrides the base HTTP client used for token exchange/refresh.
	HTTPClient *http.Client
}

// Manager acquires and refreshes Google Drive OAuth2 tokens while persisting
// token updates to StatePath.
type Manager struct {
	opts Options
}

// NewManager creates an auth Manager from opts.
func NewManager(opts Options) *Manager {
	if opts.Stdin == nil {
		opts.Stdin = os.Stdin
	}
	if opts.Stdout == nil {
		opts.Stdout = os.Stdout
	}
	if opts.OpenBrowser == nil {
		opts.OpenBrowser = defaultOpenBrowser
	}
	if opts.HeadlessEnv == nil {
		opts.HeadlessEnv = defaultIsHeadlessEnv
	}
	if opts.Endpoint.AuthURL == "" {
		opts.Endpoint = google.Endpoint
	}
	if opts.GAEProxyURL == "" {
		opts.GAEProxyURL = defaultGAEProxyURL
	}
	return &Manager{opts: opts}
}

// EffectiveScope returns the OAuth2 scope selected by config and CLI flags.
func (m *Manager) EffectiveScope() string {
	if m.opts.Device {
		return DeviceScope
	}
	if m.opts.Config.Scope != "" {
		return m.opts.Config.Scope
	}
	return DriveScope
}

// EnsureAuthorized returns a live oauth2.TokenSource, running the appropriate
// interactive or service-account flow if no refresh token is stored yet.
func (m *Manager) EnsureAuthorized(ctx context.Context) (oauth2.TokenSource, error) {
	cfg := m.opts.Config
	if cfg == nil {
		return nil, errors.New("auth: nil config")
	}

	// 1. Generic external token helper command.
	if strings.TrimSpace(cfg.TokenHelper) != "" {
		return m.tokenHelperSource()
	}

	// 2. Service Account JWT credentials (retained alongside token helper).
	if cfg.ServiceAccountCredentialsPath != "" {
		return m.serviceAccountTokenSource(ctx)
	}

	// 2. GAE proxy mode (when client_id and client_secret are empty or "gaeproxy",
	// matching google-drive-ocamlfuse's gaeProxy.ml).
	if isGAEProxyMode(cfg) {
		if m.opts.State == nil {
			m.opts.State = config.EmptyState()
		}
		if m.opts.State.RefreshToken == "" {
			if err := m.runGAEProxyFlow(ctx); err != nil {
				return nil, err
			}
		}
		ts := &gaeProxyTokenSource{
			mgr:   m,
			state: m.opts.State,
		}
		if _, err := ts.Token(); err != nil {
			return nil, fmt.Errorf("auth: verifying GAE proxy token: %w", err)
		}
		return ts, nil
	}

	oauthCfg := m.oauth2Config()
	baseCtx := m.withHTTPClient(ctx)

	// 3. Obtain initial refresh token if absent.
	if m.opts.State == nil {
		m.opts.State = config.EmptyState()
	}
	if m.opts.State.RefreshToken == "" {
		var tok *oauth2.Token
		var err error
		if m.opts.Device {
			tok, err = m.runDeviceFlow(baseCtx, oauthCfg)
		} else {
			tok, err = m.runAuthCodeFlow(baseCtx, oauthCfg)
		}
		if err != nil {
			return nil, err
		}
		now := time.Now().UTC()
		m.opts.State.AuthRequestDate = now
		m.opts.State.LastAccessToken = tok.AccessToken
		if tok.RefreshToken != "" {
			m.opts.State.RefreshToken = tok.RefreshToken
		}
		m.opts.State.AccessTokenDate = now
		if err := m.saveState(); err != nil {
			return nil, fmt.Errorf("auth: saving state: %w", err)
		}
	}

	seed := &oauth2.Token{
		AccessToken:  m.opts.State.LastAccessToken,
		RefreshToken: m.opts.State.RefreshToken,
		TokenType:    "Bearer",
	}
	// If the saved access token is older than 50 minutes (or timestamp unknown),
	// force an immediate refresh on first use.
	if m.opts.State.LastAccessToken == "" || time.Since(m.opts.State.AccessTokenDate) > 50*time.Minute {
		seed.Expiry = time.Now().Add(-time.Minute)
	} else {
		seed.Expiry = m.opts.State.AccessTokenDate.Add(55 * time.Minute)
	}

	pts := &persistingTokenSource{
		mgr:   m,
		base:  oauthCfg.TokenSource(baseCtx, seed),
		state: m.opts.State,
	}
	// Validate credentials upfront.
	if _, err := pts.Token(); err != nil {
		return nil, fmt.Errorf("auth: verifying token: %w", err)
	}
	return pts, nil
}

// HTTPClient returns an *http.Client authorized by ts with configured connect
// timeouts.
func (m *Manager) HTTPClient(ctx context.Context, ts oauth2.TokenSource) *http.Client {
	dialTimeout := time.Duration(m.opts.Config.ConnectTimeoutMS) * time.Millisecond
	if dialTimeout <= 0 {
		dialTimeout = 5 * time.Second
	}
	baseTransport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   dialTimeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	if m.opts.HTTPClient != nil && m.opts.HTTPClient.Transport != nil {
		return &http.Client{
			Transport: &oauth2.Transport{
				Source: ts,
				Base:   m.opts.HTTPClient.Transport,
			},
		}
	}
	return &http.Client{
		Transport: &oauth2.Transport{
			Source: ts,
			Base:   baseTransport,
		},
	}
}

func (m *Manager) withHTTPClient(ctx context.Context) context.Context {
	if m.opts.HTTPClient != nil {
		return context.WithValue(ctx, oauth2.HTTPClient, m.opts.HTTPClient)
	}
	return ctx
}

func (m *Manager) useHeadless() bool {
	return m.opts.Headless || (m.opts.Browser == "" && m.opts.HeadlessEnv())
}

func (m *Manager) oauth2Config() *oauth2.Config {
	cfg := m.opts.Config
	port := cfg.OAuth2LoopbackPort
	if m.opts.Port > 0 {
		port = m.opts.Port
	}
	if port <= 0 {
		port = 8080
	}
	redirectURI := cfg.RedirectURI
	if redirectURI == "" {
		if cfg.OAuth2Loopback {
			redirectURI = fmt.Sprintf("http://127.0.0.1:%d/oauth2callback", port)
		} else {
			redirectURI = "urn:ietf:wg:oauth:2.0:oob"
		}
	}
	return &oauth2.Config{
		ClientID:     cfg.ClientID,
		ClientSecret: cfg.ClientSecret,
		Endpoint:     m.opts.Endpoint,
		RedirectURL:  redirectURI,
		Scopes:       []string{m.EffectiveScope()},
	}
}

func (m *Manager) tokenHelperSource() (oauth2.TokenSource, error) {
	cfg := m.opts.Config
	var env []string
	if m.opts.AccountLabel != "" {
		env = append(env, "INFRA_FUSE_ACCOUNT="+m.opts.AccountLabel)
	}
	src, err := tokenhelper.New(tokenhelper.Options{
		Command: cfg.TokenHelper,
		Timeout: time.Duration(cfg.TokenHelperTimeoutSec) * time.Second,
		TTL:     time.Duration(cfg.TokenHelperTTLSec) * time.Second,
		Env:     env,
	})
	if err != nil {
		return nil, fmt.Errorf("auth: configuring token helper: %w", err)
	}
	if _, err := src.Token(); err != nil {
		return nil, fmt.Errorf("auth: verifying token helper: %w", err)
	}
	return src, nil
}

func (m *Manager) serviceAccountTokenSource(ctx context.Context) (oauth2.TokenSource, error) {
	cfg := m.opts.Config
	data, err := os.ReadFile(cfg.ServiceAccountCredentialsPath)
	if err != nil {
		return nil, fmt.Errorf("auth: reading service account credentials %s: %w", cfg.ServiceAccountCredentialsPath, err)
	}
	jwtCfg, err := google.JWTConfigFromJSON(data, m.EffectiveScope())
	if err != nil {
		return nil, fmt.Errorf("auth: parsing service account JSON: %w", err)
	}
	if cfg.ServiceAccountUserToImpersonate != "" {
		jwtCfg.Subject = cfg.ServiceAccountUserToImpersonate
	}
	return jwtCfg.TokenSource(m.withHTTPClient(ctx)), nil
}

func (m *Manager) runAuthCodeFlow(ctx context.Context, oauthCfg *oauth2.Config) (*oauth2.Token, error) {
	var (
		code string
		err  error
	)
	if raw := strings.TrimSpace(m.opts.Config.VerificationCode); raw != "" {
		code, err = extractAuthCode(raw)
		if err != nil {
			return nil, err
		}
	} else {
		authURL := oauthCfg.AuthCodeURL("state", oauth2.AccessTypeOffline, oauth2.ApprovalForce)
		if !m.useHeadless() && m.opts.Config.OAuth2Loopback && strings.HasPrefix(oauthCfg.RedirectURL, "http://127.0.0.1:") {
			code, err = m.captureLoopbackCode(ctx, oauthCfg.RedirectURL, authURL)
			if err != nil {
				return nil, err
			}
		} else {
			code, err = m.promptForCode(authURL, oauthCfg.RedirectURL)
			if err != nil {
				return nil, err
			}
		}
	}
	if code == "" {
		return nil, errors.New("auth: empty verification code")
	}
	tok, err := oauthCfg.Exchange(ctx, code)
	if err != nil {
		return nil, fmt.Errorf("auth: exchanging code for token: %w", err)
	}
	fmt.Fprintln(m.opts.Stdout, "Access token retrieved correctly.")
	return tok, nil
}

func (m *Manager) promptForCode(authURL, redirectURI string) (string, error) {
	fmt.Fprintf(m.opts.Stdout, "Please open the following URL in a web browser on any machine:\n  %s\n\n", authURL)
	if strings.HasPrefix(redirectURI, "http://127.0.0.1:") || strings.HasPrefix(redirectURI, "http://localhost:") {
		fmt.Fprintln(m.opts.Stdout, "After approving access, the browser will redirect to a localhost URL (a connection-refused page is expected on a remote machine).")
		fmt.Fprint(m.opts.Stdout, "Paste the full redirected URL or the authorization code: ")
	} else {
		fmt.Fprint(m.opts.Stdout, "Please enter the verification code: ")
	}
	reader := bufio.NewReader(m.opts.Stdin)
	line, err := reader.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", fmt.Errorf("auth: reading verification code: %w", err)
	}
	return extractAuthCode(line)
}

// extractAuthCode extracts an OAuth2 authorization code from either a full
// redirected callback URL (such as "http://127.0.0.1:8080/oauth2callback?code=..."),
// a query string containing "code=...", or a raw authorization code.
func extractAuthCode(input string) (string, error) {
	s := strings.TrimSpace(input)
	if s == "" {
		return "", errors.New("auth: empty verification code")
	}
	if strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://") {
		u, err := url.Parse(s)
		if err != nil {
			return "", fmt.Errorf("auth: parsing redirect URL: %w", err)
		}
		q := u.Query()
		if errParam := strings.TrimSpace(q.Get("error")); errParam != "" {
			if desc := strings.TrimSpace(q.Get("error_description")); desc != "" {
				return "", fmt.Errorf("auth: OAuth2 error: %s (%s)", errParam, desc)
			}
			return "", fmt.Errorf("auth: OAuth2 error: %s", errParam)
		}
		code := strings.TrimSpace(q.Get("code"))
		if code == "" {
			return "", errors.New("auth: redirect URL does not contain a code query parameter")
		}
		return code, nil
	}
	if strings.HasPrefix(s, "code=") || strings.Contains(s, "&code=") || strings.HasPrefix(s, "?code=") {
		q, err := url.ParseQuery(strings.TrimPrefix(s, "?"))
		if err == nil {
			if errParam := strings.TrimSpace(q.Get("error")); errParam != "" {
				return "", fmt.Errorf("auth: OAuth2 error: %s", errParam)
			}
			if code := strings.TrimSpace(q.Get("code")); code != "" {
				return code, nil
			}
		}
	}
	return s, nil
}

func (m *Manager) captureLoopbackCode(ctx context.Context, redirectURI, authURL string) (string, error) {
	u, err := url.Parse(redirectURI)
	if err != nil {
		return "", fmt.Errorf("auth: invalid redirect_uri %q: %w", redirectURI, err)
	}
	ln, err := net.Listen("tcp", u.Host)
	if err != nil {
		return "", fmt.Errorf("auth: listening on %s for OAuth2 callback: %w", u.Host, err)
	}
	codeCh := make(chan string, 1)
	errCh := make(chan error, 1)

	mux := http.NewServeMux()
	callbackPath := u.Path
	if callbackPath == "" {
		callbackPath = "/oauth2callback"
	}
	mux.HandleFunc(callbackPath, func(w http.ResponseWriter, r *http.Request) {
		if errParam := r.URL.Query().Get("error"); errParam != "" {
			http.Error(w, "Authorization failed: "+errParam, http.StatusBadRequest)
			select {
			case errCh <- fmt.Errorf("auth: OAuth2 error: %s", errParam):
			default:
			}
			return
		}
		code := r.URL.Query().Get("code")
		if code == "" {
			http.Error(w, "Missing authorization code", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, "<html><body><h3>Authorization successful.</h3><p>You may close this window.</p></body></html>")
		select {
		case codeCh <- code:
		default:
		}
	})

	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			select {
			case errCh <- err:
			default:
			}
		}
	}()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	fmt.Fprintf(m.opts.Stdout, "Opening authorization URL: %s\n", authURL)
	if err := m.opts.OpenBrowser(m.opts.Browser, authURL); err != nil {
		glog.Warningf("auth: could not launch browser automatically (%v); falling back to headless code entry", err)
		return m.promptForCode(authURL, redirectURI)
	}

	timer := time.NewTimer(5 * time.Minute)
	defer timer.Stop()
	select {
	case code := <-codeCh:
		return code, nil
	case err := <-errCh:
		return "", err
	case <-timer.C:
		return "", errors.New("auth: timed out waiting for OAuth2 loopback callback")
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (m *Manager) runDeviceFlow(ctx context.Context, oauthCfg *oauth2.Config) (*oauth2.Token, error) {
	da, err := oauthCfg.DeviceAuth(ctx)
	if err != nil {
		return nil, fmt.Errorf("auth: requesting device code: %w", err)
	}
	fmt.Fprintf(m.opts.Stdout, "Please, open the following URL in a web browser: %s\nand enter the following code: %s\n",
		da.VerificationURI, da.UserCode)
	tok, err := oauthCfg.DeviceAccessToken(ctx, da)
	if err != nil {
		return nil, fmt.Errorf("auth: polling device token: %w", err)
	}
	fmt.Fprintln(m.opts.Stdout, "Access token retrieved correctly.")
	return tok, nil
}

func (m *Manager) saveState() error {
	if m.opts.StatePath == "" {
		return nil
	}
	return config.SaveStateFile(m.opts.StatePath, m.opts.State)
}

type persistingTokenSource struct {
	mu    sync.Mutex
	mgr   *Manager
	base  oauth2.TokenSource
	state *config.State
}

func (p *persistingTokenSource) Token() (*oauth2.Token, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	tok, err := p.base.Token()
	if err != nil {
		return nil, err
	}
	changed := false
	if tok.AccessToken != "" && tok.AccessToken != p.state.LastAccessToken {
		p.state.LastAccessToken = tok.AccessToken
		p.state.AccessTokenDate = time.Now().UTC()
		changed = true
	}
	if tok.RefreshToken != "" && tok.RefreshToken != p.state.RefreshToken {
		p.state.RefreshToken = tok.RefreshToken
		changed = true
	}
	if changed {
		if err := p.mgr.saveState(); err != nil {
			glog.Errorf("auth: failed to persist refreshed state to %s: %v", p.mgr.opts.StatePath, err)
		}
	}
	return tok, nil
}

type gaeProxyTokenSource struct {
	mu    sync.Mutex
	mgr   *Manager
	state *config.State
}

func (m *Manager) runGAEProxyFlow(ctx context.Context) error {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Errorf("auth: generating GAE request_id: %w", err)
	}
	requestID := strings.ReplaceAll(base64.StdEncoding.EncodeToString(raw[:]), "+", "-")
	base := strings.TrimRight(m.opts.GAEProxyURL, "/")
	authURL := fmt.Sprintf("%s/oauth2callback?%s", base, url.Values{"requestid": {requestID}}.Encode())

	if m.useHeadless() {
		fmt.Fprintf(m.opts.Stdout, "Please, open the following URL in a web browser: %s\n", authURL)
	} else {
		fmt.Fprintf(m.opts.Stdout, "Opening authorization URL: %s\n", authURL)
		if err := m.opts.OpenBrowser(m.opts.Browser, authURL); err != nil {
			glog.Warningf("auth: could not launch browser automatically (%v); open the URL above manually", err)
		}
	}

	pollURL := fmt.Sprintf("%s/gettokens?%s", base, url.Values{"requestid": {requestID}}.Encode())
	for attempt := 0; attempt < 24; attempt++ {
		fields, notFound, err := m.gaeProxyGet(ctx, pollURL)
		if err != nil {
			return fmt.Errorf("auth: GAE proxy gettokens: %w", err)
		}
		if notFound {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Second):
			}
			continue
		}
		now := time.Now().UTC()
		refreshDate := now
		if rd := fields["refresh_date"]; rd != "" {
			if parsed, err := time.Parse(time.RFC3339Nano, rd); err == nil {
				refreshDate = parsed.UTC()
			}
		}
		m.opts.State.AuthRequestID = fields["request_id"]
		m.opts.State.AuthRequestDate = refreshDate
		m.opts.State.RefreshToken = fields["refresh_token"]
		m.opts.State.LastAccessToken = fields["access_token"]
		m.opts.State.AccessTokenDate = refreshDate
		if m.opts.State.RefreshToken == "" || m.opts.State.LastAccessToken == "" {
			return errors.New("auth: GAE proxy returned incomplete tokens")
		}
		if err := m.saveState(); err != nil {
			return fmt.Errorf("auth: saving GAE proxy state: %w", err)
		}
		fmt.Fprintln(m.opts.Stdout, "Access token retrieved correctly.")
		return nil
	}
	return errors.New("auth: timed out waiting for GAE proxy authorization")
}

func (m *Manager) gaeProxyGet(ctx context.Context, targetURL string) (map[string]string, bool, error) {
	client := m.opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, false, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, 16384))
	if err != nil {
		return nil, false, err
	}
	body := strings.TrimSpace(string(bodyBytes))
	if resp.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("GAE proxy HTTP %d: %s", resp.StatusCode, body)
	}
	switch body {
	case "Not_found":
		return nil, true, nil
	case "access_denied", "ConflictError", "Exception", "Missing_request_id", "Missing_refresh_token":
		return nil, false, fmt.Errorf("GAE proxy error: %s", body)
	}
	var raw map[string]any
	if err := json.Unmarshal(bodyBytes, &raw); err != nil {
		return nil, false, fmt.Errorf("GAE proxy invalid JSON: %w", err)
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	return out, false, nil
}

func (g *gaeProxyTokenSource) Token() (*oauth2.Token, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.state.LastAccessToken != "" && time.Since(g.state.AccessTokenDate) < 50*time.Minute {
		return &oauth2.Token{
			AccessToken:  g.state.LastAccessToken,
			RefreshToken: g.state.RefreshToken,
			TokenType:    "Bearer",
			Expiry:       g.state.AccessTokenDate.Add(55 * time.Minute),
		}, nil
	}

	base := strings.TrimRight(g.mgr.opts.GAEProxyURL, "/")
	refreshURL := fmt.Sprintf("%s/refreshtoken?%s", base, url.Values{"token": {g.state.RefreshToken}}.Encode())
	fields, notFound, err := g.mgr.gaeProxyGet(context.Background(), refreshURL)
	if err != nil {
		return nil, fmt.Errorf("auth: GAE proxy refresh: %w", err)
	}
	if notFound {
		return nil, errors.New("auth: GAE proxy refresh token not found")
	}
	accessToken := fields["access_token"]
	if accessToken == "" {
		return nil, errors.New("auth: GAE proxy returned empty access_token")
	}
	now := time.Now().UTC()
	if rd := fields["refresh_date"]; rd != "" {
		if parsed, err := time.Parse(time.RFC3339Nano, rd); err == nil {
			now = parsed.UTC()
		}
	}
	g.state.LastAccessToken = accessToken
	g.state.AccessTokenDate = now
	if err := g.mgr.saveState(); err != nil {
		glog.Errorf("auth: failed to persist GAE refreshed state: %v", err)
	}
	return &oauth2.Token{
		AccessToken:  accessToken,
		RefreshToken: g.state.RefreshToken,
		TokenType:    "Bearer",
		Expiry:       now.Add(55 * time.Minute),
	}, nil
}

func isGAEProxyMode(cfg *config.Config) bool {
	if cfg.ClientID == GAEProxyMode && cfg.ClientSecret == GAEProxyMode {
		return true
	}
	return cfg.ClientID == "" && cfg.ClientSecret == ""
}

func defaultIsHeadlessEnv() bool {
	if runtime.GOOS == "linux" {
		return os.Getenv("DISPLAY") == "" && os.Getenv("WAYLAND_DISPLAY") == ""
	}
	return false
}

func defaultOpenBrowser(browser, targetURL string) error {
	var candidates []string
	if browser != "" {
		candidates = []string{browser}
	} else {
		if defaultIsHeadlessEnv() {
			return errors.New("no graphical display available (DISPLAY and WAYLAND_DISPLAY are unset)")
		}
		if runtime.GOOS == "darwin" {
			candidates = []string{"open"}
		} else {
			candidates = []string{"xdg-open", "firefox", "google-chrome", "chromium-browser"}
		}
	}
	for _, cmd := range candidates {
		path, err := exec.LookPath(cmd)
		if err != nil {
			continue
		}
		return exec.Command(path, targetURL).Start()
	}
	return errors.New("no browser executable found in PATH")
}
