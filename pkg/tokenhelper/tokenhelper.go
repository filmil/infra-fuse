// SPDX-License-Identifier: Apache-2.0

// Package tokenhelper executes an external command to acquire bearer access
// tokens for FUSE daemons, implementing oauth2.TokenSource with caching and
// expiry tracking.
package tokenhelper

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
)

const (
	// DefaultTimeout is the default execution timeout for a token helper command.
	DefaultTimeout = 30 * time.Second
	// DefaultTTL is the default cache lifetime for plain-text helper tokens
	// that do not include an explicit expiry timestamp.
	DefaultTTL = 50 * time.Minute
	// DefaultExpiryDelta is how early before expiry a cached token is refreshed.
	DefaultExpiryDelta = time.Minute
)

// Options configures a command-backed token source.
type Options struct {
	// Command is the helper command line (for example "gcloud auth print-access-token").
	Command string
	// Timeout bounds a single helper invocation. Zero defaults to DefaultTimeout.
	Timeout time.Duration
	// TTL sets the cache lifetime for plain-text tokens without an expiry field.
	// Zero defaults to DefaultTTL.
	TTL time.Duration
	// ExpiryDelta refreshes cached tokens this far before expiry.
	// Zero defaults to DefaultExpiryDelta.
	ExpiryDelta time.Duration
	// Env appends additional KEY=VALUE environment entries to the helper process.
	Env []string
	// Now overrides the clock for deterministic tests.
	Now func() time.Time
}

// Source implements oauth2.TokenSource by invoking an external command and
// caching the resulting bearer token until it nears expiry.
type Source struct {
	argv        []string
	timeout     time.Duration
	ttl         time.Duration
	expiryDelta time.Duration
	env         []string
	now         func() time.Time

	mu     sync.Mutex
	cached *oauth2.Token
}

// New validates opts and constructs a reusable token helper Source.
func New(opts Options) (*Source, error) {
	argv, err := SplitCommand(opts.Command)
	if err != nil {
		return nil, fmt.Errorf("tokenhelper: %w", err)
	}
	if len(argv) == 0 {
		return nil, errors.New("tokenhelper: empty command")
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	expiryDelta := opts.ExpiryDelta
	if expiryDelta <= 0 {
		expiryDelta = DefaultExpiryDelta
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Source{
		argv:        argv,
		timeout:     timeout,
		ttl:         ttl,
		expiryDelta: expiryDelta,
		env:         append([]string(nil), opts.Env...),
		now:         nowFn,
	}, nil
}

// Token returns a cached token when valid or invokes the helper command to
// obtain a fresh token.
func (s *Source) Token() (*oauth2.Token, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	if s.cached != nil && s.cached.AccessToken != "" && now.Add(s.expiryDelta).Before(s.cached.Expiry) {
		cp := *s.cached
		return &cp, nil
	}

	tok, err := s.fetch(now)
	if err != nil {
		return nil, err
	}
	s.cached = tok
	cp := *tok
	return &cp, nil
}

// Invalidate clears any cached token so the next Token call invokes the helper.
func (s *Source) Invalidate() {
	s.mu.Lock()
	s.cached = nil
	s.mu.Unlock()
}

func (s *Source) fetch(now time.Time) (*oauth2.Token, error) {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, s.argv[0], s.argv[1:]...)
	if len(s.env) > 0 {
		cmd.Env = append(os.Environ(), s.env...)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		errMsg := strings.TrimSpace(stderr.String())
		if errMsg != "" {
			return nil, fmt.Errorf("tokenhelper: running %q: %w (%s)", s.argv[0], err, errMsg)
		}
		return nil, fmt.Errorf("tokenhelper: running %q: %w", s.argv[0], err)
	}

	return parseTokenOutput(stdout.Bytes(), now, s.ttl)
}

type jsonTokenResponse struct {
	AccessToken string `json:"access_token"`
	Token       string `json:"token"`
	TokenType   string `json:"token_type"`
	Expiry      string `json:"expiry"`
	ExpiresIn   int64  `json:"expires_in"`
}

func parseTokenOutput(raw []byte, now time.Time, fallbackTTL time.Duration) (*oauth2.Token, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, errors.New("tokenhelper: helper produced empty output")
	}

	if strings.HasPrefix(trimmed, "{") {
		var payload jsonTokenResponse
		if err := json.Unmarshal([]byte(trimmed), &payload); err != nil {
			return nil, fmt.Errorf("tokenhelper: invalid JSON output: %w", err)
		}
		accessToken := strings.TrimSpace(payload.AccessToken)
		if accessToken == "" {
			accessToken = strings.TrimSpace(payload.Token)
		}
		if accessToken == "" {
			return nil, errors.New("tokenhelper: JSON output missing access_token")
		}
		tokenType := strings.TrimSpace(payload.TokenType)
		if tokenType == "" {
			tokenType = "Bearer"
		}
		expiry := now.Add(fallbackTTL)
		switch {
		case payload.Expiry != "":
			parsed, err := time.Parse(time.RFC3339Nano, payload.Expiry)
			if err != nil {
				return nil, fmt.Errorf("tokenhelper: invalid expiry %q: %w", payload.Expiry, err)
			}
			expiry = parsed.UTC()
		case payload.ExpiresIn > 0:
			expiry = now.Add(time.Duration(payload.ExpiresIn) * time.Second)
		}
		return &oauth2.Token{
			AccessToken: accessToken,
			TokenType:   tokenType,
			Expiry:      expiry,
		}, nil
	}

	// Plain-text format: take the first non-empty line trimmed of whitespace.
	line := trimmed
	if idx := strings.IndexByte(line, '\n'); idx >= 0 {
		line = strings.TrimSpace(line[:idx])
	}
	if line == "" {
		return nil, errors.New("tokenhelper: helper produced empty token")
	}
	return &oauth2.Token{
		AccessToken: line,
		TokenType:   "Bearer",
		Expiry:      now.Add(fallbackTTL),
	}, nil
}

// SplitCommand splits a command line into argv tokens, supporting single
// quotes, double quotes, and backslash escapes without invoking a shell.
func SplitCommand(cmd string) ([]string, error) {
	var args []string
	var cur strings.Builder
	inToken := false
	inSingle := false
	inDouble := false
	escaped := false

	for i := 0; i < len(cmd); i++ {
		c := cmd[i]
		if escaped {
			cur.WriteByte(c)
			escaped = false
			inToken = true
			continue
		}
		if inSingle {
			if c == '\'' {
				inSingle = false
			} else {
				cur.WriteByte(c)
			}
			continue
		}
		if inDouble {
			switch c {
			case '"':
				inDouble = false
			case '\\':
				if i+1 < len(cmd) && (cmd[i+1] == '"' || cmd[i+1] == '\\' || cmd[i+1] == '$' || cmd[i+1] == '`') {
					escaped = true
				} else {
					cur.WriteByte(c)
				}
			default:
				cur.WriteByte(c)
			}
			continue
		}
		switch c {
		case ' ', '\t', '\n', '\r':
			if inToken {
				args = append(args, cur.String())
				cur.Reset()
				inToken = false
			}
		case '\'':
			inSingle = true
			inToken = true
		case '"':
			inDouble = true
			inToken = true
		case '\\':
			escaped = true
			inToken = true
		default:
			cur.WriteByte(c)
			inToken = true
		}
	}

	if escaped {
		return nil, errors.New("unterminated escape sequence in command")
	}
	if inSingle || inDouble {
		return nil, errors.New("unterminated quote in command")
	}
	if inToken {
		args = append(args, cur.String())
	}
	return args, nil
}
