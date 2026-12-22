// SPDX-License-Identifier: Apache-2.0

package tokenhelper

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func writeScript(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "helper.sh")
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSplitCommand(t *testing.T) {
	got, err := SplitCommand(`gcloud auth print-access-token --account="user@example.com" --arg 'two words'`)
	if err != nil {
		t.Fatalf("SplitCommand: %v", err)
	}
	want := []string{"gcloud", "auth", "print-access-token", "--account=user@example.com", "--arg", "two words"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("SplitCommand = %#v, want %#v", got, want)
	}

	if _, err := SplitCommand(`unterminated "quote`); err == nil {
		t.Fatalf("expected error for unterminated quote")
	}
}

func TestPlainTextTokenCachingAndRefresh(t *testing.T) {
	countFile := filepath.Join(t.TempDir(), "count")
	script := writeScript(t, fmt.Sprintf(`
c=0
if [ -f %q ]; then c=$(cat %q); fi
c=$((c + 1))
echo "$c" > %q
printf "tok-%%s-%%s\n" "$c" "$INFRA_FUSE_ACCOUNT"
`, countFile, countFile, countFile))

	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	src, err := New(Options{
		Command:     script,
		TTL:         10 * time.Minute,
		ExpiryDelta: time.Minute,
		Env:         []string{"INFRA_FUSE_ACCOUNT=alice@example.com"},
		Now:         func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	t1, err := src.Token()
	if err != nil {
		t.Fatalf("Token 1: %v", err)
	}
	if t1.AccessToken != "tok-1-alice@example.com" || t1.TokenType != "Bearer" {
		t.Fatalf("t1 = %+v", t1)
	}

	// Still within TTL -> cached without re-invoking script.
	now = now.Add(5 * time.Minute)
	t2, err := src.Token()
	if err != nil {
		t.Fatalf("Token 2: %v", err)
	}
	if t2.AccessToken != "tok-1-alice@example.com" {
		t.Fatalf("expected cached token, got %q", t2.AccessToken)
	}

	// Within ExpiryDelta of expiry -> refreshes.
	now = now.Add(4*time.Minute + 30*time.Second)
	t3, err := src.Token()
	if err != nil {
		t.Fatalf("Token 3: %v", err)
	}
	if t3.AccessToken != "tok-2-alice@example.com" {
		t.Fatalf("expected refreshed token, got %q", t3.AccessToken)
	}

	// Explicit Invalidate forces refresh immediately.
	src.Invalidate()
	t4, err := src.Token()
	if err != nil {
		t.Fatalf("Token 4: %v", err)
	}
	if t4.AccessToken != "tok-3-alice@example.com" {
		t.Fatalf("expected invalidated token refresh, got %q", t4.AccessToken)
	}
}

func TestJSONTokenOutput(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	exp := now.Add(2 * time.Hour).Format(time.RFC3339)
	script := writeScript(t, fmt.Sprintf(`printf '{"access_token":"json-tok","token_type":"Bearer","expiry":"%s"}\n'`, exp))

	src, err := New(Options{
		Command: script,
		Now:     func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	tok, err := src.Token()
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	if tok.AccessToken != "json-tok" || !tok.Expiry.Equal(now.Add(2*time.Hour)) {
		t.Fatalf("tok = %+v", tok)
	}

	script2 := writeScript(t, `printf '{"token":"short-tok","expires_in":1800}\n'`)
	src2, err := New(Options{
		Command: script2,
		Now:     func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("New 2: %v", err)
	}
	tok2, err := src2.Token()
	if err != nil {
		t.Fatalf("Token 2: %v", err)
	}
	if tok2.AccessToken != "short-tok" || !tok2.Expiry.Equal(now.Add(30*time.Minute)) {
		t.Fatalf("tok2 = %+v", tok2)
	}
}

func TestHelperErrorsAndTimeout(t *testing.T) {
	failScript := writeScript(t, `echo "auth expired" >&2; exit 1`)
	src, err := New(Options{Command: failScript})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := src.Token(); err == nil {
		t.Fatalf("expected error from failing helper")
	}

	slowScript := writeScript(t, `sleep 5`)
	slowSrc, err := New(Options{Command: slowScript, Timeout: 100 * time.Millisecond})
	if err != nil {
		t.Fatalf("New slow: %v", err)
	}
	if _, err := slowSrc.Token(); err == nil {
		t.Fatalf("expected timeout error from slow helper")
	}
}
