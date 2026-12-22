// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestParseCLIOptionsAndMultiLabels(t *testing.T) {
	var stderr bytes.Buffer
	opts, err := parseCLI([]string{
		"-label", "filmil@gmail.com,work@example.com",
		"-label", "extra@example.com",
		"-o", "allow_other,gdfroot=/data/gdfuse,ro",
		"-hang_timeout", "45s",
		"-cache_backend", "sqlite-lru",
		"-cache_lru_entries", "2048",
		"-token_helper", "gcloud auth print-access-token",
		"-cc",
		"/home/filmil/g",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseCLI: %v", err)
	}
	wantLabels := []string{"filmil@gmail.com", "work@example.com", "extra@example.com"}
	if !reflect.DeepEqual(opts.labels, wantLabels) {
		t.Errorf("labels = %v, want %v", opts.labels, wantLabels)
	}
	if opts.baseDir != "/data/gdfuse" {
		t.Errorf("baseDir = %q, want /data/gdfuse", opts.baseDir)
	}
	if opts.cacheBackend != "sqlite-lru" {
		t.Errorf("cacheBackend = %q, want sqlite-lru", opts.cacheBackend)
	}
	if opts.cacheLRUEntries != 2048 {
		t.Errorf("cacheLRUEntries = %d, want 2048", opts.cacheLRUEntries)
	}
	if opts.tokenHelper != "gcloud auth print-access-token" {
		t.Errorf("tokenHelper = %q", opts.tokenHelper)
	}
	if !opts.clearCache {
		t.Errorf("expected clearCache=true")
	}
	if opts.hangTimeout != 45*time.Second {
		t.Errorf("hangTimeout = %v, want 45s", opts.hangTimeout)
	}
	if opts.mountpoint != "/home/filmil/g" {
		t.Errorf("mountpoint = %q", opts.mountpoint)
	}

	mountOpts, ro := buildMountOptions(opts)
	if !ro {
		t.Errorf("expected readOnly=true from -o ro")
	}
	if len(mountOpts) < 5 {
		t.Errorf("expected allow_other and ro mount options, got %d", len(mountOpts))
	}
}

func TestResolveLabelsAutoDiscoversProfiles(t *testing.T) {
	root := t.TempDir()
	for _, acct := range []string{"alice@gmail.com", "bob@gmail.com"} {
		dir := filepath.Join(root, acct)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "config"), []byte("config_version = 1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// Empty directory without config/state should be ignored.
	if err := os.MkdirAll(filepath.Join(root, "ignored"), 0o700); err != nil {
		t.Fatal(err)
	}

	opts := &cliOptions{baseDir: root}
	got := resolveLabels(opts)
	want := []string{"alice@gmail.com", "bob@gmail.com"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("resolveLabels() = %v, want %v", got, want)
	}
}

func TestVersionFlagExitsZero(t *testing.T) {
	if code := run([]string{"-version"}); code != 0 {
		t.Fatalf("run(-version) = %d, want 0", code)
	}
}
