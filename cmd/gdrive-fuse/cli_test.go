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
		"-v", "2",
		"-stderrthreshold", "INFO",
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
	if opts.log.Verbosity != 2 || opts.log.StderrThreshold != "INFO" {
		t.Errorf("log opts = %+v", opts.log)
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

func TestPrepareAccountsMultiAccountConfigAndLabelFilter(t *testing.T) {
	tmp := t.TempDir()
	xdgCfg := filepath.Join(tmp, "xdg-config")
	xdgData := filepath.Join(tmp, "xdg-data")
	xdgCache := filepath.Join(tmp, "xdg-cache")
	t.Setenv("XDG_CONFIG_HOME", xdgCfg)
	t.Setenv("XDG_DATA_HOME", xdgData)
	t.Setenv("XDG_CACHE_HOME", xdgCache)

	multiDir := filepath.Join(xdgCfg, "gdfuse")
	if err := os.MkdirAll(multiDir, 0o700); err != nil {
		t.Fatal(err)
	}
	multiPath := filepath.Join(multiDir, "config.toml")
	body := `
config_version = 1

[cache]
max_cache_size_mb = 1024

[accounts."alice@gmail.com"]
read_only = true

[accounts."work@example.com"]
root_folder = "/Work"
`
	if err := os.WriteFile(multiPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}

	// Auto-discovery picks up $XDG_CONFIG_HOME/gdfuse/config.toml.
	accounts, code := prepareAccounts(&cliOptions{xdgBaseDir: true}, false)
	if code != 0 {
		t.Fatalf("prepareAccounts(auto) code = %d, want 0", code)
	}
	if len(accounts) != 2 || accounts[0].label != "alice@gmail.com" || accounts[1].label != "work@example.com" {
		t.Fatalf("auto accounts = %+v", accounts)
	}
	if !accounts[0].cfg.ReadOnly || accounts[0].cfg.MaxCacheSizeMB != 1024 {
		t.Errorf("accounts[0].cfg = %+v", accounts[0].cfg)
	}
	if accounts[1].cfg.RootFolder != "/Work" {
		t.Errorf("accounts[1].cfg.RootFolder = %q", accounts[1].cfg.RootFolder)
	}

	// Explicit -config with -label filters to the requested subset.
	filtered, code := prepareAccounts(&cliOptions{
		xdgBaseDir: true,
		configPath: multiPath,
		labels:     []string{"work@example.com"},
	}, false)
	if code != 0 {
		t.Fatalf("prepareAccounts(filtered) code = %d, want 0", code)
	}
	if len(filtered) != 1 || filtered[0].label != "work@example.com" {
		t.Fatalf("filtered accounts = %+v", filtered)
	}

	// Requesting an unknown label returns exit code 2.
	if _, code := prepareAccounts(&cliOptions{
		xdgBaseDir: true,
		configPath: multiPath,
		labels:     []string{"missing@example.com"},
	}, false); code != 2 {
		t.Fatalf("expected code 2 for unknown label, got %d", code)
	}
}

func TestCheckUniqueMountSubdirs(t *testing.T) {
	okAccounts := []*preparedAccount{
		{label: "filmil-work", mountSubdir: "work"},
		{label: "filmil-photos", mountSubdir: "photos"},
	}
	if err := checkUniqueMountSubdirs(okAccounts); err != nil {
		t.Fatalf("checkUniqueMountSubdirs(unique): %v", err)
	}

	dupAccounts := []*preparedAccount{
		{label: "filmil-a", mountSubdir: "shared"},
		{label: "filmil-b", mountSubdir: "shared"},
	}
	if err := checkUniqueMountSubdirs(dupAccounts); err == nil {
		t.Fatalf("expected error for duplicate mount_subdir")
	}
}
