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

func TestParseCLIOptions(t *testing.T) {
	var stderr bytes.Buffer
	opts, err := parseCLI([]string{
		"-config", "/etc/dbx/a.toml,/etc/dbx/b.toml",
		"-account", "personal,work",
		"-cache_backend", "snapshot",
		"-cache_lru_entries", "4096",
		"-hang_timeout", "30s",
		"--logtostderr",
		"--v=2",
		"-o", "allow_other,ro",
		"/home/user/d",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseCLI: %v", err)
	}
	if !reflect.DeepEqual(opts.configPaths, []string{"/etc/dbx/a.toml", "/etc/dbx/b.toml"}) {
		t.Errorf("configPaths = %v", opts.configPaths)
	}
	if !reflect.DeepEqual(opts.accounts, []string{"personal", "work"}) {
		t.Errorf("accounts = %v", opts.accounts)
	}
	if opts.cacheBackend != "snapshot" || opts.cacheLRUEntries != 4096 || opts.hangTimeout != 30*time.Second {
		t.Errorf("opts = %+v", opts)
	}
	mountOpts, ro := buildMountOptions(opts)
	if !ro || len(mountOpts) < 5 {
		t.Errorf("buildMountOptions = (len=%d, ro=%v)", len(mountOpts), ro)
	}
}

func TestLoadAccountsFromXDGDir(t *testing.T) {
	dir := t.TempDir()
	xdgCfg := filepath.Join(dir, "cfg")
	dbxDir := filepath.Join(xdgCfg, "infra-fuse", "dropbox")
	if err := os.MkdirAll(dbxDir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_CONFIG_HOME", xdgCfg)
	t.Setenv("XDG_DATA_HOME", filepath.Join(dir, "data"))
	t.Setenv("XDG_CACHE_HOME", filepath.Join(dir, "cache"))

	if err := os.WriteFile(filepath.Join(dbxDir, "config.toml"), []byte(`
[accounts.personal]
access_token = "tok1"
mount_subdir = "my-personal"
`), 0o600); err != nil {
		t.Fatal(err)
	}

	accounts, code := loadAccounts(&cliOptions{}, false)
	if code != 0 || len(accounts) != 1 || accounts[0].EffectiveMountDir() != "my-personal" {
		t.Fatalf("loadAccounts = (%+v, %d)", accounts, code)
	}
}

func TestVersionFlagAndMissingMountpoint(t *testing.T) {
	if code := run([]string{"-version"}); code != 0 {
		t.Fatalf("run(-version) = %d, want 0", code)
	}
	if code := run([]string{}); code != 2 {
		t.Fatalf("run() = %d, want 2", code)
	}
}
