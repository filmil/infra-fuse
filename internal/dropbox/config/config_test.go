// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestXDGPathsSeparateFromGDrive(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", "/tmp/xdg-c")
	t.Setenv("XDG_DATA_HOME", "/tmp/xdg-d")
	t.Setenv("XDG_CACHE_HOME", "/tmp/xdg-cache")

	if got := DefaultConfigDir(); got != "/tmp/xdg-c/infra-fuse/dropbox" {
		t.Fatalf("DefaultConfigDir() = %q", got)
	}
	if got := DefaultDataDir(); got != "/tmp/xdg-d/infra-fuse/dropbox" {
		t.Fatalf("DefaultDataDir() = %q", got)
	}
	if got := DefaultCacheDir(); got != "/tmp/xdg-cache/infra-fuse/dropbox" {
		t.Fatalf("DefaultCacheDir() = %q", got)
	}
}

func TestLoadMultipleResolveAndCollisionCheck(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_DATA_HOME", filepath.Join(dir, "data"))
	t.Setenv("XDG_CACHE_HOME", filepath.Join(dir, "cache"))

	base := filepath.Join(dir, "config.toml")
	extra := filepath.Join(dir, "work.toml")
	if err := os.WriteFile(base, []byte(`
metadata_cache_backend = "snapshot"
max_cache_size_mb = 1024

[accounts.personal]
access_token = "tok-personal"
root_path = "/Personal/"
mount_subdir = "db-personal"
`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(extra, []byte(`
[accounts.work]
token_helper = "echo tok-work"
read_only = true
metadata_cache_backend = "sqlite-lru"
`), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadMultiple([]string{base, extra})
	if err != nil {
		t.Fatalf("LoadMultiple: %v", err)
	}
	accounts, err := ResolveAccounts(cfg, nil)
	if err != nil {
		t.Fatalf("ResolveAccounts: %v", err)
	}
	if len(accounts) != 2 {
		t.Fatalf("len(accounts) = %d, want 2", len(accounts))
	}
	p := accounts[0]
	w := accounts[1]
	if p.EffectiveMountDir() != "db-personal" || p.NormalizedRootPath() != "/Personal" || p.MetadataCacheBackend != "snapshot" || p.MaxCacheSizeMB != 1024 {
		t.Errorf("personal = %+v", p)
	}
	if w.EffectiveMountDir() != "work" || !w.ReadOnly || w.MetadataCacheBackend != "sqlite-lru" || w.TokenHelper != "echo tok-work" {
		t.Errorf("work = %+v", w)
	}

	// Colliding mount_subdir must fail.
	cfg.Accounts["work"].MountSubdir = "db-personal"
	if _, err := ResolveAccounts(cfg, nil); err == nil {
		t.Fatalf("expected error for colliding mount_subdir")
	}

	// Reserved name must fail Validate.
	cfg.Accounts["work"].MountSubdir = ".status"
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected validation error for reserved mount_subdir")
	}
}
