// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadMultipleAndResolveMounts(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "cfg"))
	t.Setenv("XDG_CACHE_HOME", filepath.Join(dir, "cache"))

	f1 := filepath.Join(dir, "config.toml")
	f2 := filepath.Join(dir, "nextcloud.toml")
	if err := os.WriteFile(f1, []byte(`
metadata_cache_backend = "snapshot"
connect_timeout_sec = 20

[mounts.nas]
url = "https://nas.local/webdav/"
username = "alice"
password_file = "~/.secrets/nas"
mount_subdir = "home-nas"
`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f2, []byte(`
[mounts.cloud]
url = "https://cloud.example.com/remote.php/dav/files/alice"
token_helper = "echo tok"
read_only = true
`), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadMultiple([]string{f1, f2})
	if err != nil {
		t.Fatalf("LoadMultiple: %v", err)
	}
	mounts, err := ResolveMounts(cfg, nil)
	if err != nil {
		t.Fatalf("ResolveMounts: %v", err)
	}
	if len(mounts) != 2 {
		t.Fatalf("len(mounts) = %d, want 2", len(mounts))
	}
	if mounts[0].Name != "cloud" || !mounts[0].ReadOnly || mounts[0].MetadataCacheBackend != "snapshot" {
		t.Errorf("mounts[0] = %+v", mounts[0])
	}
	if mounts[1].Name != "nas" || mounts[1].EffectiveMountDir() != "home-nas" || mounts[1].URL != "https://nas.local/webdav" {
		t.Errorf("mounts[1] = %+v", mounts[1])
	}

	// Colliding mount_subdir rejected.
	cfg.Mounts["cloud"].MountSubdir = "home-nas"
	if _, err := ResolveMounts(cfg, nil); err == nil {
		t.Fatalf("expected error for colliding mount_subdir")
	}

	// Invalid URL rejected.
	bad := Default()
	bad.Mounts["x"] = &MountConfig{URL: "ftp://invalid"}
	if err := bad.Validate(); err == nil {
		t.Fatalf("expected error for invalid WebDAV URL")
	}
}
