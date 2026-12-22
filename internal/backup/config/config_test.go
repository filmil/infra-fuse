// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadMultipleResolveAndRejectPlaintextPassword(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "cfg"))
	t.Setenv("XDG_CACHE_HOME", filepath.Join(dir, "cache"))

	f1 := filepath.Join(dir, "config.toml")
	f2 := filepath.Join(dir, "borg.toml")
	if err := os.WriteFile(f1, []byte(`
max_cache_size_mb = 256

[repos.home_restic]
format = "restic"
repository = "/srv/restic/home"
password_file = "~/.secrets/restic-pw"
mount_subdir = "home"
`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f2, []byte(`
[repos.work_borg]
format = "borg"
repository = "ssh://backup@host/srv/borg"
password_command = "pass show backup/borg"
expose_latest = false
`), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadMultiple([]string{f1, f2})
	if err != nil {
		t.Fatalf("LoadMultiple: %v", err)
	}
	repos, err := ResolveRepos(cfg, nil)
	if err != nil {
		t.Fatalf("ResolveRepos: %v", err)
	}
	if len(repos) != 2 {
		t.Fatalf("len(repos) = %d, want 2", len(repos))
	}
	if repos[0].Name != "home_restic" || repos[0].EffectiveMountDir() != "home" || !repos[0].ShouldExposeLatest() || repos[0].MaxCacheSizeMB != 256 {
		t.Errorf("repos[0] = %+v", repos[0])
	}
	if repos[1].Name != "work_borg" || repos[1].ShouldExposeLatest() {
		t.Errorf("repos[1] = %+v", repos[1])
	}

	// Plaintext password must be rejected with clear error.
	badPW := filepath.Join(dir, "bad.toml")
	if err := os.WriteFile(badPW, []byte(`
[repos.bad]
format = "restic"
repository = "/srv/restic"
password = "plaintext-never-allowed"
`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = Load(badPW)
	if err == nil || !strings.Contains(err.Error(), "plaintext") {
		t.Fatalf("expected plaintext password rejection, got: %v", err)
	}
}
