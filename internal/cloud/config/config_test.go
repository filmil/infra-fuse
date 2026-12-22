// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadMultipleAndResolveProfiles(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "cfg"))
	t.Setenv("XDG_CACHE_HOME", filepath.Join(dir, "cache"))

	f1 := filepath.Join(dir, "config.toml")
	f2 := filepath.Join(dir, "gcs.toml")
	if err := os.WriteFile(f1, []byte(`
metadata_cache_backend = "snapshot"
max_writeback_cache_mb = 128

[profiles.r2prod]
provider = "r2"
endpoint = "https://acct.r2.cloudflarestorage.com"
access_key_id = "ak"
buckets = ["assets", "backups"]
mount_subdir = "cloudflare-r2"
`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f2, []byte(`
[profiles.gcp]
provider = "gcs"
project_id = "my-proj"
token_helper = "gcloud auth print-access-token"
read_only = true
`), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadMultiple([]string{f1, f2})
	if err != nil {
		t.Fatalf("LoadMultiple: %v", err)
	}
	profiles, err := ResolveProfiles(cfg, nil)
	if err != nil {
		t.Fatalf("ResolveProfiles: %v", err)
	}
	if len(profiles) != 2 {
		t.Fatalf("len(profiles) = %d, want 2", len(profiles))
	}
	if profiles[0].Name != "gcp" || profiles[0].Provider != ProviderGCS || !profiles[0].ReadOnly || profiles[0].MaxWritebackCacheMB != 128 {
		t.Errorf("profiles[0] = %+v", profiles[0])
	}
	if profiles[1].Name != "r2prod" || profiles[1].EffectiveMountDir() != "cloudflare-r2" || profiles[1].Region != "auto" || !profiles[1].PathStyle {
		t.Errorf("profiles[1] = %+v", profiles[1])
	}

	// Colliding mount_subdir rejected.
	cfg.Profiles["gcp"].MountSubdir = "cloudflare-r2"
	if _, err := ResolveProfiles(cfg, nil); err == nil {
		t.Fatalf("expected error for colliding mount_subdir")
	}

	// R2 without endpoint rejected.
	bad := Default()
	bad.Profiles["x"] = &ProfileConfig{Provider: "r2"}
	if err := bad.Validate(); err == nil {
		t.Fatalf("expected error for r2 without endpoint")
	}
}
