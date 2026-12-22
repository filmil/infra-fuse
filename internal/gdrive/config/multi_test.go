// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadMultiAccountInheritsDefaultsAndOverrides(t *testing.T) {
	dir := t.TempDir()
	refPath := filepath.Join(dir, "work.conf")
	if err := os.WriteFile(refPath, []byte(`
config_version = 1

[auth]
client_id = "work-client"
client_secret = "work-secret"

[mount]
root_folder = "/FromRef"
`), 0o600); err != nil {
		t.Fatal(err)
	}

	multiPath := filepath.Join(dir, "config.toml")
	content := `
config_version = 1

[cache]
max_cache_size_mb = 2048
metadata_cache_backend = "snapshot"

[accounts."alice@gmail.com"]
read_only = true
[accounts."alice@gmail.com".auth]
client_id = "alice-client"
client_secret = "alice-secret"

[accounts.work]
label = "work@example.com"
config_path = "work.conf"
root_folder = "/OverrideRoot"
`
	if err := os.WriteFile(multiPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	isMulti, err := IsMultiAccountFile(multiPath)
	if err != nil || !isMulti {
		t.Fatalf("IsMultiAccountFile(multi) = (%v, %v), want (true, nil)", isMulti, err)
	}
	isSingleMulti, err := IsMultiAccountFile(refPath)
	if err != nil || isSingleMulti {
		t.Fatalf("IsMultiAccountFile(single) = (%v, %v), want (false, nil)", isSingleMulti, err)
	}

	mac, err := LoadMultiAccount(multiPath)
	if err != nil {
		t.Fatalf("LoadMultiAccount: %v", err)
	}
	if len(mac.Accounts) != 2 {
		t.Fatalf("len(Accounts) = %d, want 2", len(mac.Accounts))
	}

	alice := mac.Accounts[0]
	if alice.Label != "alice@gmail.com" {
		t.Fatalf("Accounts[0].Label = %q, want alice@gmail.com", alice.Label)
	}
	if alice.Config.MaxCacheSizeMB != 2048 || alice.Config.MetadataCacheBackend != "snapshot" {
		t.Errorf("alice did not inherit shared cache defaults: %+v", alice.Config)
	}
	if !alice.Config.ReadOnly || alice.Config.ClientID != "alice-client" {
		t.Errorf("alice overrides mismatch: ro=%v client_id=%q", alice.Config.ReadOnly, alice.Config.ClientID)
	}

	work := mac.Accounts[1]
	if work.Label != "work@example.com" {
		t.Fatalf("Accounts[1].Label = %q, want work@example.com", work.Label)
	}
	if work.Config.ClientID != "work-client" || work.Config.RootFolder != "/OverrideRoot" || work.Config.MaxCacheSizeMB != 2048 {
		t.Errorf("work merged config mismatch: client=%q root=%q cache=%d",
			work.Config.ClientID, work.Config.RootFolder, work.Config.MaxCacheSizeMB)
	}
	if work.ConfigPath != refPath {
		t.Errorf("work.ConfigPath = %q, want %q", work.ConfigPath, refPath)
	}
}

func TestLoadMultiAccountRejectsInvalidInputs(t *testing.T) {
	dir := t.TempDir()

	cases := []struct {
		name string
		body string
	}{
		{
			name: "empty accounts",
			body: "config_version = 1\n[accounts]\n",
		},
		{
			name: "reserved label",
			body: "config_version = 1\n[accounts.\".status\"]\nread_only = true\n",
		},
		{
			name: "slash in label",
			body: "config_version = 1\n[accounts.\"bad/name\"]\nread_only = true\n",
		},
		{
			name: "unknown key",
			body: "config_version = 1\n[accounts.alice]\nbogus_setting = 1\n",
		},
		{
			name: "duplicate label alias",
			body: "config_version = 1\n[accounts.a]\nlabel = \"same\"\n[accounts.b]\nlabel = \"same\"\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(dir, tc.name+".toml")
			if err := os.WriteFile(p, []byte(tc.body), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadMultiAccount(p); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestLoadMultiAccountSameAccountDifferentMountSubdirs(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "same-account.toml")
	body := `
config_version = 1

[accounts.work]
label = "filmil@gmail.com"
root_folder = "/Work"
mount_subdir = "drive-work"

[accounts.photos]
label = "filmil@gmail.com"
root_folder = "/Photos"
mount_subdir = "drive-photos"
`
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	mac, err := LoadMultiAccount(p)
	if err != nil {
		t.Fatalf("LoadMultiAccount(same account, distinct mount_subdir): %v", err)
	}
	if len(mac.Accounts) != 2 {
		t.Fatalf("len(Accounts) = %d, want 2", len(mac.Accounts))
	}
	if mac.Accounts[0].Config.EffectiveMountSubdir(mac.Accounts[0].Label) != "drive-photos" ||
		mac.Accounts[1].Config.EffectiveMountSubdir(mac.Accounts[1].Label) != "drive-work" {
		t.Fatalf("unexpected mount subdirs: %+v", mac.Accounts)
	}
}
