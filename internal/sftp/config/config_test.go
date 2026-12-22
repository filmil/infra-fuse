// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLoadTOMLAndResolveWithSSHConfig(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	sshDir := filepath.Join(home, ".ssh")
	confD := filepath.Join(sshDir, "config.d")
	if err := os.MkdirAll(confD, 0o700); err != nil {
		t.Fatal(err)
	}

	sshMain := `Include config.d/*

Host devbox
  HostName 10.0.0.5
  User alice
  Port 2222
  IdentityFile ~/.ssh/id_dev

Host *.lab
  User labuser
  StrictHostKeyChecking accept-new
`
	if err := os.WriteFile(filepath.Join(sshDir, "config"), []byte(sshMain), 0o600); err != nil {
		t.Fatal(err)
	}
	sshInc := `Host prod1
  HostName prod1.example.com
  User deploy
  Port 2200
`
	if err := os.WriteFile(filepath.Join(confD, "prod"), []byte(sshInc), 0o600); err != nil {
		t.Fatal(err)
	}

	tomlCfg := `
attr_cache_ttl = "10s"
dir_cache_ttl = "8s"
connect_timeout = "5s"
keepalive_interval = "20s"
keepalive_max_missed = 4
strict_host_key_checking = "yes"

[ssh]
allowlist = ["prod1"]

[hosts.devbox]
remote_path = "/srv/work"
read_only = true
`
	cfgPath := filepath.Join(home, "sftp.toml")
	if err := os.WriteFile(cfgPath, []byte(tomlCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	sshCfg, err := LoadSSHConfig(cfg.SSHConfigPath)
	if err != nil {
		t.Fatalf("LoadSSHConfig: %v", err)
	}

	hosts, err := ResolveHosts(cfg, nil, sshCfg)
	if err != nil {
		t.Fatalf("ResolveHosts: %v", err)
	}
	if len(hosts) != 2 {
		t.Fatalf("len(hosts) = %d, want 2", len(hosts))
	}

	// First host from ssh.allowlist ("prod1") resolved from ~/.ssh/config.d/prod.
	if hosts[0].Name != "prod1" || hosts[0].HostName != "prod1.example.com" || hosts[0].User != "deploy" || hosts[0].Port != 2200 {
		t.Fatalf("hosts[0] = %+v", hosts[0])
	}
	if hosts[0].AttrCacheTTL.Duration != 10*time.Second || hosts[0].DirCacheTTL.Duration != 8*time.Second {
		t.Fatalf("hosts[0] TTLs = (%v, %v)", hosts[0].AttrCacheTTL, hosts[0].DirCacheTTL)
	}

	// Second host ("devbox") layers [hosts.devbox] over ~/.ssh/config.
	if hosts[1].Name != "devbox" || hosts[1].HostName != "10.0.0.5" || hosts[1].User != "alice" || hosts[1].Port != 2222 {
		t.Fatalf("hosts[1] = %+v", hosts[1])
	}
	if hosts[1].RemotePath != "/srv/work" || !hosts[1].ReadOnly {
		t.Fatalf("hosts[1] overrides = remote_path=%q ro=%v", hosts[1].RemotePath, hosts[1].ReadOnly)
	}
	wantKey := filepath.Join(sshDir, "id_dev")
	if len(hosts[1].IdentityFiles) == 0 || hosts[1].IdentityFiles[0] != wantKey {
		t.Fatalf("hosts[1].IdentityFiles = %v, want first=%q", hosts[1].IdentityFiles, wantKey)
	}

	// Wildcard SSH host via CLI -host flag.
	cliHosts, err := ResolveHosts(cfg, []string{"box1.lab"}, sshCfg)
	if err != nil {
		t.Fatalf("ResolveHosts(cli): %v", err)
	}
	if len(cliHosts) != 1 || cliHosts[0].User != "labuser" || cliHosts[0].StrictHostKeyChecking != StrictHostKeyAcceptNew {
		t.Fatalf("cliHosts[0] = %+v", cliHosts[0])
	}
}

func TestConfigValidationRejectsBadValues(t *testing.T) {
	cfg := Default()
	cfg.StrictHostKeyChecking = "bogus"
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected error for invalid strict_host_key_checking")
	}

	cfg = Default()
	cfg.Hosts[".status"] = &HostConfig{}
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected error for reserved host name .status")
	}

	cfg = Default()
	cfg.Hosts["bad/name"] = &HostConfig{}
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected error for host name containing slash")
	}
}

func TestDefaultConfigPathRespectsXDG(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", "/tmp/xdg-test")
	got := DefaultConfigPath()
	want := "/tmp/xdg-test/infra-fuse/sftp/config.toml"
	if got != want {
		t.Fatalf("DefaultConfigPath() = %q, want %q", got, want)
	}
}

func TestLoadMultipleMergesFilesAndAllowlists(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "config.toml")
	work := filepath.Join(dir, "work.toml")
	lab := filepath.Join(dir, "lab.toml")

	if err := os.WriteFile(base, []byte(`
attr_cache_ttl = "12s"
dir_cache_ttl = "9s"
strict_host_key_checking = "accept-new"

[ssh]
allowlist = ["jump1"]
`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(work, []byte(`
[ssh]
allowlist = ["jump1", "prod1"]

[hosts.workbox]
hostname = "work.example.com"
user = "alice"
remote_path = "/srv/work"
`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(lab, []byte(`
dir_cache_ttl = "3s"

[hosts.labbox]
hostname = "10.0.0.9"
port = 2222
user = "lab"
read_only = true
`), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := LoadMultiple([]string{base, work, lab})
	if err != nil {
		t.Fatalf("LoadMultiple: %v", err)
	}
	if cfg.AttrCacheTTL.Duration != 12*time.Second {
		t.Errorf("AttrCacheTTL = %v, want 12s (must not be reset by later files)", cfg.AttrCacheTTL.Duration)
	}
	if cfg.DirCacheTTL.Duration != 3*time.Second {
		t.Errorf("DirCacheTTL = %v, want 3s (explicitly overridden by lab.toml)", cfg.DirCacheTTL.Duration)
	}
	if cfg.StrictHostKeyChecking != StrictHostKeyAcceptNew {
		t.Errorf("StrictHostKeyChecking = %q, want accept-new", cfg.StrictHostKeyChecking)
	}
	if len(cfg.SSH.Allowlist) != 2 || cfg.SSH.Allowlist[0] != "jump1" || cfg.SSH.Allowlist[1] != "prod1" {
		t.Errorf("SSH.Allowlist = %v, want [jump1 prod1]", cfg.SSH.Allowlist)
	}
	if len(cfg.Hosts) != 2 || cfg.Hosts["workbox"] == nil || cfg.Hosts["labbox"] == nil {
		t.Errorf("Hosts = %v, want workbox and labbox", cfg.Hosts)
	}

	// Passing the directory directly discovers config.toml first, then lab.toml and work.toml.
	dirCfg, err := LoadMultiple([]string{dir})
	if err != nil {
		t.Fatalf("LoadMultiple(dir): %v", err)
	}
	if len(dirCfg.Hosts) != 2 || dirCfg.AttrCacheTTL.Duration != 12*time.Second {
		t.Errorf("dirCfg = %+v", dirCfg)
	}
}

func TestLoadMultipleRejectsDuplicateHostNames(t *testing.T) {
	dir := t.TempDir()
	a := filepath.Join(dir, "a.toml")
	b := filepath.Join(dir, "b.toml")

	if err := os.WriteFile(a, []byte("[hosts.dup]\nhostname = \"a.example.com\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b, []byte("[hosts.dup]\nhostname = \"b.example.com\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadMultiple([]string{a, b}); err == nil {
		t.Fatalf("expected error for duplicate host name across config files")
	}
}

func TestDiscoverConfigPathsOrdersPrimaryFirst(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"z.toml", "config.toml", "a.toml", "ignore.txt"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(""), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	paths, err := DiscoverConfigPaths(dir)
	if err != nil {
		t.Fatalf("DiscoverConfigPaths: %v", err)
	}
	want := []string{
		filepath.Join(dir, "config.toml"),
		filepath.Join(dir, "a.toml"),
		filepath.Join(dir, "z.toml"),
	}
	if len(paths) != len(want) {
		t.Fatalf("paths = %v, want %v", paths, want)
	}
	for i := range want {
		if paths[i] != want[i] {
			t.Fatalf("paths[%d] = %q, want %q", i, paths[i], want[i])
		}
	}
}

func TestHostMountSubdirAndCollisionDetection(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "sftp.toml")
	body := `
[hosts.prod_data]
hostname = "prod.example.com"
remote_path = "/srv/data"
mount_subdir = "prod-data"

[hosts.prod_logs]
hostname = "prod.example.com"
remote_path = "/var/log"
mount_subdir = "prod-logs"
`
	if err := os.WriteFile(cfgPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	hosts, err := ResolveHosts(cfg, nil, nil)
	if err != nil {
		t.Fatalf("ResolveHosts: %v", err)
	}
	if len(hosts) != 2 || hosts[0].EffectiveMountDir() != "prod-data" || hosts[1].EffectiveMountDir() != "prod-logs" {
		t.Fatalf("unexpected resolved mount subdirs: %+v", hosts)
	}

	// Colliding mount_subdir values must be rejected.
	cfg.Hosts["prod_logs"].MountSubdir = "prod-data"
	if _, err := ResolveHosts(cfg, nil, nil); err == nil {
		t.Fatalf("expected error for colliding mount_subdir values")
	}

	// Reserved or invalid mount_subdir must be rejected by Validate.
	cfg.Hosts["prod_logs"].MountSubdir = ".status"
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected error for reserved mount_subdir .status")
	}
}
