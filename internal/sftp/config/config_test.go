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
