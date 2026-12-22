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

func TestParseCLIOptionsAndMultiHosts(t *testing.T) {
	var stderr bytes.Buffer
	opts, err := parseCLI([]string{
		"-config", "/etc/sftp/a.toml,/etc/sftp/b.toml",
		"-config", "/etc/sftp/c.toml",
		"-host", "devbox,prod1",
		"-host", "lab2",
		"-o", "allow_other,ro",
		"-attr_ttl", "10s",
		"-keepalive", "20s",
		"-strict_host_key", "accept-new",
		"-hang_timeout", "45s",
		"/home/filmil/m",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseCLI: %v", err)
	}
	wantConfigs := []string{"/etc/sftp/a.toml", "/etc/sftp/b.toml", "/etc/sftp/c.toml"}
	if !reflect.DeepEqual(opts.configPaths, wantConfigs) {
		t.Errorf("configPaths = %v, want %v", opts.configPaths, wantConfigs)
	}
	wantHosts := []string{"devbox", "prod1", "lab2"}
	if !reflect.DeepEqual(opts.hosts, wantHosts) {
		t.Errorf("hosts = %v, want %v", opts.hosts, wantHosts)
	}
	if opts.attrTTL != 10*time.Second || opts.keepalive != 20*time.Second {
		t.Errorf("ttls = (%v, %v)", opts.attrTTL, opts.keepalive)
	}
	if opts.strictHostKey != "accept-new" {
		t.Errorf("strictHostKey = %q", opts.strictHostKey)
	}
	if opts.hangTimeout != 45*time.Second {
		t.Errorf("hangTimeout = %v", opts.hangTimeout)
	}
	if opts.mountpoint != "/home/filmil/m" {
		t.Errorf("mountpoint = %q", opts.mountpoint)
	}
	mountOpts, ro := buildMountOptions(opts)
	if !ro || len(mountOpts) < 5 {
		t.Errorf("buildMountOptions = (len=%d, ro=%v)", len(mountOpts), ro)
	}
}

func TestLoadHostConfigsFromMultipleFilesAndXDGDir(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	cfgDir := filepath.Join(dir, "xdg", "infra-fuse", "sftp")
	if err := os.MkdirAll(cfgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "xdg"))

	f1 := filepath.Join(cfgDir, "one.toml")
	f2 := filepath.Join(cfgDir, "two.toml")
	if err := os.WriteFile(f1, []byte("[hosts.alpha]\nhostname = \"alpha.example.com\"\nuser = \"u1\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f2, []byte("[hosts.beta]\nhostname = \"beta.example.com\"\nuser = \"u2\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Explicit repeatable -config flags.
	opts := &cliOptions{configPaths: []string{f1, f2}}
	hosts, code := loadHostConfigs(opts, false)
	if code != 0 {
		t.Fatalf("loadHostConfigs(explicit) code = %d, want 0", code)
	}
	if len(hosts) != 2 || hosts[0].Name != "alpha" || hosts[1].Name != "beta" {
		t.Fatalf("hosts(explicit) = %+v", hosts)
	}

	// Automatic XDG directory discovery when -config is omitted.
	autoHosts, code := loadHostConfigs(&cliOptions{}, false)
	if code != 0 {
		t.Fatalf("loadHostConfigs(auto) code = %d, want 0", code)
	}
	if len(autoHosts) != 2 || autoHosts[0].Name != "alpha" || autoHosts[1].Name != "beta" {
		t.Fatalf("hosts(auto) = %+v", autoHosts)
	}
}

func TestVersionFlagExitsZero(t *testing.T) {
	if code := run([]string{"-version"}); code != 0 {
		t.Fatalf("run(-version) = %d, want 0", code)
	}
}

func TestMissingMountpointExitsTwo(t *testing.T) {
	if code := run([]string{}); code != 2 {
		t.Fatalf("run() = %d, want 2", code)
	}
}
