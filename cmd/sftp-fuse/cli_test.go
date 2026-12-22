// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	sftpconfig "github.com/filmil/infra-fuse/internal/sftp/config"
	"github.com/filmil/infra-fuse/internal/sftp/sftptest"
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
		"-debug",
		"-v", "2",
		"-stderrthreshold", "INFO",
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
	if !opts.log.Debug || opts.log.Verbosity != 2 || opts.log.StderrThreshold != "INFO" {
		t.Errorf("log opts = %+v", opts.log)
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

func TestPreflightHostsRefusesStartWithoutSSHKey(t *testing.T) {
	t.Setenv("SSH_AUTH_SOCK", "")
	rootDir := t.TempDir()
	keyDir := t.TempDir()
	srv, err := sftptest.Start(rootDir, keyDir, "alice")
	if err != nil {
		t.Fatalf("sftptest.Start: %v", err)
	}
	defer srv.Close()

	valid := &sftpconfig.HostConfig{
		Name:                  "good",
		HostName:              srv.Host,
		Port:                  srv.Port,
		User:                  srv.User,
		RemotePath:            srv.RootDir,
		IdentityFiles:         []string{srv.KeyPath},
		StrictHostKeyChecking: sftpconfig.StrictHostKeyNo,
		ConnectTimeout:        sftpconfig.Duration{Duration: 3 * time.Second},
	}
	if err := preflightHosts(context.Background(), []*sftpconfig.HostConfig{valid}); err != nil {
		t.Fatalf("preflightHosts(valid): %v", err)
	}

	missingKey := *valid
	missingKey.Name = "nokey"
	missingKey.IdentityFiles = []string{filepath.Join(keyDir, "does-not-exist")}
	if err := preflightHosts(context.Background(), []*sftpconfig.HostConfig{&missingKey}); err == nil {
		t.Fatalf("expected preflightHosts to fail when no SSH key is present")
	}

	// End-to-end run() refuses to start (exit 1) when login fails.
	cfgFile := filepath.Join(t.TempDir(), "sftp.toml")
	cfgBody := "[hosts.nokey]\nhostname = \"" + srv.Host + "\"\nport = 1\nuser = \"alice\"\nidentity_files = [\"/nonexistent/id_ed25519\"]\nstrict_host_key_checking = \"no\"\nconnect_timeout = \"1s\"\n"
	if err := os.WriteFile(cfgFile, []byte(cfgBody), 0o600); err != nil {
		t.Fatal(err)
	}
	mp := t.TempDir()
	if code := run([]string{"-supervise=false", "-config", cfgFile, mp}); code != 1 {
		t.Fatalf("run() without valid SSH login = %d, want 1", code)
	}
}

func TestAdoptedWorkerSkipsMountpointStat(t *testing.T) {
	// An adopted child (-fuse_fd >= 0) must never stat the mountpoint before
	// adopting /dev/fuse, because the supervisor already mounted it and calling
	// os.Stat(mountpoint) would self-deadlock on FUSE_GETATTR.
	cfgFile := filepath.Join(t.TempDir(), "sftp.toml")
	if err := os.WriteFile(cfgFile, []byte("[hosts.eph2]\nhostname = \"127.0.0.1\"\nuser = \"alice\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	nonexistentMP := filepath.Join(t.TempDir(), "not-a-real-dir-to-stat")
	// Passing an invalid fuse_proto causes Adopt to fail cleanly AFTER
	// bypassing validateMountpoint; if validateMountpoint ran it would fail
	// earlier with a stat error on nonexistentMP.
	var stderr bytes.Buffer
	opts, err := parseCLI([]string{
		"-supervise=false",
		"-fuse_fd=999",
		"-fuse_proto=badproto",
		"-config", cfgFile,
		nonexistentMP,
	}, &stderr)
	if err != nil {
		t.Fatalf("parseCLI: %v", err)
	}
	if opts.fuseFD != 999 {
		t.Fatalf("opts.fuseFD = %d, want 999", opts.fuseFD)
	}
	if code := run([]string{
		"-supervise=false",
		"-fuse_fd=999",
		"-fuse_proto=badproto",
		"-config", cfgFile,
		nonexistentMP,
	}); code != 1 {
		t.Fatalf("run(adopted with bad proto) = %d, want 1", code)
	}
}
