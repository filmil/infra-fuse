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
		"-config", "/etc/webdav/a.toml,/etc/webdav/b.toml",
		"-mount", "nas,nextcloud",
		"-cache_backend", "snapshot",
		"-hang_timeout", "30s",
		"--logtostderr",
		"--v=2",
		"-o", "allow_other,ro",
		"/home/user/w",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseCLI: %v", err)
	}
	if !reflect.DeepEqual(opts.configPaths, []string{"/etc/webdav/a.toml", "/etc/webdav/b.toml"}) {
		t.Errorf("configPaths = %v", opts.configPaths)
	}
	if !reflect.DeepEqual(opts.mounts, []string{"nas", "nextcloud"}) {
		t.Errorf("mounts = %v", opts.mounts)
	}
	if opts.cacheBackend != "snapshot" || opts.hangTimeout != 30*time.Second || opts.log.Verbosity != 2 {
		t.Errorf("opts = %+v", opts)
	}
	mountOpts, ro := buildMountOptions(opts)
	if !ro || len(mountOpts) < 5 {
		t.Errorf("buildMountOptions = (len=%d, ro=%v)", len(mountOpts), ro)
	}
}

func TestLoadMountConfigsFromXDGDir(t *testing.T) {
	dir := t.TempDir()
	xdgCfg := filepath.Join(dir, "cfg")
	davDir := filepath.Join(xdgCfg, "infra-fuse", "webdav")
	if err := os.MkdirAll(davDir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_CONFIG_HOME", xdgCfg)
	t.Setenv("XDG_CACHE_HOME", filepath.Join(dir, "cache"))

	if err := os.WriteFile(filepath.Join(davDir, "config.toml"), []byte(`
[mounts.nas]
url = "https://nas.local/dav"
mount_subdir = "home-nas"
`), 0o600); err != nil {
		t.Fatal(err)
	}

	mounts, code := loadMountConfigs(&cliOptions{}, false)
	if code != 0 || len(mounts) != 1 || mounts[0].EffectiveMountDir() != "home-nas" {
		t.Fatalf("loadMountConfigs = (%+v, %d)", mounts, code)
	}
}

func TestVersionFlagAndMissingMountpoint(t *testing.T) {
	if code := run([]string{"--logtostderr", "-version"}); code != 0 {
		t.Fatalf("run(-version) = %d, want 0", code)
	}
	if code := run([]string{}); code != 2 {
		t.Fatalf("run() = %d, want 2", code)
	}
}
