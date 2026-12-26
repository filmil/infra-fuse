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
		"-config", "/etc/cloud/a.toml,/etc/cloud/b.toml",
		"-profile", "r2,gcs",
		"-cache_backend", "sqlite-lru",
		"-hang_timeout", "45s",
		"--logtostderr",
		"--v=2",
		"-o", "allow_other,ro",
		"/home/user/cloud",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseCLI: %v", err)
	}
	if !reflect.DeepEqual(opts.configPaths, []string{"/etc/cloud/a.toml", "/etc/cloud/b.toml"}) {
		t.Errorf("configPaths = %v", opts.configPaths)
	}
	if !reflect.DeepEqual(opts.profiles, []string{"r2", "gcs"}) {
		t.Errorf("profiles = %v", opts.profiles)
	}
	if opts.cacheBackend != "sqlite-lru" || opts.HangTimeout != 45*time.Second || opts.Log.Verbosity != 2 {
		t.Errorf("opts = %+v", opts)
	}
	mountOpts, ro := buildMountOptions(opts)
	if !ro || len(mountOpts) < 5 {
		t.Errorf("buildMountOptions = (len=%d, ro=%v)", len(mountOpts), ro)
	}
}

func TestLoadProfileConfigsFromXDGDir(t *testing.T) {
	dir := t.TempDir()
	xdgCfg := filepath.Join(dir, "cfg")
	cloudDir := filepath.Join(xdgCfg, "infra-fuse", "cloud")
	if err := os.MkdirAll(cloudDir, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_CONFIG_HOME", xdgCfg)
	t.Setenv("XDG_CACHE_HOME", filepath.Join(dir, "cache"))

	if err := os.WriteFile(filepath.Join(cloudDir, "config.toml"), []byte(`
[profiles.prod]
provider = "s3"
region = "us-west-2"
buckets = ["data"]
mount_subdir = "aws-prod"
`), 0o600); err != nil {
		t.Fatal(err)
	}

	profiles, code := loadProfileConfigs(&cliOptions{}, false)
	if code != 0 || len(profiles) != 1 || profiles[0].EffectiveMountDir() != "aws-prod" {
		t.Fatalf("loadProfileConfigs = (%+v, %d)", profiles, code)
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
