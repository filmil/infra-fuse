// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestParseCLIFlags(t *testing.T) {
	var stderr bytes.Buffer
	opts, err := parseCLI([]string{
		"-config", "/tmp/a.toml,/tmp/b.toml",
		"-repo", "laptop",
		"-repo", "nas",
		"-check_on_start",
		"-skip_login_check",
		"-logtostderr",
		"-v=2",
		"-o", "allow_other,nonempty",
		"/mnt/backups",
	}, &stderr)
	if err != nil {
		t.Fatalf("parseCLI: %v", err)
	}
	if opts.mountpoint != "/mnt/backups" {
		t.Fatalf("mountpoint = %q", opts.mountpoint)
	}
	if len(opts.configPaths) != 2 || opts.configPaths[0] != "/tmp/a.toml" || opts.configPaths[1] != "/tmp/b.toml" {
		t.Fatalf("configPaths = %v", opts.configPaths)
	}
	if len(opts.repos) != 2 || opts.repos[0] != "laptop" || opts.repos[1] != "nas" {
		t.Fatalf("repos = %v", opts.repos)
	}
	if !opts.checkOnStart || !opts.skipLoginCheck {
		t.Fatalf("expected checkOnStart and skipLoginCheck true")
	}
	if opts.logging.Verbosity != 2 || !opts.logging.LogToStderr {
		t.Fatalf("unexpected logging options: %+v", opts.logging)
	}
}

func TestVersionAndMissingMountpoint(t *testing.T) {
	if code := run([]string{"-version"}); code != 0 {
		t.Fatalf("run(-version) = %d, want 0", code)
	}
	if code := run([]string{}); code != 2 {
		t.Fatalf("run(empty) = %d, want 2", code)
	}
	var stderr bytes.Buffer
	_, err := parseCLI([]string{"-h"}, &stderr)
	if err == nil || !strings.Contains(stderr.String(), "backup-fuse") {
		t.Fatalf("expected help output, got err=%v stderr=%q", err, stderr.String())
	}
}
