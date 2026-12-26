// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestDispatchVersionAndGlogFlags(t *testing.T) {
	var out, errBuf bytes.Buffer
	code := dispatch("infra-fuse", []string{"--logtostderr", "--v=2", "-version"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr = %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "infra-fuse") {
		t.Fatalf("stdout = %q, want infra-fuse", out.String())
	}
}

func TestDispatchHelp(t *testing.T) {
	var out, errBuf bytes.Buffer
	code := dispatch("infra-fuse", []string{"-h"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
	for _, want := range []string{"backup-fuse", "cloud-fuse", "dropbox-fuse", "gdrive-fuse", "sftp-fuse", "webdav-fuse"} {
		if !strings.Contains(errBuf.String(), want) {
			t.Fatalf("help output missing %q:\n%s", want, errBuf.String())
		}
	}
}

func TestDispatchUnknownSubcommand(t *testing.T) {
	var out, errBuf bytes.Buffer
	code := dispatch("infra-fuse", []string{"unknown-daemon"}, &out, &errBuf)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
	if !strings.Contains(errBuf.String(), "unknown daemon") {
		t.Fatalf("stderr = %q, want unknown daemon", errBuf.String())
	}
}

func TestDispatchBySubcommandAndSymlink(t *testing.T) {
	for _, sub := range []string{"backup", "backup-fuse", "cloud", "cloud-fuse", "dropbox", "dropbox-fuse", "gdrive", "gdrive-fuse", "sftp", "sftp-fuse", "webdav", "webdav-fuse"} {
		var out, errBuf bytes.Buffer
		if code := dispatch("infra-fuse", []string{sub, "-version"}, &out, &errBuf); code != 0 {
			t.Errorf("dispatch(infra-fuse, %s -version) = %d, stderr = %s", sub, code, errBuf.String())
		}
	}
	for _, link := range []string{"/usr/local/bin/backup-fuse", "/usr/local/bin/cloud-fuse", "/usr/local/bin/dropbox-fuse", "/usr/local/bin/gdrive-fuse", "/usr/local/bin/sftp-fuse", "/usr/local/bin/webdav-fuse"} {
		var out, errBuf bytes.Buffer
		if code := dispatch(link, []string{"-version"}, &out, &errBuf); code != 0 {
			t.Errorf("dispatch(%s, -version) = %d, stderr = %s", link, code, errBuf.String())
		}
	}
}
