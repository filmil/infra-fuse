// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"reflect"
	"testing"
	"time"
)

func TestParseCLIOptionsAndMultiHosts(t *testing.T) {
	var stderr bytes.Buffer
	opts, err := parseCLI([]string{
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
