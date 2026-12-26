// SPDX-License-Identifier: Apache-2.0

package daemon

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestDedupeCSV(t *testing.T) {
	got := DedupeCSV([]string{" a , b ", "b, c", "", " ,a"})
	want := []string{"a", "b", "c"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("DedupeCSV = %v, want %v", got, want)
	}
}

func TestRegisterCommonFlags(t *testing.T) {
	opts := DefaultCommonOptions()
	fs := flag.NewFlagSet("test-daemon", flag.ContinueOnError)
	var buf bytes.Buffer
	fs.SetOutput(&buf)
	RegisterCommonFlags(fs, &opts, "")

	args := []string{
		"-version",
		"-d",
		"-o", "allow_other,ro",
		"-o", "nonempty",
		"-supervise=false",
		"-hang_timeout=30s",
		"-fuse_fd=5",
		"-fuse_proto=7.12",
		"-journal_fd=6",
		"-fuse_probe=/tmp/probe",
	}
	if err := fs.Parse(args); err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if !opts.ShowVersion || !opts.FuseDebug || opts.Supervise {
		t.Fatalf("unexpected bool flags: %+v", opts)
	}
	if opts.HangTimeout != 30*time.Second || opts.FuseFD != 5 || opts.FuseProto != "7.12" || opts.JournalFD != 6 || opts.FuseProbe != "/tmp/probe" {
		t.Fatalf("unexpected supervision flags: %+v", opts)
	}
	if len(opts.MountOptsRaw) != 2 {
		t.Fatalf("MountOptsRaw = %v, want 2 entries", opts.MountOptsRaw)
	}
}

func TestBuildMountOptions(t *testing.T) {
	opts, ro := BuildMountOptions("cloud-fuse", "cloud", []string{"allow_other,nonempty"}, false)
	if ro {
		t.Fatalf("expected readOnly=false")
	}
	if len(opts) != 6 {
		t.Fatalf("len(opts) = %d, want 6", len(opts))
	}

	optsRO, ro2 := BuildMountOptions("cloud-fuse", "cloud", []string{"ro,default_permissions"}, false)
	if !ro2 {
		t.Fatalf("expected readOnly=true")
	}
	if len(optsRO) != 6 {
		t.Fatalf("len(optsRO) = %d, want 6", len(optsRO))
	}

	optsAlwaysRO, ro3 := BuildMountOptions("backup-fuse", "backup", nil, true)
	if !ro3 {
		t.Fatalf("expected readOnly=true when alwaysReadOnly=true")
	}
	if len(optsAlwaysRO) != 5 {
		t.Fatalf("len(optsAlwaysRO) = %d, want 5", len(optsAlwaysRO))
	}
}

func TestValidateMountpoint(t *testing.T) {
	dir := t.TempDir()
	if err := ValidateMountpoint(dir); err != nil {
		t.Fatalf("ValidateMountpoint(dir): %v", err)
	}
	f := filepath.Join(dir, "not-a-dir")
	if err := os.WriteFile(f, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateMountpoint(f); err == nil {
		t.Fatalf("expected error for file mountpoint")
	}
	if err := ValidateMountpoint(filepath.Join(dir, "missing")); err == nil {
		t.Fatalf("expected error for missing mountpoint")
	}
}
