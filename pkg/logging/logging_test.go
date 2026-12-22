// SPDX-License-Identifier: Apache-2.0

package logging

import (
	"flag"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/golang/glog"
)

func TestRegisterFlagsAndConfigure(t *testing.T) {
	opts := DefaultOptions()
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	RegisterFlags(fs, &opts)

	logDir := filepath.Join(t.TempDir(), "logs")
	args := []string{
		"-debug",
		"-v", "3",
		"-alsologtostderr",
		"-stderrthreshold", "WARNING",
		"-log_dir", logDir,
	}
	if err := fs.Parse(args); err != nil {
		t.Fatalf("fs.Parse: %v", err)
	}
	if !opts.Debug || opts.Verbosity != 3 || !opts.AlsoLogToStderr || opts.LogDir != logDir {
		t.Fatalf("parsed opts = %+v", opts)
	}

	if err := Configure(opts); err != nil {
		t.Fatalf("Configure: %v", err)
	}
	if _, err := os.Stat(logDir); err != nil {
		t.Fatalf("expected log_dir %s to be created: %v", logDir, err)
	}
	if got := flag.CommandLine.Lookup("v").Value.String(); got != "3" {
		t.Errorf("glog -v = %q, want 3", got)
	}
	if got := flag.CommandLine.Lookup("logtostderr").Value.String(); got != "false" {
		t.Errorf("glog -logtostderr = %q, want false when -log_dir is set", got)
	}
	if got := flag.CommandLine.Lookup("alsologtostderr").Value.String(); got != "true" {
		t.Errorf("glog -alsologtostderr = %q, want true", got)
	}
	if got := flag.CommandLine.Lookup("stderrthreshold").Value.String(); got != "0" && got != "INFO" {
		t.Errorf("glog -stderrthreshold = %q, want 0 (INFO) when -debug is set", got)
	}
}

func TestValidateRejectsInvalidOptions(t *testing.T) {
	bad := DefaultOptions()
	bad.StderrThreshold = "TRACE"
	if err := bad.Validate(); err == nil {
		t.Fatalf("expected error for invalid stderrthreshold")
	}

	badV := DefaultOptions()
	badV.Verbosity = -1
	if err := badV.Validate(); err == nil {
		t.Fatalf("expected error for negative -v")
	}
}
