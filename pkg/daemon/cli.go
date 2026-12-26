// SPDX-License-Identifier: Apache-2.0

// Package daemon provides shared CLI flags, mount-option parsing, connection
// setup, and signal-aware serving loops for all infra-fuse FUSE daemons.
package daemon

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/filmil/infra-fuse/pkg/logging"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

// MultiStringFlag collects repeatable flag values into a slice.
type MultiStringFlag []string

// String formats collected values as a comma-separated list.
func (m *MultiStringFlag) String() string { return strings.Join(*m, ",") }

// Set appends v to the flag slice.
func (m *MultiStringFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}

// CommonOptions holds CLI flags shared by every infra-fuse daemon binary.
type CommonOptions struct {
	// ShowVersion prints daemon version information and exits 0.
	ShowVersion bool
	// Log holds shared glog-backed logging flags.
	Log logging.Options
	// FuseDebug enables verbose FUSE protocol debug logging.
	FuseDebug bool
	// MountOptsRaw collects raw -o mount option strings.
	MountOptsRaw MultiStringFlag

	// Supervise keeps the mount alive across worker crashes and hangs on Linux.
	Supervise bool
	// HangTimeout configures how long a stalled probe may wait before restart.
	HangTimeout time.Duration
	// FuseFD is the inherited /dev/fuse file descriptor in supervised workers.
	FuseFD int
	// FuseProto is the inherited FUSE protocol version ("Major.Minor").
	FuseProto string
	// JournalFD is the inherited memfd journal file descriptor in workers.
	JournalFD int
	// FuseProbe stats a single path and exits 0 (used by the supervisor).
	FuseProbe string
}

// DefaultCommonOptions returns CommonOptions initialized with standard defaults.
func DefaultCommonOptions() CommonOptions {
	return CommonOptions{
		Log:         logging.DefaultOptions(),
		Supervise:   runtime.GOOS == "linux",
		HangTimeout: time.Minute,
		FuseFD:      -1,
		JournalFD:   -1,
	}
}

// RegisterCommonFlags registers the standard version, logging, mount-option,
// and supervision flags on fs.
func RegisterCommonFlags(fs *flag.FlagSet, opts *CommonOptions, mountOptsHelp string) {
	if mountOptsHelp == "" {
		mountOptsHelp = "comma-separated FUSE mount options (allow_other, nonempty, ro, default_permissions)"
	}
	fs.BoolVar(&opts.ShowVersion, "version", false, "show version and exit")
	logging.RegisterFlags(fs, &opts.Log)
	fs.BoolVar(&opts.FuseDebug, "d", false, "enable FUSE protocol debug logging")
	fs.Var(&opts.MountOptsRaw, "o", mountOptsHelp)

	fs.BoolVar(&opts.Supervise, "supervise", runtime.GOOS == "linux", "keep the mount alive across server crashes and hangs (Linux only, default on Linux)")
	fs.DurationVar(&opts.HangTimeout, "hang_timeout", time.Minute, "with -supervise, restart server if probes stall while requests wait (0 disables)")
	fs.IntVar(&opts.FuseFD, "fuse_fd", -1, "internal: inherited /dev/fuse file descriptor")
	fs.StringVar(&opts.FuseProto, "fuse_proto", "", "internal: FUSE protocol version (Major.Minor)")
	fs.IntVar(&opts.JournalFD, "journal_fd", -1, "internal: inherited memfd journal file descriptor")
	fs.StringVar(&opts.FuseProbe, "fuse_probe", "", "internal: stat path and exit")
}

// DedupeCSV splits comma-separated flag entries, trims whitespace, drops empty
// tokens, and returns unique values in first-seen order.
func DedupeCSV(raw []string) []string {
	var out []string
	seen := make(map[string]bool)
	for _, entry := range raw {
		for _, tok := range strings.Split(entry, ",") {
			tok = strings.TrimSpace(tok)
			if tok != "" && !seen[tok] {
				seen[tok] = true
				out = append(out, tok)
			}
		}
	}
	return out
}

// BuildMountOptions converts raw -o mount option strings into third_party/fuse
// MountOptions and reports whether read-only mode was requested. When
// alwaysReadOnly is true, fuse.ReadOnly() is always included.
func BuildMountOptions(fsName, subtype string, raw []string, alwaysReadOnly bool) ([]fuse.MountOption, bool) {
	mountOpts := []fuse.MountOption{
		fuse.FSName(fsName),
		fuse.Subtype(subtype),
		fuse.VolumeName(fsName),
		fuse.AsyncRead(),
	}
	readOnly := alwaysReadOnly
	for _, entry := range raw {
		for _, tok := range strings.Split(entry, ",") {
			tok = strings.TrimSpace(tok)
			switch tok {
			case "":
				continue
			case "allow_other":
				mountOpts = append(mountOpts, fuse.AllowOther())
			case "nonempty":
				mountOpts = append(mountOpts, fuse.AllowNonEmptyMount())
			case "ro":
				readOnly = true
			case "default_permissions":
				mountOpts = append(mountOpts, fuse.DefaultPermissions())
			}
		}
	}
	if readOnly {
		mountOpts = append(mountOpts, fuse.ReadOnly())
	}
	return mountOpts, readOnly
}

// ValidateMountpoint verifies that p exists and is a directory.
func ValidateMountpoint(p string) error {
	info, err := os.Stat(p)
	if err != nil {
		return fmt.Errorf("mountpoint %s: %w", p, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("mountpoint %s is not a directory", p)
	}
	return nil
}
