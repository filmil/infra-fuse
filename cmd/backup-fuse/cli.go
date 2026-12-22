// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/filmil/infra-fuse/pkg/logging"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

// cliOptions holds parsed command-line arguments for backup-fuse.
type cliOptions struct {
	showVersion    bool
	logging        logging.Options
	fuseDebug      bool
	configPaths    []string
	repos          []string
	checkOnStart   bool
	skipLoginCheck bool
	mountOptsRaw   []string
	mountpoint     string

	// Fortified FUSE supervision options.
	supervise   bool
	hangTimeout time.Duration
	fuseFD      int
	fuseProto   string
	journalFD   int
	fuseProbe   string
}

type multiStringFlag []string

func (m *multiStringFlag) String() string { return strings.Join(*m, ",") }
func (m *multiStringFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}

func parseCLI(args []string, stderr io.Writer) (*cliOptions, error) {
	opts := &cliOptions{
		logging:     logging.DefaultOptions(),
		supervise:   runtime.GOOS == "linux",
		hangTimeout: time.Minute,
		fuseFD:      -1,
		journalFD:   -1,
	}

	fs := flag.NewFlagSet("backup-fuse", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var configFlags multiStringFlag
	var repoFlags multiStringFlag
	var mountOpts multiStringFlag

	fs.BoolVar(&opts.showVersion, "version", false, "show version and exit")
	logging.RegisterFlags(fs, &opts.logging)
	fs.BoolVar(&opts.fuseDebug, "d", false, "enable FUSE protocol debug logging")
	fs.Var(&configFlags, "config", "TOML configuration file or directory path (repeatable or comma-separated; defaults to $XDG_CONFIG_HOME/infra-fuse/backup/*.toml)")
	fs.Var(&repoFlags, "repo", "repository name from config to mount (repeatable or comma-separated; omit to mount all configured repositories)")
	fs.BoolVar(&opts.checkOnStart, "check_on_start", false, "run repository integrity checks on startup")
	fs.BoolVar(&opts.skipLoginCheck, "skip_login_check", false, "skip repository snapshot preflight check before mounting")
	fs.Var(&mountOpts, "o", "comma-separated FUSE mount options (allow_other, nonempty, default_permissions; mount is always read-only)")

	// Fortification flags.
	fs.BoolVar(&opts.supervise, "supervise", runtime.GOOS == "linux", "keep the mount alive across server crashes and hangs (Linux only, default on Linux)")
	fs.DurationVar(&opts.hangTimeout, "hang_timeout", time.Minute, "with -supervise, restart server if probes stall while requests wait (0 disables)")
	fs.IntVar(&opts.fuseFD, "fuse_fd", -1, "internal: inherited /dev/fuse file descriptor")
	fs.StringVar(&opts.fuseProto, "fuse_proto", "", "internal: FUSE protocol version (Major.Minor)")
	fs.IntVar(&opts.journalFD, "journal_fd", -1, "internal: inherited memfd journal file descriptor")
	fs.StringVar(&opts.fuseProbe, "fuse_probe", "", "internal: stat path and exit")

	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: backup-fuse [options] <mountpoint>\n\n")
		fmt.Fprintf(stderr, "Mounts one or more restic and borg backup repositories read-only under\n")
		fmt.Fprintf(stderr, "<mountpoint>/<repo>/snapshots/, alongside .status/, README.md, and AGENTS.md.\n\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if err := opts.logging.Validate(); err != nil {
		return nil, err
	}
	opts.mountOptsRaw = mountOpts
	opts.configPaths = dedupeCSV(configFlags)
	opts.repos = dedupeCSV(repoFlags)

	if fs.NArg() > 1 {
		return nil, fmt.Errorf("expected at most one positional mountpoint argument, got %d", fs.NArg())
	}
	if fs.NArg() == 1 {
		opts.mountpoint = fs.Arg(0)
	}
	return opts, nil
}

func dedupeCSV(raw []string) []string {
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

func buildMountOptions(opts *cliOptions) []fuse.MountOption {
	mountOpts := []fuse.MountOption{
		fuse.FSName("backup-fuse"),
		fuse.Subtype("backup"),
		fuse.VolumeName("backup-fuse"),
		fuse.ReadOnly(),
		fuse.AsyncRead(),
	}
	for _, raw := range opts.mountOptsRaw {
		for _, tok := range strings.Split(raw, ",") {
			tok = strings.TrimSpace(tok)
			switch tok {
			case "", "ro":
				continue
			case "allow_other":
				mountOpts = append(mountOpts, fuse.AllowOther())
			case "nonempty":
				mountOpts = append(mountOpts, fuse.AllowNonEmptyMount())
			case "default_permissions":
				mountOpts = append(mountOpts, fuse.DefaultPermissions())
			}
		}
	}
	return mountOpts
}

func validateMountpoint(p string) error {
	info, err := os.Stat(p)
	if err != nil {
		return fmt.Errorf("mountpoint %s: %w", p, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("mountpoint %s is not a directory", p)
	}
	return nil
}
