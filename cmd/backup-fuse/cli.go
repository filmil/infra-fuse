// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"
	"io"

	"github.com/filmil/infra-fuse/pkg/daemon"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

// cliOptions holds parsed command-line arguments for backup-fuse.
type cliOptions struct {
	daemon.CommonOptions
	configPaths    []string
	repos          []string
	checkOnStart   bool
	skipLoginCheck bool
	mountpoint     string
}

func parseCLI(args []string, stderr io.Writer) (*cliOptions, error) {
	opts := &cliOptions{
		CommonOptions: daemon.DefaultCommonOptions(),
	}

	fs := flag.NewFlagSet("backup-fuse", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var configFlags daemon.MultiStringFlag
	var repoFlags daemon.MultiStringFlag

	daemon.RegisterCommonFlags(fs, &opts.CommonOptions, "comma-separated FUSE mount options (allow_other, nonempty, default_permissions; mount is always read-only)")
	fs.Var(&configFlags, "config", "TOML configuration file or directory path (repeatable or comma-separated; defaults to $XDG_CONFIG_HOME/infra-fuse/backup/*.toml)")
	fs.Var(&repoFlags, "repo", "repository name from config to mount (repeatable or comma-separated; omit to mount all configured repositories)")
	fs.BoolVar(&opts.checkOnStart, "check_on_start", false, "run repository integrity checks on startup")
	fs.BoolVar(&opts.skipLoginCheck, "skip_login_check", false, "skip repository snapshot preflight check before mounting")

	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: backup-fuse [options] <mountpoint>\n\n")
		fmt.Fprintf(stderr, "Mounts one or more restic and borg backup repositories read-only under\n")
		fmt.Fprintf(stderr, "<mountpoint>/<repo>/snapshots/, alongside .status/, README.md, and AGENTS.md.\n\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if err := opts.Log.Validate(); err != nil {
		return nil, err
	}
	opts.configPaths = daemon.DedupeCSV(configFlags)
	opts.repos = daemon.DedupeCSV(repoFlags)

	if fs.NArg() > 1 {
		return nil, fmt.Errorf("expected at most one positional mountpoint argument, got %d", fs.NArg())
	}
	if fs.NArg() == 1 {
		opts.mountpoint = fs.Arg(0)
	}
	return opts, nil
}

func buildMountOptions(opts *cliOptions) []fuse.MountOption {
	mountOpts, _ := daemon.BuildMountOptions("backup-fuse", "backup", opts.MountOptsRaw, true)
	return mountOpts
}
