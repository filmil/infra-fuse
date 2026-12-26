// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"
	"io"

	"github.com/filmil/infra-fuse/pkg/daemon"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

// cliOptions holds parsed command-line arguments for dropbox-fuse.
type cliOptions struct {
	daemon.CommonOptions
	verbose         bool
	debug           bool
	configPaths     []string
	accounts        []string
	cacheBackend    string
	cacheLRUEntries int
	clearCache      bool
	mountpoint      string
}

func parseCLI(args []string, stderr io.Writer) (*cliOptions, error) {
	opts := &cliOptions{
		CommonOptions: daemon.DefaultCommonOptions(),
	}

	fs := flag.NewFlagSet("dropbox-fuse", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var configFlags daemon.MultiStringFlag
	var acctFlags daemon.MultiStringFlag

	daemon.RegisterCommonFlags(fs, &opts.CommonOptions, "")
	fs.Var(&configFlags, "config", "TOML configuration file or directory path (repeatable or comma-separated; defaults to $XDG_CONFIG_HOME/infra-fuse/dropbox/*.toml)")
	fs.Var(&acctFlags, "account", "Dropbox account name from config to mount (repeatable or comma-separated; omit to mount all configured accounts)")
	fs.StringVar(&opts.cacheBackend, "cache_backend", "", "metadata cache backend: sqlite (default), snapshot, or sqlite-lru")
	fs.IntVar(&opts.cacheLRUEntries, "cache_lru_entries", 0, "maximum in-memory metadata entries for sqlite-lru backend")
	fs.BoolVar(&opts.clearCache, "cc", false, "clear local cache before mounting")

	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: dropbox-fuse [options] <mountpoint>\n\n")
		fmt.Fprintf(stderr, "Mounts one or more Dropbox accounts under <mountpoint>/<account>/,\n")
		fmt.Fprintf(stderr, "alongside .status/, README.md, and AGENTS.md at the mount root.\n\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if err := opts.Log.Validate(); err != nil {
		return nil, err
	}
	opts.debug = opts.Log.Debug
	opts.verbose = opts.Log.Verbose || opts.Log.Debug
	opts.configPaths = daemon.DedupeCSV(configFlags)
	opts.accounts = daemon.DedupeCSV(acctFlags)

	if fs.NArg() > 1 {
		return nil, fmt.Errorf("expected at most one positional mountpoint argument, got %d", fs.NArg())
	}
	if fs.NArg() == 1 {
		opts.mountpoint = fs.Arg(0)
	}
	return opts, nil
}

func buildMountOptions(opts *cliOptions) ([]fuse.MountOption, bool) {
	return daemon.BuildMountOptions("dropbox-fuse", "dropbox", opts.MountOptsRaw, false)
}
