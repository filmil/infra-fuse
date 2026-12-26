// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"
	"io"

	"github.com/filmil/infra-fuse/pkg/daemon"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

// cliOptions holds parsed command-line arguments for webdav-fuse.
type cliOptions struct {
	daemon.CommonOptions
	configPaths     []string
	mounts          []string
	cacheBackend    string
	cacheLRUEntries int
	clearCache      bool
	skipLoginCheck  bool
	mountpoint      string
}

func parseCLI(args []string, stderr io.Writer) (*cliOptions, error) {
	opts := &cliOptions{
		CommonOptions: daemon.DefaultCommonOptions(),
	}

	fs := flag.NewFlagSet("webdav-fuse", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var configFlags daemon.MultiStringFlag
	var mountFlags daemon.MultiStringFlag

	daemon.RegisterCommonFlags(fs, &opts.CommonOptions, "")
	fs.Var(&configFlags, "config", "TOML configuration file or directory path (repeatable or comma-separated; defaults to $XDG_CONFIG_HOME/infra-fuse/webdav/*.toml)")
	fs.Var(&mountFlags, "mount", "WebDAV mount name from config to expose (repeatable or comma-separated; omit to mount all configured endpoints)")
	fs.StringVar(&opts.cacheBackend, "cache_backend", "", "metadata cache backend: sqlite (default), snapshot, or sqlite-lru")
	fs.IntVar(&opts.cacheLRUEntries, "cache_lru_entries", 0, "maximum in-memory metadata entries for sqlite-lru backend")
	fs.BoolVar(&opts.clearCache, "cc", false, "clear local cache before mounting")
	fs.BoolVar(&opts.skipLoginCheck, "skip_login_check", false, "skip initial WebDAV endpoint reachability and auth probe before mounting")

	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: webdav-fuse [options] <mountpoint>\n\n")
		fmt.Fprintf(stderr, "Mounts one or more WebDAV endpoints under <mountpoint>/<mount>/,\n")
		fmt.Fprintf(stderr, "alongside .status/, README.md, and AGENTS.md at the mount root.\n\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if err := opts.Log.Validate(); err != nil {
		return nil, err
	}
	opts.configPaths = daemon.DedupeCSV(configFlags)
	opts.mounts = daemon.DedupeCSV(mountFlags)

	if fs.NArg() > 1 {
		return nil, fmt.Errorf("expected at most one positional mountpoint argument, got %d", fs.NArg())
	}
	if fs.NArg() == 1 {
		opts.mountpoint = fs.Arg(0)
	}
	return opts, nil
}

func buildMountOptions(opts *cliOptions) ([]fuse.MountOption, bool) {
	return daemon.BuildMountOptions("webdav-fuse", "webdav", opts.MountOptsRaw, false)
}
