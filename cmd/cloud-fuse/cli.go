// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"
	"io"

	"github.com/filmil/infra-fuse/pkg/daemon"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

// cliOptions holds parsed command-line arguments for cloud-fuse.
type cliOptions struct {
	daemon.CommonOptions
	configPaths     []string
	profiles        []string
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

	fs := flag.NewFlagSet("cloud-fuse", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var configFlags daemon.MultiStringFlag
	var profileFlags daemon.MultiStringFlag

	daemon.RegisterCommonFlags(fs, &opts.CommonOptions, "")
	fs.Var(&configFlags, "config", "TOML configuration file or directory path (repeatable or comma-separated; defaults to $XDG_CONFIG_HOME/infra-fuse/cloud/*.toml)")
	fs.Var(&profileFlags, "profile", "cloud profile name from config to mount (repeatable or comma-separated; omit to mount all configured profiles)")
	fs.StringVar(&opts.cacheBackend, "cache_backend", "", "metadata cache backend: sqlite (default), snapshot, or sqlite-lru")
	fs.IntVar(&opts.cacheLRUEntries, "cache_lru_entries", 0, "maximum in-memory metadata entries for sqlite-lru backend")
	fs.BoolVar(&opts.clearCache, "cc", false, "clear local cache before mounting")
	fs.BoolVar(&opts.skipLoginCheck, "skip_login_check", false, "skip initial bucket/auth verification before mounting")

	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: cloud-fuse [options] <mountpoint>\n\n")
		fmt.Fprintf(stderr, "Mounts one or more S3, Cloudflare R2, MinIO, or GCS profiles under\n")
		fmt.Fprintf(stderr, "<mountpoint>/<profile>/<bucket>/, alongside .status/, README.md, and AGENTS.md.\n\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if err := opts.Log.Validate(); err != nil {
		return nil, err
	}
	opts.configPaths = daemon.DedupeCSV(configFlags)
	opts.profiles = daemon.DedupeCSV(profileFlags)

	if fs.NArg() > 1 {
		return nil, fmt.Errorf("expected at most one positional mountpoint argument, got %d", fs.NArg())
	}
	if fs.NArg() == 1 {
		opts.mountpoint = fs.Arg(0)
	}
	return opts, nil
}

func buildMountOptions(opts *cliOptions) ([]fuse.MountOption, bool) {
	return daemon.BuildMountOptions("cloud-fuse", "cloud", opts.MountOptsRaw, false)
}
