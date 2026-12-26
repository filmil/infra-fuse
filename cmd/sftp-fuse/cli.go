// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/filmil/infra-fuse/pkg/daemon"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

// cliOptions holds parsed command-line arguments for sftp-fuse.
type cliOptions struct {
	daemon.CommonOptions
	configPaths    []string
	sshConfigPath  string
	hosts          []string
	remotePath     string
	attrTTL        time.Duration
	dirTTL         time.Duration
	connectTimeout time.Duration
	keepalive      time.Duration
	strictHostKey  string
	skipLoginCheck bool
	mountpoint     string
}

func parseCLI(args []string, stderr io.Writer) (*cliOptions, error) {
	opts := &cliOptions{
		CommonOptions: daemon.DefaultCommonOptions(),
	}

	fs := flag.NewFlagSet("sftp-fuse", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var configFlags daemon.MultiStringFlag
	var hostFlags daemon.MultiStringFlag

	daemon.RegisterCommonFlags(fs, &opts.CommonOptions, "")
	fs.Var(&configFlags, "config", "TOML configuration file or directory path (repeatable or comma-separated; defaults to $XDG_CONFIG_HOME/infra-fuse/sftp/*.toml)")
	fs.StringVar(&opts.sshConfigPath, "ssh_config", "", "OpenSSH config path (default: ~/.ssh/config)")
	fs.Var(&hostFlags, "host", "SSH host alias to mount under <mountpoint>/<host>/ (repeatable or comma-separated; overrides config host list)")
	fs.StringVar(&opts.remotePath, "remote_path", "", "override remote root directory for all mounted hosts")
	fs.DurationVar(&opts.attrTTL, "attr_ttl", 0, "override metadata attribute cache TTL (e.g. 5s)")
	fs.DurationVar(&opts.dirTTL, "dir_ttl", 0, "override directory listing cache TTL (e.g. 5s)")
	fs.DurationVar(&opts.connectTimeout, "connect_timeout", 0, "override SSH dial and handshake timeout (e.g. 15s)")
	fs.DurationVar(&opts.keepalive, "keepalive", 0, "override SSH keepalive probe interval (e.g. 15s)")
	fs.StringVar(&opts.strictHostKey, "strict_host_key", "", "override host key policy: yes, accept-new, or no")
	fs.BoolVar(&opts.skipLoginCheck, "skip_login_check", false, "skip initial SSH login verification before mounting")

	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: sftp-fuse [options] <mountpoint>\n\n")
		fmt.Fprintf(stderr, "Mounts one or more SSH/SFTP hosts under <mountpoint>/<host>/,\n")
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
	opts.hosts = daemon.DedupeCSV(hostFlags)

	if fs.NArg() > 1 {
		return nil, fmt.Errorf("expected at most one positional mountpoint argument, got %d", fs.NArg())
	}
	if fs.NArg() == 1 {
		opts.mountpoint = fs.Arg(0)
	}
	return opts, nil
}

func buildMountOptions(opts *cliOptions) ([]fuse.MountOption, bool) {
	return daemon.BuildMountOptions("sftp-fuse", "sftp", opts.MountOptsRaw, false)
}
