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

// cliOptions holds parsed command-line arguments for sftp-fuse.
type cliOptions struct {
	showVersion        bool
	log                logging.Options
	fuseDebug          bool
	configPaths        []string
	sshConfigPath      string
	hosts              []string
	remotePath         string
	attrTTL            time.Duration
	dirTTL             time.Duration
	connectTimeout     time.Duration
	keepalive          time.Duration
	strictHostKey      string
	skipLoginCheck     bool
	mountOptsRaw       []string
	mountpoint         string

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
		log:         logging.DefaultOptions(),
		supervise:   runtime.GOOS == "linux",
		hangTimeout: time.Minute,
		fuseFD:      -1,
		journalFD:   -1,
	}

	fs := flag.NewFlagSet("sftp-fuse", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var configFlags multiStringFlag
	var hostFlags multiStringFlag
	var mountOpts multiStringFlag

	fs.BoolVar(&opts.showVersion, "version", false, "show version and exit")
	logging.RegisterFlags(fs, &opts.log)
	fs.BoolVar(&opts.fuseDebug, "d", false, "enable FUSE protocol debug logging")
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
	fs.Var(&mountOpts, "o", "comma-separated FUSE mount options (allow_other, nonempty, ro, default_permissions)")

	// Fortification flags.
	fs.BoolVar(&opts.supervise, "supervise", runtime.GOOS == "linux", "keep the mount alive across server crashes and hangs (Linux only, default on Linux)")
	fs.DurationVar(&opts.hangTimeout, "hang_timeout", time.Minute, "with -supervise, restart server if probes stall while requests wait (0 disables)")
	fs.IntVar(&opts.fuseFD, "fuse_fd", -1, "internal: inherited /dev/fuse file descriptor")
	fs.StringVar(&opts.fuseProto, "fuse_proto", "", "internal: FUSE protocol version (Major.Minor)")
	fs.IntVar(&opts.journalFD, "journal_fd", -1, "internal: inherited memfd journal file descriptor")
	fs.StringVar(&opts.fuseProbe, "fuse_probe", "", "internal: stat path and exit")

	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: sftp-fuse [options] <mountpoint>\n\n")
		fmt.Fprintf(stderr, "Mounts one or more SSH/SFTP hosts under <mountpoint>/<host>/,\n")
		fmt.Fprintf(stderr, "alongside .status/, README.md, and AGENTS.md at the mount root.\n\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if err := opts.log.Validate(); err != nil {
		return nil, err
	}
	opts.mountOptsRaw = mountOpts

	seenCfg := make(map[string]bool)
	for _, raw := range configFlags {
		for _, tok := range strings.Split(raw, ",") {
			tok = strings.TrimSpace(tok)
			if tok != "" && !seenCfg[tok] {
				seenCfg[tok] = true
				opts.configPaths = append(opts.configPaths, tok)
			}
		}
	}

	seen := make(map[string]bool)
	for _, raw := range hostFlags {
		for _, tok := range strings.Split(raw, ",") {
			tok = strings.TrimSpace(tok)
			if tok != "" && !seen[tok] {
				seen[tok] = true
				opts.hosts = append(opts.hosts, tok)
			}
		}
	}

	if fs.NArg() > 1 {
		return nil, fmt.Errorf("expected at most one positional mountpoint argument, got %d", fs.NArg())
	}
	if fs.NArg() == 1 {
		opts.mountpoint = fs.Arg(0)
	}
	return opts, nil
}

func buildMountOptions(opts *cliOptions) ([]fuse.MountOption, bool) {
	mountOpts := []fuse.MountOption{
		fuse.FSName("sftp-fuse"),
		fuse.Subtype("sftp"),
		fuse.VolumeName("sftp-fuse"),
		fuse.AsyncRead(),
	}
	readOnly := false
	for _, raw := range opts.mountOptsRaw {
		for _, tok := range strings.Split(raw, ",") {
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
