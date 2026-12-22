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

	"github.com/filmil/infra-fuse/internal/gdrive/config"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

// cliOptions holds parsed command-line arguments for gdrive-fuse.
type cliOptions struct {
	showVersion        bool
	verbose            bool
	debug              bool
	fuseDebug          bool
	labels             []string
	clientID           string
	clientSecret       string
	clearCache         bool
	headless           bool
	skipTrash          bool
	baseDir            string
	configPath         string
	xdgBaseDir         bool
	browser            string
	docsMode           string
	serviceAccountPath string
	serviceAccountUser string
	tokenHelper        string
	logTo              string
	scope              string
	redirectURI        string
	device             bool
	port               int
	cacheBackend       string
	cacheLRUEntries    int
	mountOptsRaw       []string
	mountpoint         string

	// Fortified FUSE supervision options (matching filmil/upspin upspinfs).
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
		xdgBaseDir:  true,
		supervise:   runtime.GOOS == "linux",
		hangTimeout: time.Minute,
		fuseFD:      -1,
		journalFD:   -1,
	}

	fs := flag.NewFlagSet("gdrive-fuse", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var labelFlags multiStringFlag
	fs.BoolVar(&opts.showVersion, "version", false, "show version and exit")
	fs.BoolVar(&opts.verbose, "verbose", false, "enable verbose logging")
	fs.BoolVar(&opts.debug, "debug", false, "enable debug mode (implies -verbose)")
	fs.BoolVar(&opts.fuseDebug, "d", false, "enable FUSE protocol debug logging")
	fs.Var(&labelFlags, "label", "account label or email under $XDG_CONFIG_HOME/gdfuse/<label> or ~/.gdfuse/<label> (repeatable or comma-separated; omit to auto-discover)")
	fs.StringVar(&opts.clientID, "id", "", "OAuth2 client ID")
	fs.StringVar(&opts.clientSecret, "secret", "", "OAuth2 client secret")
	fs.BoolVar(&opts.clearCache, "cc", false, "clear local cache before mounting")
	fs.BoolVar(&opts.headless, "headless", false, "enable headless OAuth2 authorization")
	fs.BoolVar(&opts.skipTrash, "skiptrash", false, "permanently delete files on unlink/rmdir instead of trashing")
	fs.StringVar(&opts.configPath, "config", "", "custom config file path (single-account use)")
	fs.BoolVar(&opts.xdgBaseDir, "xdgbd", true, "use XDG Base Directory paths by default (set -xdgbd=false for ~/.gdfuse)")
	fs.StringVar(&opts.browser, "browser", "", "browser executable for OAuth2 authorization")
	fs.StringVar(&opts.docsMode, "docsmode", "", "Google Docs mode (libreoffice, msoffice, desktop, off)")
	fs.StringVar(&opts.serviceAccountPath, "serviceaccountpath", "", "service account JSON credentials path")
	fs.StringVar(&opts.serviceAccountUser, "serviceaccountuser", "", "Google Workspace user email to impersonate")
	fs.StringVar(&opts.tokenHelper, "token_helper", "", "external command that prints a bearer access token or JSON token object to stdout")
	fs.StringVar(&opts.logTo, "log_to", "", "log destination (stdout, -, stderr, or file path)")
	fs.StringVar(&opts.scope, "scope", "", "custom Drive API OAuth2 scope")
	fs.StringVar(&opts.redirectURI, "redirect_uri", "", "custom Drive API OAuth2 redirect URI")
	fs.BoolVar(&opts.device, "device", false, "use OAuth2 for Devices flow")
	fs.IntVar(&opts.port, "port", 0, "override OAuth2 loopback server port")
	fs.StringVar(&opts.cacheBackend, "cache_backend", "", "metadata cache backend: sqlite (default), snapshot, or sqlite-lru")
	fs.IntVar(&opts.cacheLRUEntries, "cache_lru_entries", 0, "maximum in-memory metadata entries for sqlite-lru backend (0 uses config default)")

	// Compatibility no-op flags matching google-drive-ocamlfuse.
	var multiThread, singleThread bool
	fs.BoolVar(&multiThread, "m", true, "run in multi-threaded mode (default)")
	fs.BoolVar(&singleThread, "s", false, "accepted for google-drive-ocamlfuse CLI compatibility")

	var mountOpts multiStringFlag
	fs.Var(&mountOpts, "o", "comma-separated FUSE mount options (supports allow_other, nonempty, ro, default_permissions, gdfroot=<dir>)")

	// Fortification flags.
	fs.BoolVar(&opts.supervise, "supervise", runtime.GOOS == "linux", "keep the mount alive across server crashes and hangs (Linux only, default on Linux)")
	fs.DurationVar(&opts.hangTimeout, "hang_timeout", time.Minute, "with -supervise, restart server if probes stall while requests wait (0 disables)")
	fs.IntVar(&opts.fuseFD, "fuse_fd", -1, "internal: inherited /dev/fuse file descriptor")
	fs.StringVar(&opts.fuseProto, "fuse_proto", "", "internal: FUSE protocol version (Major.Minor)")
	fs.IntVar(&opts.journalFD, "journal_fd", -1, "internal: inherited memfd journal file descriptor")
	fs.StringVar(&opts.fuseProbe, "fuse_probe", "", "internal: stat path and exit")

	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: gdrive-fuse [options] [mountpoint]\n\n")
		fmt.Fprintf(stderr, "Mounts one or more Google Drive accounts under [mountpoint]/<account>/,\n")
		fmt.Fprintf(stderr, "alongside .status/, README.md, and AGENTS.md at the mount root.\n\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if opts.debug {
		opts.verbose = true
	}
	opts.mountOptsRaw = mountOpts

	seen := make(map[string]bool)
	for _, raw := range labelFlags {
		for _, tok := range strings.Split(raw, ",") {
			tok = strings.TrimSpace(tok)
			if tok != "" && !seen[tok] {
				seen[tok] = true
				opts.labels = append(opts.labels, tok)
			}
		}
	}

	if fs.NArg() > 1 {
		return nil, fmt.Errorf("expected at most one positional mountpoint argument, got %d", fs.NArg())
	}
	if fs.NArg() == 1 {
		opts.mountpoint = fs.Arg(0)
	}

	// Extract gdfroot=<dir> from -o options if provided.
	for _, raw := range opts.mountOptsRaw {
		for _, tok := range strings.Split(raw, ",") {
			tok = strings.TrimSpace(tok)
			if strings.HasPrefix(tok, "gdfroot=") {
				opts.baseDir = strings.TrimPrefix(tok, "gdfroot=")
			}
		}
	}
	if len(opts.labels) > 1 && opts.configPath != "" {
		return nil, fmt.Errorf("-config cannot be combined with multiple -label values")
	}
	return opts, nil
}

// resolveLabels returns the list of account labels to mount or authorize.
func resolveLabels(opts *cliOptions) []string {
	if len(opts.labels) > 0 {
		return opts.labels
	}
	if opts.configPath != "" {
		return []string{config.DefaultLabel}
	}
	if discovered := config.DiscoverLabels(opts.baseDir, opts.xdgBaseDir); len(discovered) > 0 {
		return discovered
	}
	return []string{config.DefaultLabel}
}

// buildMountOptions translates -o mount options into third_party/fuse MountOptions.
func buildMountOptions(opts *cliOptions) ([]fuse.MountOption, bool) {
	mountOpts := []fuse.MountOption{
		fuse.FSName("gdrive-fuse"),
		fuse.Subtype("gdrive"),
		fuse.VolumeName("gdrive-fuse"),
		fuse.AsyncRead(),
	}
	readOnly := false
	for _, raw := range opts.mountOptsRaw {
		for _, tok := range strings.Split(raw, ",") {
			tok = strings.TrimSpace(tok)
			switch {
			case tok == "", strings.HasPrefix(tok, "gdfroot="):
				continue
			case tok == "allow_other":
				mountOpts = append(mountOpts, fuse.AllowOther())
			case tok == "nonempty":
				mountOpts = append(mountOpts, fuse.AllowNonEmptyMount())
			case tok == "ro":
				readOnly = true
			case tok == "default_permissions":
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
