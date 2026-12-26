// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/filmil/infra-fuse/internal/gdrive/config"
	"github.com/filmil/infra-fuse/pkg/daemon"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

// cliOptions holds parsed command-line arguments for gdrive-fuse.
type cliOptions struct {
	daemon.CommonOptions
	verbose            bool
	debug              bool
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
	mountpoint         string
}

func parseCLI(args []string, stderr io.Writer) (*cliOptions, error) {
	opts := &cliOptions{
		CommonOptions: daemon.DefaultCommonOptions(),
		xdgBaseDir:    true,
	}

	fs := flag.NewFlagSet("gdrive-fuse", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var labelFlags daemon.MultiStringFlag
	daemon.RegisterCommonFlags(fs, &opts.CommonOptions, "comma-separated FUSE mount options (supports allow_other, nonempty, ro, default_permissions, gdfroot=<dir>)")
	fs.Var(&labelFlags, "label", "account label or email under $XDG_CONFIG_HOME/gdfuse/<label> or ~/.gdfuse/<label> (repeatable or comma-separated; omit to auto-discover)")
	fs.StringVar(&opts.clientID, "id", "", "OAuth2 client ID")
	fs.StringVar(&opts.clientSecret, "secret", "", "OAuth2 client secret")
	fs.BoolVar(&opts.clearCache, "cc", false, "clear local cache before mounting")
	fs.BoolVar(&opts.headless, "headless", false, "enable headless OAuth2 authorization (print URL and read redirected URL or code from stdin)")
	fs.BoolVar(&opts.skipTrash, "skiptrash", false, "permanently delete files on unlink/rmdir instead of trashing")
	fs.StringVar(&opts.configPath, "config", "", "custom config file path (single-account or multi-account TOML)")
	fs.BoolVar(&opts.xdgBaseDir, "xdgbd", true, "use XDG Base Directory paths by default (set -xdgbd=false for ~/.gdfuse)")
	fs.StringVar(&opts.browser, "browser", "", "browser executable for OAuth2 authorization")
	fs.StringVar(&opts.docsMode, "docsmode", "", "Google Docs mode (libreoffice, msoffice, desktop, off)")
	fs.StringVar(&opts.serviceAccountPath, "serviceaccountpath", "", "service account JSON credentials path")
	fs.StringVar(&opts.serviceAccountUser, "serviceaccountuser", "", "Google Workspace user email to impersonate")
	fs.StringVar(&opts.tokenHelper, "token_helper", "", "external command that prints a bearer access token or JSON token object to stdout")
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

	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: gdrive-fuse [options] [mountpoint]\n\n")
		fmt.Fprintf(stderr, "Mounts one or more Google Drive accounts under [mountpoint]/<account>/,\n")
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
	opts.logTo = opts.Log.LogTo
	opts.labels = daemon.DedupeCSV(labelFlags)

	if fs.NArg() > 1 {
		return nil, fmt.Errorf("expected at most one positional mountpoint argument, got %d", fs.NArg())
	}
	if fs.NArg() == 1 {
		opts.mountpoint = fs.Arg(0)
	}

	// Extract gdfroot=<dir> from -o options if provided.
	for _, raw := range opts.MountOptsRaw {
		for _, tok := range strings.Split(raw, ",") {
			tok = strings.TrimSpace(tok)
			if strings.HasPrefix(tok, "gdfroot=") {
				opts.baseDir = strings.TrimPrefix(tok, "gdfroot=")
			}
		}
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
	return daemon.BuildMountOptions("gdrive-fuse", "gdrive", opts.MountOptsRaw, false)
}
