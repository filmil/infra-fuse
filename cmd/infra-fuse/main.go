// SPDX-License-Identifier: Apache-2.0

// Command infra-fuse is a single multi-call binary bundling all six
// infra-fuse FUSE daemons (backup-fuse, cloud-fuse, dropbox-fuse,
// gdrive-fuse, sftp-fuse, and webdav-fuse).
//
// Dispatch order:
//  1. If argv[0]'s basename matches a daemon name (for example via a symlink
//     named gdrive-fuse -> infra-fuse), run that daemon with os.Args[1:].
//  2. If os.Args[1] matches a daemon name or short alias (backup, cloud,
//     dropbox, gdrive, sftp, webdav), run that daemon with os.Args[2:].
//  3. Otherwise parse top-level flags (-version, -fuse_probe, standard glog
//     flags, -h) and print usage.
//
// Exit statuses:
//   - 0: clean exit (-version, -h, probe, or dispatched daemon exit 0)
//   - 1: runtime error from a dispatched daemon
//   - 2: unknown subcommand or invalid top-level flags
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	backupapp "github.com/filmil/infra-fuse/internal/backup/app"
	cloudapp "github.com/filmil/infra-fuse/internal/cloud/app"
	dropboxapp "github.com/filmil/infra-fuse/internal/dropbox/app"
	gdriveapp "github.com/filmil/infra-fuse/internal/gdrive/app"
	sftpapp "github.com/filmil/infra-fuse/internal/sftp/app"
	webdavapp "github.com/filmil/infra-fuse/internal/webdav/app"
	"github.com/filmil/infra-fuse/pkg/logging"
	"github.com/filmil/infra-fuse/pkg/supervise"
	"github.com/filmil/infra-fuse/pkg/version"
)

const binaryName = "infra-fuse"

type runner func(args []string) int

var dispatchTable = map[string]runner{
	"backup":       backupapp.Run,
	"backup-fuse":  backupapp.Run,
	"cloud":        cloudapp.Run,
	"cloud-fuse":   cloudapp.Run,
	"dropbox":      dropboxapp.Run,
	"dropbox-fuse": dropboxapp.Run,
	"gdrive":       gdriveapp.Run,
	"gdrive-fuse":  gdriveapp.Run,
	"sftp":         sftpapp.Run,
	"sftp-fuse":    sftpapp.Run,
	"webdav":       webdavapp.Run,
	"webdav-fuse":  webdavapp.Run,
}

func main() {
	os.Exit(dispatch(os.Args[0], os.Args[1:], os.Stdout, os.Stderr))
}

func dispatch(argv0 string, args []string, stdout, stderr io.Writer) int {
	// 1. BusyBox-style argv[0] dispatch when invoked via a symlink.
	base := filepath.Base(argv0)
	if fn, ok := dispatchTable[base]; ok && base != binaryName {
		return fn(args)
	}

	// 2. Explicit subcommand dispatch: infra-fuse <daemon> [flags...]
	if len(args) > 0 {
		if fn, ok := dispatchTable[args[0]]; ok {
			return fn(args[1:])
		}
	}

	// 3. Top-level flags (-version, -fuse_probe, glog flags, -h).
	var (
		showVersion bool
		fuseProbe   string
		logOpts     = logging.DefaultOptions()
	)
	fs := flag.NewFlagSet(binaryName, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.BoolVar(&showVersion, "version", false, "show version and exit")
	fs.StringVar(&fuseProbe, "fuse_probe", "", "internal: stat path and exit")
	logging.RegisterFlags(fs, &logOpts)
	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage:\n")
		fmt.Fprintf(stderr, "  infra-fuse <daemon> [daemon-options] [mountpoint]\n")
		fmt.Fprintf(stderr, "  <daemon> [daemon-options] [mountpoint]   (via symlink to infra-fuse)\n\n")
		fmt.Fprintf(stderr, "Available daemons:\n")
		fmt.Fprintf(stderr, "  backup, backup-fuse    Read-only restic and borg backup repository FUSE daemon\n")
		fmt.Fprintf(stderr, "  cloud, cloud-fuse      Multi-profile S3, R2, MinIO, and GCS FUSE daemon\n")
		fmt.Fprintf(stderr, "  dropbox, dropbox-fuse  Multi-account Dropbox FUSE daemon\n")
		fmt.Fprintf(stderr, "  gdrive, gdrive-fuse    Multi-account Google Drive FUSE daemon\n")
		fmt.Fprintf(stderr, "  sftp, sftp-fuse        Multi-host resilient SFTP FUSE daemon\n")
		fmt.Fprintf(stderr, "  webdav, webdav-fuse    Multi-endpoint WebDAV FUSE daemon\n\n")
		fmt.Fprintf(stderr, "Top-level options:\n")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if err := logOpts.Validate(); err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", binaryName, err)
		return 2
	}
	if supervise.HandleProbe(fuseProbe) {
		return 0
	}
	if showVersion {
		fmt.Fprint(stdout, version.String(binaryName))
		return 0
	}
	if fs.NArg() > 0 {
		sub := fs.Arg(0)
		if fn, ok := dispatchTable[sub]; ok {
			return fn(fs.Args()[1:])
		}
		fmt.Fprintf(stderr, "%s: unknown daemon %q (run %s -h for usage)\n", binaryName, sub, binaryName)
		return 2
	}
	fs.Usage()
	return 2
}
