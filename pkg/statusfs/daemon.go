// SPDX-License-Identifier: Apache-2.0

// Package statusfs renders standardized .status/daemon status files across
// all infra-fuse FUSE daemons.
package statusfs

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/filmil/infra-fuse/pkg/version"
)

// DaemonFormat selects the key-value separator used in .status/daemon.
type DaemonFormat int

const (
	// FormatColon renders lines as "key: value\n" (backup, cloud, dropbox, webdav).
	FormatColon DaemonFormat = iota
	// FormatEquals renders lines as "key=value\n" (gdrive, sftp).
	FormatEquals
)

// Field is an additional daemon-specific key-value pair appended to .status/daemon.
type Field struct {
	Key   string
	Value string
}

// DaemonInfo holds the fields rendered into .status/daemon.
type DaemonInfo struct {
	// Daemon is the binary name (e.g. "cloud-fuse").
	Daemon string
	// Format selects "key: value" or "key=value".
	Format DaemonFormat
	// Supervised reports whether the worker is running under pkg/supervise.
	Supervised bool
	// StandaloneMode names the unsupervised mode (defaults to "direct").
	StandaloneMode string
	// Mountpoint is the mounted host directory.
	Mountpoint string
	// FuseControlPath is the kernel fusectl path, if available.
	FuseControlPath string
	// OmitEmptyFuseControlPath omits the fuse_control_path line when empty.
	OmitEmptyFuseControlPath bool
	// CacheDir is the daemon's base cache directory (defaults to "none").
	CacheDir string
	// StartedAt is when the daemon started serving.
	StartedAt time.Time
	// HangTimeout is the configured supervisor hang timeout.
	HangTimeout time.Duration
	// Extra lists daemon-specific trailing fields.
	Extra []Field
}

// RenderDaemonStatus formats info as the UTF-8 content of .status/daemon.
func RenderDaemonStatus(info DaemonInfo) []byte {
	mode := info.StandaloneMode
	if mode == "" {
		mode = "direct"
	}
	if info.Supervised {
		mode = "supervised"
	}
	cacheDir := info.CacheDir
	if cacheDir == "" {
		cacheDir = "none"
	}

	var b strings.Builder
	writeField := func(k, v string) {
		if info.Format == FormatEquals {
			fmt.Fprintf(&b, "%s=%s\n", k, v)
		} else {
			fmt.Fprintf(&b, "%s: %s\n", k, v)
		}
	}

	writeField("daemon", info.Daemon)
	if info.Format == FormatEquals {
		writeField("version", strings.TrimSpace(strings.ReplaceAll(version.String(info.Daemon), "\n", "; ")))
	} else {
		writeField("version", version.Release)
		writeField("commit", version.GitSHA)
	}
	writeField("pid", fmt.Sprintf("%d", os.Getpid()))
	writeField("mode", mode)
	writeField("mountpoint", info.Mountpoint)
	if info.FuseControlPath != "" || !info.OmitEmptyFuseControlPath {
		writeField("fuse_control_path", info.FuseControlPath)
	}
	writeField("cache_dir", cacheDir)
	if !info.StartedAt.IsZero() {
		writeField("started_at", info.StartedAt.UTC().Format(time.RFC3339))
		if info.Format == FormatEquals {
			writeField("uptime", time.Since(info.StartedAt).Truncate(time.Second).String())
		} else {
			writeField("uptime_seconds", fmt.Sprintf("%d", int64(time.Since(info.StartedAt).Seconds())))
		}
	}
	writeField("hang_timeout", info.HangTimeout.String())
	for _, f := range info.Extra {
		writeField(f.Key, f.Value)
	}
	return []byte(b.String())
}
