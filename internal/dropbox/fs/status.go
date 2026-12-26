// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/filmil/infra-fuse/pkg/version"
)

const (
	// StatusDirName is the synthetic root directory holding live status files.
	StatusDirName = ".status"
	// StatusDirPath is the mount-root path of the status directory.
	StatusDirPath = "/.status"
	// RootReadmeName is the synthetic README file at the mount root.
	RootReadmeName = "README.md"
	// RootReadmePath is the mount-root path of the synthetic README file.
	RootReadmePath = "/README.md"
	// RootAgentsName is the synthetic agent instructions file at the mount root.
	RootAgentsName = "AGENTS.md"
	// RootAgentsPath is the mount-root path of the synthetic agent guide.
	RootAgentsPath = "/AGENTS.md"
)

// AccountMount binds one mount root subdirectory to its Dropbox Engine or
// initialization error.
type AccountMount struct {
	// Label is the top-level directory name under the mount root.
	Label string
	// Engine serves Dropbox files for this account.
	Engine *Engine
	// InitError records a startup or authorization failure for this account.
	InitError string
	// ConfigPath records the resolved configuration file path.
	ConfigPath string
	// CacheDir records the resolved cache directory.
	CacheDir string
}

// MultiOptions configures a multi-account dropbox-fuse mount.
type MultiOptions struct {
	// Mountpoint is the host directory where the filesystem is mounted.
	Mountpoint string
	// FuseControlPath is the kernel fusectl control path for this mount.
	FuseControlPath string
	// CacheDir records the daemon's base cache directory reported in .status/daemon.
	CacheDir string
	// Accounts lists all Dropbox accounts exposed under Mountpoint.
	Accounts []AccountMount
	// Supervised reports whether the serving process runs under pkg/supervise.
	Supervised bool
	// HangTimeout records the configured supervisor hang timeout.
	HangTimeout time.Duration
	// UID and GID own synthetic root entries (default current process UID/GID).
	UID uint32
	GID uint32
}

func (f *FuseFS) sortedAccountNames() []string {
	names := make([]string, 0, len(f.accounts))
	for name := range f.accounts {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (f *FuseFS) accountStatus(am *AccountMount) AccountStatus {
	if am.Engine != nil {
		return am.Engine.StatusSnapshot()
	}
	return AccountStatus{
		Name:        am.Label,
		MountSubdir: am.Label,
		State:       "error",
		ConfigPath:  am.ConfigPath,
		CacheDir:    am.CacheDir,
		LastError:   am.InitError,
	}
}

func (f *FuseFS) renderRootReadme() []byte {
	var b strings.Builder
	b.WriteString("# Dropbox FUSE Mount\n\n")
	b.WriteString("This directory is served by `dropbox-fuse` from the `infra-fuse` daemon suite.\n")
	b.WriteString("Each configured Dropbox account appears as a subdirectory under this mount point.\n\n")
	b.WriteString("## Layout\n\n")
	b.WriteString("- `<account>/`: files and folders for that Dropbox account.\n")
	b.WriteString("- `.status/`: read-only live status files for the daemon and every mounted account.\n")
	b.WriteString("- `README.md`: this overview of the mount point.\n")
	b.WriteString("- `AGENTS.md`: instructions for AI coding assistants accessing this mount.\n\n")
	b.WriteString("## Mounted accounts\n\n")
	names := f.sortedAccountNames()
	if len(names) == 0 {
		b.WriteString("No accounts are currently configured.\n")
	} else {
		for _, name := range names {
			st := f.accountStatus(f.accounts[name])
			fmt.Fprintf(&b, "- `%s/` (state: `%s`, read_only: `%t`, cache_backend: `%s`)\n", name, st.State, st.ReadOnly, st.CacheBackend)
		}
	}
	return []byte(b.String())
}

func (f *FuseFS) renderRootAgents() []byte {
	var b strings.Builder
	b.WriteString("# Agent Guide for Dropbox FUSE Mount\n\n")
	b.WriteString("This directory is a live FUSE mount backed by Dropbox via `dropbox-fuse`.\n\n")
	b.WriteString("## Rules\n\n")
	b.WriteString("1. Check `.status/accounts` first to see which accounts are mounted and ready.\n")
	b.WriteString("2. Never write to `.status/`, `README.md`, or `AGENTS.md`; they are read-only synthetic files.\n")
	b.WriteString("3. Prefer targeted lookups over recursive full-tree scans to keep Dropbox API calls low.\n")
	b.WriteString("4. Files written under `<account>/` are buffered locally and uploaded on flush or close.\n\n")
	b.WriteString("## Available accounts\n\n")
	for _, name := range f.sortedAccountNames() {
		st := f.accountStatus(f.accounts[name])
		fmt.Fprintf(&b, "- `%s/` (state=%s, read_only=%t)\n", name, st.State, st.ReadOnly)
	}
	return []byte(b.String())
}

func (f *FuseFS) renderDaemonStatus() []byte {
	mode := "direct"
	if f.supervised {
		mode = "supervised"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "daemon: %s\n", DaemonName)
	fmt.Fprintf(&b, "version: %s\n", version.Release)
	fmt.Fprintf(&b, "commit: %s\n", version.GitSHA)
	fmt.Fprintf(&b, "pid: %d\n", os.Getpid())
	fmt.Fprintf(&b, "mode: %s\n", mode)
	fmt.Fprintf(&b, "mountpoint: %s\n", f.mountpoint)
	if f.fuseControlPath != "" {
		fmt.Fprintf(&b, "fuse_control_path: %s\n", f.fuseControlPath)
	}
	cacheDir := f.cacheDir
	if cacheDir == "" {
		cacheDir = "none"
	}
	fmt.Fprintf(&b, "cache_dir: %s\n", cacheDir)
	fmt.Fprintf(&b, "started_at: %s\n", f.startedAt.UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "uptime_seconds: %d\n", int64(time.Since(f.startedAt).Seconds()))
	fmt.Fprintf(&b, "hang_timeout: %s\n", f.hangTimeout)
	fmt.Fprintf(&b, "accounts: %d\n", len(f.accounts))
	return []byte(b.String())
}

func (f *FuseFS) renderAccountsStatus() []byte {
	var b strings.Builder
	b.WriteString("ACCOUNT\tSTATE\tREAD_ONLY\tCACHE_BACKEND\tCACHE_BYTES\tMETADATA_ENTRIES\tLAST_SYNC\tLAST_ERROR\n")
	for _, name := range f.sortedAccountNames() {
		st := f.accountStatus(f.accounts[name])
		syncStr := "-"
		if !st.LastSync.IsZero() {
			syncStr = st.LastSync.UTC().Format(time.RFC3339)
		}
		errStr := "-"
		if st.LastError != "" {
			errStr = strings.ReplaceAll(st.LastError, "\t", " ")
		}
		fmt.Fprintf(&b, "%s\t%s\t%t\t%s\t%d\t%d\t%s\t%s\n",
			name, st.State, st.ReadOnly, st.CacheBackend, st.DiskCacheBytes, st.MetadataEntries, syncStr, errStr)
	}
	return []byte(b.String())
}

func (f *FuseFS) renderAccountDetail(name string) ([]byte, bool) {
	am, ok := f.accounts[name]
	if !ok {
		return nil, false
	}
	st := f.accountStatus(am)
	var b strings.Builder
	fmt.Fprintf(&b, "account: %s\n", st.Name)
	fmt.Fprintf(&b, "mount_subdir: %s\n", name)
	fmt.Fprintf(&b, "state: %s\n", st.State)
	fmt.Fprintf(&b, "read_only: %t\n", st.ReadOnly)
	if st.RootPath != "" {
		fmt.Fprintf(&b, "root_path: %s\n", st.RootPath)
	}
	if st.ConfigPath != "" {
		fmt.Fprintf(&b, "config_path: %s\n", st.ConfigPath)
	}
	if st.CacheDir != "" {
		fmt.Fprintf(&b, "cache_dir: %s\n", st.CacheDir)
	}
	if st.CacheBackend != "" {
		fmt.Fprintf(&b, "metadata_cache_backend: %s\n", st.CacheBackend)
	}
	fmt.Fprintf(&b, "metadata_entries: %d\n", st.MetadataEntries)
	fmt.Fprintf(&b, "disk_cache_bytes: %d\n", st.DiskCacheBytes)
	if !st.LastSync.IsZero() {
		fmt.Fprintf(&b, "last_sync: %s\n", st.LastSync.UTC().Format(time.RFC3339))
	}
	if st.LastError != "" {
		fmt.Fprintf(&b, "last_error: %s\n", st.LastError)
	}
	return []byte(b.String()), true
}
