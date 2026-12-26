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

// EndpointMount binds one mount root subdirectory to its WebDAV Engine.
type EndpointMount struct {
	Label      string
	URL        string
	Engine     *Engine
	InitError  string
	ConfigPath string
	CacheDir   string
}

// MultiOptions configures a multi-endpoint webdav-fuse mount.
type MultiOptions struct {
	Mountpoint      string
	FuseControlPath string
	// CacheDir records the daemon's base cache directory reported in .status/daemon.
	CacheDir    string
	Mounts      []EndpointMount
	Supervised  bool
	HangTimeout time.Duration
	UID         uint32
	GID         uint32
}

func (f *FuseFS) sortedMountNames() []string {
	names := make([]string, 0, len(f.mounts))
	for name := range f.mounts {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (f *FuseFS) mountStatus(em *EndpointMount) MountStatus {
	if em.Engine != nil {
		return em.Engine.StatusSnapshot()
	}
	return MountStatus{
		Name:        em.Label,
		MountSubdir: em.Label,
		URL:         em.URL,
		State:       "error",
		ConfigPath:  em.ConfigPath,
		CacheDir:    em.CacheDir,
		LastError:   em.InitError,
	}
}

func (f *FuseFS) renderRootReadme() []byte {
	var b strings.Builder
	b.WriteString("# WebDAV FUSE Mount\n\n")
	b.WriteString("This directory is served by `webdav-fuse` from the `infra-fuse` daemon suite.\n")
	b.WriteString("Each configured WebDAV endpoint appears as a subdirectory under this mount point.\n\n")
	b.WriteString("## Layout\n\n")
	b.WriteString("- `<mount>/`: remote WebDAV files and folders for that endpoint.\n")
	b.WriteString("- `.status/`: read-only live status files for the daemon and every configured endpoint.\n")
	b.WriteString("- `README.md`: this overview of the mount point.\n")
	b.WriteString("- `AGENTS.md`: instructions for AI coding assistants accessing this mount.\n\n")
	b.WriteString("## Mounted endpoints\n\n")
	for _, name := range f.sortedMountNames() {
		st := f.mountStatus(f.mounts[name])
		fmt.Fprintf(&b, "- `%s/` (url: `%s`, state: `%s`, read_only: `%t`)\n", name, st.URL, st.State, st.ReadOnly)
	}
	return []byte(b.String())
}

func (f *FuseFS) renderRootAgents() []byte {
	var b strings.Builder
	b.WriteString("# Agent Guide for WebDAV FUSE Mount\n\n")
	b.WriteString("This directory is a live FUSE mount backed by WebDAV endpoints via `webdav-fuse`.\n\n")
	b.WriteString("## Rules\n\n")
	b.WriteString("1. Check `.status/mounts` first to inspect endpoint health and cache state.\n")
	b.WriteString("2. Never write to `.status/`, `README.md`, or `AGENTS.md`; they are read-only synthetic files.\n")
	b.WriteString("3. Writes under `<mount>/` buffer locally and upload via HTTP PUT on flush or close.\n\n")
	b.WriteString("## Endpoints\n\n")
	for _, name := range f.sortedMountNames() {
		st := f.mountStatus(f.mounts[name])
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
	fmt.Fprintf(&b, "mounts: %d\n", len(f.mounts))
	return []byte(b.String())
}

func (f *FuseFS) renderMountsStatus() []byte {
	var b strings.Builder
	b.WriteString("MOUNT\tSTATE\tREAD_ONLY\tCACHE_BACKEND\tCACHE_BYTES\tMETADATA_ENTRIES\tURL\tLAST_ERROR\n")
	for _, name := range f.sortedMountNames() {
		st := f.mountStatus(f.mounts[name])
		errStr := "-"
		if st.LastError != "" {
			errStr = strings.ReplaceAll(st.LastError, "\t", " ")
		}
		fmt.Fprintf(&b, "%s\t%s\t%t\t%s\t%d\t%d\t%s\t%s\n",
			name, st.State, st.ReadOnly, st.CacheBackend, st.DiskCacheBytes, st.MetadataEntries, st.URL, errStr)
	}
	return []byte(b.String())
}

func (f *FuseFS) renderMountDetail(name string) ([]byte, bool) {
	em, ok := f.mounts[name]
	if !ok {
		return nil, false
	}
	st := f.mountStatus(em)
	var b strings.Builder
	fmt.Fprintf(&b, "mount: %s\n", st.Name)
	fmt.Fprintf(&b, "mount_subdir: %s\n", name)
	fmt.Fprintf(&b, "url: %s\n", st.URL)
	fmt.Fprintf(&b, "state: %s\n", st.State)
	fmt.Fprintf(&b, "read_only: %t\n", st.ReadOnly)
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
