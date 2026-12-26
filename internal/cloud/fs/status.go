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

// ProfileMount binds one top-level profile directory to its Engine.
type ProfileMount struct {
	Label      string
	Provider   string
	Endpoint   string
	Engine     *Engine
	InitError  string
	ConfigPath string
	CacheDir   string
}

// MultiOptions configures a multi-profile cloud-fuse mount.
type MultiOptions struct {
	Mountpoint      string
	FuseControlPath string
	// CacheDir records the daemon's base cache directory reported in .status/daemon.
	CacheDir    string
	Profiles    []ProfileMount
	Supervised  bool
	HangTimeout time.Duration
	UID         uint32
	GID         uint32
}

func (f *FuseFS) sortedProfileNames() []string {
	names := make([]string, 0, len(f.profiles))
	for name := range f.profiles {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (f *FuseFS) profileStatus(pm *ProfileMount) ProfileStatus {
	if pm.Engine != nil {
		return pm.Engine.StatusSnapshot()
	}
	return ProfileStatus{
		Name:        pm.Label,
		MountSubdir: pm.Label,
		Provider:    pm.Provider,
		Endpoint:    pm.Endpoint,
		State:       "error",
		ConfigPath:  pm.ConfigPath,
		CacheDir:    pm.CacheDir,
		LastError:   pm.InitError,
	}
}

func (f *FuseFS) renderRootReadme() []byte {
	var b strings.Builder
	b.WriteString("# Cloud Object Storage FUSE Mount\n\n")
	b.WriteString("This directory is served by `cloud-fuse` from the `infra-fuse` daemon suite.\n")
	b.WriteString("Each configured object-storage profile (S3, Cloudflare R2, MinIO, or GCS) appears as `<profile>/<bucket>/`.\n\n")
	b.WriteString("## Layout\n\n")
	b.WriteString("- `<profile>/<bucket>/`: objects and prefixes inside that bucket.\n")
	b.WriteString("- `.status/`: read-only live status files for the daemon and every profile.\n")
	b.WriteString("- `README.md`: this overview of the mount point.\n")
	b.WriteString("- `AGENTS.md`: instructions for AI coding assistants accessing this mount.\n\n")
	b.WriteString("## Configured profiles\n\n")
	for _, name := range f.sortedProfileNames() {
		st := f.profileStatus(f.profiles[name])
		fmt.Fprintf(&b, "- `%s/` (provider: `%s`, state: `%s`, read_only: `%t`)\n", name, st.Provider, st.State, st.ReadOnly)
	}
	return []byte(b.String())
}

func (f *FuseFS) renderRootAgents() []byte {
	var b strings.Builder
	b.WriteString("# Agent Guide for Cloud Object Storage FUSE Mount\n\n")
	b.WriteString("This directory is a live FUSE mount backed by S3, R2, and GCS via `cloud-fuse`.\n\n")
	b.WriteString("## Rules\n\n")
	b.WriteString("1. Read `.status/profiles` first to inspect profile health, cache usage, and write-back bytes.\n")
	b.WriteString("2. Never write to `.status/`, `README.md`, `AGENTS.md`, or directly under `<profile>/` (files live under `<profile>/<bucket>/`).\n")
	b.WriteString("3. Large reads stream via HTTP Range requests with read-ahead; writes upload on flush or close (using S3 multipart upload above the configured threshold).\n")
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
	fmt.Fprintf(&b, "profiles: %d\n", len(f.profiles))
	return []byte(b.String())
}

func (f *FuseFS) renderProfilesStatus() []byte {
	var b strings.Builder
	b.WriteString("PROFILE\tPROVIDER\tSTATE\tREAD_ONLY\tCACHE_BACKEND\tCACHE_BYTES\tWRITEBACK_BYTES\tMETADATA_ENTRIES\tLAST_ERROR\n")
	for _, name := range f.sortedProfileNames() {
		st := f.profileStatus(f.profiles[name])
		errStr := "-"
		if st.LastError != "" {
			errStr = strings.ReplaceAll(st.LastError, "\t", " ")
		}
		fmt.Fprintf(&b, "%s\t%s\t%s\t%t\t%s\t%d\t%d\t%d\t%s\n",
			name, st.Provider, st.State, st.ReadOnly, st.CacheBackend, st.DiskCacheBytes, st.WritebackBytes, st.MetadataEntries, errStr)
	}
	return []byte(b.String())
}

func (f *FuseFS) renderProfileDetail(name string) ([]byte, bool) {
	pm, ok := f.profiles[name]
	if !ok {
		return nil, false
	}
	st := f.profileStatus(pm)
	var b strings.Builder
	fmt.Fprintf(&b, "profile: %s\n", st.Name)
	fmt.Fprintf(&b, "mount_subdir: %s\n", name)
	fmt.Fprintf(&b, "provider: %s\n", st.Provider)
	if st.Endpoint != "" {
		fmt.Fprintf(&b, "endpoint: %s\n", st.Endpoint)
	}
	fmt.Fprintf(&b, "state: %s\n", st.State)
	fmt.Fprintf(&b, "read_only: %t\n", st.ReadOnly)
	if len(st.Buckets) > 0 {
		fmt.Fprintf(&b, "buckets: %s\n", strings.Join(st.Buckets, ","))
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
	fmt.Fprintf(&b, "writeback_bytes: %d\n", st.WritebackBytes)
	if !st.LastSync.IsZero() {
		fmt.Fprintf(&b, "last_sync: %s\n", st.LastSync.UTC().Format(time.RFC3339))
	}
	if st.LastError != "" {
		fmt.Fprintf(&b, "last_error: %s\n", st.LastError)
	}
	return []byte(b.String()), true
}
