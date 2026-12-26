// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/filmil/infra-fuse/internal/sftp/client"
	"github.com/filmil/infra-fuse/internal/sftp/config"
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

// HostMount binds one top-level host directory under the mount root to its
// configuration, resilient SFTP client, and TTL metadata cache.
type HostMount struct {
	// Name is the directory name exposed directly under the mount root.
	Name string
	// Config holds resolved connection and mount parameters for this host.
	Config *config.HostConfig
	// Client performs remote SFTP operations for this host.
	Client client.Client
	// InitError records any startup configuration error for this host.
	InitError string

	cache *metaCache
}

// MultiOptions configures a multi-host sftp-fuse mount.
type MultiOptions struct {
	// Mountpoint is the host directory where the filesystem is mounted.
	Mountpoint string
	// FuseControlPath is the kernel fusectl control directory path for this
	// mount (such as "/sys/fs/fuse/connections/42"), or empty when unavailable.
	FuseControlPath string
	// CacheDir records the daemon's base cache directory reported in .status/daemon
	// ("none" when the daemon uses an in-memory cache only).
	CacheDir string
	// Hosts lists all remote SSH hosts exposed as top-level directories under Mountpoint.
	Hosts []HostMount
	// Supervised reports whether the serving process runs under pkg/supervise.
	Supervised bool
	// HangTimeout records the configured supervisor hang timeout, if any.
	HangTimeout time.Duration
	// UID and GID own synthetic root entries (defaults to current process UID/GID).
	UID uint32
	GID uint32
}

func (f *FuseFS) sortedHostNames() []string {
	names := make([]string, 0, len(f.hosts))
	for name := range f.hosts {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (f *FuseFS) hostStatus(hm *HostMount) (client.HostStatus, int) {
	cacheEntries := 0
	if hm.cache != nil {
		cacheEntries = hm.cache.len()
	}
	if hm.Client != nil {
		st := hm.Client.Status()
		if st.Name == "" {
			st.Name = hm.Name
		}
		return st, cacheEntries
	}
	addr := ""
	remotePath := ""
	readOnly := false
	if hm.Config != nil {
		addr = hm.Config.Address()
		remotePath = hm.Config.RemotePath
		readOnly = hm.Config.ReadOnly
	}
	return client.HostStatus{
		Name:       hm.Name,
		Address:    addr,
		RemotePath: remotePath,
		State:      "error",
		ReadOnly:   readOnly,
		LastError:  hm.InitError,
	}, cacheEntries
}

func (f *FuseFS) renderRootReadme() []byte {
	var b strings.Builder
	b.WriteString("# SFTP Fleet FUSE Mount\n\n")
	b.WriteString("This directory is served by `sftp-fuse` from the `infra-fuse` daemon suite.\n")
	b.WriteString("Each configured SSH host appears as a subdirectory under this mount point.\n\n")
	b.WriteString("## Layout\n\n")
	b.WriteString("- `<host>/`: remote filesystem for that SSH host (rooted at its configured `remote_path`).\n")
	b.WriteString("- `.status/`: read-only live status files for the daemon and every mounted host.\n")
	b.WriteString("- `README.md`: this overview of the mount point.\n")
	b.WriteString("- `AGENTS.md`: instructions for AI coding assistants accessing this mount.\n\n")

	b.WriteString("## Configured hosts\n\n")
	names := f.sortedHostNames()
	if len(names) == 0 {
		b.WriteString("No hosts are currently configured.\n")
	} else {
		for _, name := range names {
			st, _ := f.hostStatus(f.hosts[name])
			fmt.Fprintf(&b, "- `%s/` (%s, state: %s, remote_path: `%s`)\n",
				name, st.Address, st.State, st.RemotePath)
		}
	}
	b.WriteString("\n## Status files\n\n")
	b.WriteString("- `.status/daemon`: daemon version, PID, mountpoint, fuse control path, supervision mode, and uptime.\n")
	b.WriteString("- `.status/hosts`: tab-separated summary of all configured hosts.\n")
	b.WriteString("- `.status/<host>`: detailed connection, latency, reconnect count, cache, and error status for one host.\n")
	return []byte(b.String())
}

func (f *FuseFS) renderRootAgents() []byte {
	var b strings.Builder
	b.WriteString("# Agent Guide for SFTP Fleet Mount\n\n")
	b.WriteString("This mount point is served by `sftp-fuse` (`infra-fuse`).\n")
	b.WriteString("Each top-level directory other than `.status` is a separate remote SSH host.\n\n")
	b.WriteString("## Rules for agents\n\n")
	b.WriteString("1. Read `.status/hosts` first to see which hosts are mounted, connected, or read-only.\n")
	b.WriteString("2. Never attempt to write to `.status/`, `README.md`, or `AGENTS.md` (they are synthetic read-only files).\n")
	b.WriteString("3. Treat each `<host>/` directory as a live remote machine over SSH; avoid unbounded recursive scans across large remote trees.\n")
	b.WriteString("4. If a host drops temporarily due to Wi-Fi or VPN changes, `sftp-fuse` reconnects automatically without breaking the mountpoint.\n")
	b.WriteString("5. Check `.status/<host>` to inspect `state`, `last_latency`, `reconnect_count`, and `last_error`.\n\n")
	b.WriteString("## Available hosts\n\n")
	for _, name := range f.sortedHostNames() {
		st, _ := f.hostStatus(f.hosts[name])
		fmt.Fprintf(&b, "- `%s/` (`%s`, state=%s, read_only=%t)\n", name, st.Address, st.State, st.ReadOnly)
	}
	return []byte(b.String())
}

func (f *FuseFS) renderDaemonStatus() []byte {
	var b strings.Builder
	mode := "direct"
	if f.supervised {
		mode = "supervised"
	}
	uptime := time.Since(f.startedAt).Truncate(time.Second)
	fmt.Fprintf(&b, "daemon=%s\n", DaemonName)
	fmt.Fprintf(&b, "version=%s\n", strings.TrimSpace(strings.ReplaceAll(version.String(DaemonName), "\n", "; ")))
	fmt.Fprintf(&b, "pid=%d\n", os.Getpid())
	fmt.Fprintf(&b, "mode=%s\n", mode)
	fmt.Fprintf(&b, "mountpoint=%s\n", f.mountpoint)
	fmt.Fprintf(&b, "fuse_control_path=%s\n", f.fuseControlPath)
	cacheDir := f.cacheDir
	if cacheDir == "" {
		cacheDir = "none"
	}
	fmt.Fprintf(&b, "cache_dir=%s\n", cacheDir)
	fmt.Fprintf(&b, "started_at=%s\n", f.startedAt.UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "uptime=%s\n", uptime)
	fmt.Fprintf(&b, "hang_timeout=%s\n", f.hangTimeout)
	fmt.Fprintf(&b, "hosts_count=%d\n", len(f.hosts))
	return []byte(b.String())
}

func (f *FuseFS) renderHostsStatus() []byte {
	var b strings.Builder
	b.WriteString("host\taddress\tstate\tread_only\tlatency_ms\treconnects\tcache_entries\tlast_error\n")
	for _, name := range f.sortedHostNames() {
		st, cacheEntries := f.hostStatus(f.hosts[name])
		fmt.Fprintf(&b, "%s\t%s\t%s\t%t\t%d\t%d\t%d\t%s\n",
			st.Name, st.Address, st.State, st.ReadOnly,
			st.LastLatency.Milliseconds(), st.ReconnectCount, cacheEntries, st.LastError)
	}
	return []byte(b.String())
}

func (f *FuseFS) renderSingleHostStatus(name string) ([]byte, bool) {
	hm, ok := f.hosts[name]
	if !ok {
		return nil, false
	}
	st, cacheEntries := f.hostStatus(hm)
	connSince := "never"
	if !st.ConnectedSince.IsZero() {
		connSince = st.ConnectedSince.UTC().Format(time.RFC3339)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "host=%s\n", st.Name)
	fmt.Fprintf(&b, "address=%s\n", st.Address)
	fmt.Fprintf(&b, "remote_path=%s\n", st.RemotePath)
	fmt.Fprintf(&b, "state=%s\n", st.State)
	fmt.Fprintf(&b, "read_only=%t\n", st.ReadOnly)
	fmt.Fprintf(&b, "connected_since=%s\n", connSince)
	fmt.Fprintf(&b, "last_latency=%s\n", st.LastLatency.Round(time.Microsecond))
	fmt.Fprintf(&b, "reconnect_count=%d\n", st.ReconnectCount)
	fmt.Fprintf(&b, "keepalive_failures=%d\n", st.KeepaliveFailures)
	fmt.Fprintf(&b, "cache_entries=%d\n", cacheEntries)
	fmt.Fprintf(&b, "last_error=%s\n", st.LastError)
	return []byte(b.String()), true
}

func (f *FuseFS) syntheticFileContent(mountPath string) ([]byte, bool) {
	switch mountPath {
	case RootReadmePath:
		return f.renderRootReadme(), true
	case RootAgentsPath:
		return f.renderRootAgents(), true
	case StatusDirPath + "/daemon":
		return f.renderDaemonStatus(), true
	case StatusDirPath + "/hosts":
		return f.renderHostsStatus(), true
	}
	if strings.HasPrefix(mountPath, StatusDirPath+"/") {
		name := strings.TrimPrefix(mountPath, StatusDirPath+"/")
		if !strings.Contains(name, "/") {
			return f.renderSingleHostStatus(name)
		}
	}
	return nil, false
}
