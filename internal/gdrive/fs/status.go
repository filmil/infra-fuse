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

// AccountMount binds one account directory name (such as an email address) at
// the mount root to its Engine or startup error.
type AccountMount struct {
	// Label is the directory name exposed directly under the mount root.
	Label string
	// Engine serves Google Drive files for this account. May be nil if startup failed.
	Engine *Engine
	// InitError records a startup or authorization failure for this account.
	InitError string
	// ConfigPath records the resolved configuration file path for this account.
	ConfigPath string
	// CacheDir records the resolved cache directory for this account.
	CacheDir string
}

// MultiOptions configures a multi-account FuseFS mount.
type MultiOptions struct {
	// Mountpoint is the host directory where the filesystem is mounted.
	Mountpoint string
	// FuseControlPath is the kernel fusectl control directory path for this
	// mount (such as "/sys/fs/fuse/connections/42"), or empty when unavailable.
	FuseControlPath string
	// CacheDir records the daemon's base cache directory reported in .status/daemon.
	CacheDir string
	// Accounts lists all accounts exposed as top-level directories under Mountpoint.
	Accounts []AccountMount
	// Supervised reports whether the serving process runs under pkg/supervise.
	Supervised bool
	// HangTimeout records the configured supervisor hang timeout, if any.
	HangTimeout time.Duration
	// UID and GID own the synthetic root entries (defaults to current process UID/GID).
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

func (f *FuseFS) accountStatus(acc *AccountMount) AccountStatus {
	if acc.Engine != nil {
		st := acc.Engine.StatusSnapshot()
		if st.Label == "" {
			st.Label = acc.Label
		}
		if st.ConfigPath == "" {
			st.ConfigPath = acc.ConfigPath
		}
		if st.CacheDir == "" {
			st.CacheDir = acc.CacheDir
		}
		return st
	}
	return AccountStatus{
		Label:      acc.Label,
		State:      "error",
		ConfigPath: acc.ConfigPath,
		CacheDir:   acc.CacheDir,
		LastError:  acc.InitError,
	}
}

func (f *FuseFS) renderRootReadme() []byte {
	var b strings.Builder
	b.WriteString("# Google Drive FUSE Mount\n\n")
	b.WriteString("This directory is served by `gdrive-fuse` from the `infra-fuse` daemon suite.\n")
	b.WriteString("Each Google Drive account appears as a subdirectory named after its label or email address.\n\n")
	b.WriteString("## Layout\n\n")
	b.WriteString("- `<account>/`: files and folders for that Google Drive account.\n")
	b.WriteString("- `<account>/.Trash/`: trashed items for that account (unless `disable_trash = true`).\n")
	b.WriteString("- `<account>/.shared/`: items shared with that account.\n")
	b.WriteString("- `<account>/lost+found/`: orphaned items (when `lost_and_found = true`).\n")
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
			fmt.Fprintf(&b, "- `%s/` (state: `%s`, read_only: `%t`)\n", name, st.State, st.ReadOnly)
		}
	}

	b.WriteString("\n## Status inspection\n\n")
	b.WriteString("Read `.status/daemon`, `.status/accounts`, or `.status/<account>` to inspect cache usage, sync timestamps, upload queues, and errors.\n")
	b.WriteString("Status files are generated from memory and do not trigger network requests.\n")
	return []byte(b.String())
}

func (f *FuseFS) renderRootAgents() []byte {
	var b strings.Builder
	b.WriteString("# Instructions for AI Agents\n\n")
	b.WriteString("This directory is a live FUSE mount backed by Google Drive via `gdrive-fuse`.\n")
	b.WriteString("Read `.status/accounts` first to verify which accounts are mounted and healthy.\n\n")

	b.WriteString("## Directory layout\n\n")
	b.WriteString("- Top-level account directories hold each account's Google Drive tree.\n")
	names := f.sortedAccountNames()
	for _, name := range names {
		fmt.Fprintf(&b, "  - `%s/`\n", name)
	}
	b.WriteString("- `.status/daemon` reports daemon PID, version, uptime, and supervision mode.\n")
	b.WriteString("- `.status/accounts` summarizes health, quota, and cache metrics for every account.\n")
	b.WriteString("- `.status/<account>` reports detailed metrics and any last error for one account.\n")
	b.WriteString("- Root entries (`README.md`, `AGENTS.md`, `.status/`) are read-only and cannot be modified.\n\n")

	b.WriteString("## Working efficiently on this mount\n\n")
	b.WriteString("- Target a specific account subdirectory instead of scanning the mount root.\n")
	b.WriteString("- Avoid unbounded recursive crawls such as `find .` or `grep -r` over an entire account root.\n")
	b.WriteString("  Uncached folders require remote Google Drive API calls.\n")
	b.WriteString("- Repeated reads and directory listings are served from the local metadata and disk cache.\n")
	b.WriteString("- File writes are uploaded to Google Drive on `flush` and `close` (or asynchronously when `async_upload_queue = true`).\n")
	b.WriteString("- Cross-account renames are not supported and return `EXDEV`; copy then delete instead.\n")
	b.WriteString("- Deleting a file moves it to `<account>/.Trash` unless the daemon was started with `-skiptrash`.\n")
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
	fmt.Fprintf(&b, "accounts_count=%d\n", len(f.accounts))
	return []byte(b.String())
}

func (f *FuseFS) renderAccountsStatus() []byte {
	var b strings.Builder
	b.WriteString("account\tstate\tread_only\tcached_resources\tcache_bytes\tupload_queue\tlast_sync\tlast_error\n")
	for _, name := range f.sortedAccountNames() {
		st := f.accountStatus(f.accounts[name])
		lastSync := "never"
		if !st.LastSync.IsZero() {
			lastSync = st.LastSync.Format(time.RFC3339)
		}
		fmt.Fprintf(&b, "%s\t%s\t%t\t%d\t%d\t%d\t%s\t%s\n",
			st.Label, st.State, st.ReadOnly, st.CachedResources,
			st.CacheSizeBytes, st.UploadQueueLength, lastSync, st.LastError)
	}
	return []byte(b.String())
}

func (f *FuseFS) renderSingleAccountStatus(name string) ([]byte, bool) {
	acc, ok := f.accounts[name]
	if !ok {
		return nil, false
	}
	st := f.accountStatus(acc)
	lastSync := "never"
	if !st.LastSync.IsZero() {
		lastSync = st.LastSync.Format(time.RFC3339)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "account=%s\n", st.Label)
	fmt.Fprintf(&b, "display_name=%s\n", st.DisplayName)
	fmt.Fprintf(&b, "state=%s\n", st.State)
	fmt.Fprintf(&b, "read_only=%t\n", st.ReadOnly)
	fmt.Fprintf(&b, "config_path=%s\n", st.ConfigPath)
	fmt.Fprintf(&b, "cache_dir=%s\n", st.CacheDir)
	fmt.Fprintf(&b, "cache_backend=%s\n", st.CacheBackend)
	fmt.Fprintf(&b, "cached_resources=%d\n", st.CachedResources)
	fmt.Fprintf(&b, "cache_size_bytes=%d\n", st.CacheSizeBytes)
	fmt.Fprintf(&b, "max_cache_size_bytes=%d\n", st.MaxCacheSizeBytes)
	fmt.Fprintf(&b, "upload_queue_length=%d\n", st.UploadQueueLength)
	fmt.Fprintf(&b, "quota_used_bytes=%d\n", st.QuotaUsedBytes)
	fmt.Fprintf(&b, "quota_limit_bytes=%d\n", st.QuotaLimitBytes)
	fmt.Fprintf(&b, "last_sync=%s\n", lastSync)
	fmt.Fprintf(&b, "last_error=%s\n", st.LastError)
	return []byte(b.String()), true
}

// syntheticFileContent returns dynamically generated content for root README.md,
// root AGENTS.md, and files inside /.status/.
func (f *FuseFS) syntheticFileContent(mountPath string) ([]byte, bool) {
	switch mountPath {
	case RootReadmePath:
		return f.renderRootReadme(), true
	case RootAgentsPath:
		return f.renderRootAgents(), true
	case StatusDirPath + "/daemon":
		return f.renderDaemonStatus(), true
	case StatusDirPath + "/accounts":
		return f.renderAccountsStatus(), true
	}
	if strings.HasPrefix(mountPath, StatusDirPath+"/") {
		name := strings.TrimPrefix(mountPath, StatusDirPath+"/")
		if !strings.Contains(name, "/") {
			return f.renderSingleAccountStatus(name)
		}
	}
	return nil, false
}
