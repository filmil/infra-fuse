// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/filmil/infra-fuse/pkg/version"
	"github.com/filmil/infra-fuse/third_party/fuse"
	fusefs "github.com/filmil/infra-fuse/third_party/fuse/fs"
)

const (
	// DaemonName is the canonical name of the backup repository FUSE binary.
	DaemonName = "backup-fuse"

	statusDirName = ".status"
	readmeName    = "README.md"
	agentsName    = "AGENTS.md"
)

// RepoMount associates a mounted repository subdirectory with its Engine or
// initialization error.
type RepoMount struct {
	Label        string
	Format       string
	Repository   string
	ConfigPath   string
	CacheDir     string
	ExposeLatest bool
	Engine       *Engine
	InitError    string
}

// MultiOptions configures the root FUSE filesystem for backup-fuse.
type MultiOptions struct {
	Mountpoint      string
	FuseControlPath string
	// CacheDir records the daemon's base cache directory reported in .status/daemon.
	CacheDir    string
	Repos       []RepoMount
	Supervised  bool
	HangTimeout time.Duration
}

func (f *FuseFS) renderDaemonStatus() []byte {
	mode := "standalone"
	if f.opts.Supervised {
		mode = "supervised"
	}
	ready := 0
	for _, r := range f.repos {
		if r.Engine != nil && r.InitError == "" {
			ready++
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "daemon: %s\n", DaemonName)
	fmt.Fprintf(&b, "version: %s\n", version.Release)
	fmt.Fprintf(&b, "git_sha: %s\n", version.GitSHA)
	fmt.Fprintf(&b, "pid: %d\n", os.Getpid())
	fmt.Fprintf(&b, "uptime: %s\n", time.Since(f.startTime).Truncate(time.Second))
	fmt.Fprintf(&b, "mode: %s\n", mode)
	fmt.Fprintf(&b, "read_only: true\n")
	fmt.Fprintf(&b, "mountpoint: %s\n", f.opts.Mountpoint)
	if f.opts.FuseControlPath != "" {
		fmt.Fprintf(&b, "fuse_control_path: %s\n", f.opts.FuseControlPath)
	}
	cacheDir := f.opts.CacheDir
	if cacheDir == "" {
		cacheDir = "none"
	}
	fmt.Fprintf(&b, "cache_dir: %s\n", cacheDir)
	fmt.Fprintf(&b, "repos_total: %d\n", len(f.repos))
	fmt.Fprintf(&b, "repos_ready: %d\n", ready)
	fmt.Fprintf(&b, "hang_timeout: %s\n", f.opts.HangTimeout)
	return []byte(b.String())
}

func (f *FuseFS) renderReposSummary() []byte {
	var b strings.Builder
	b.WriteString("repo\tformat\tstate\tsnapshots\tlatest_snapshot\tlast_snapshot_time\tbackup_age\tlast_check\tcache_bytes\tlast_error\n")
	for _, r := range f.repos {
		if r.Engine == nil {
			fmt.Fprintf(&b, "%s\t%s\terror\t0\t-\t-\t-\tnever\t0\t%s\n",
				r.Label, r.Format, singleLine(r.InitError))
			continue
		}
		st := r.Engine.StatusSnapshot()
		latestID := "-"
		lastTime := "-"
		age := "-"
		if st.HasSnapshot {
			latestID = st.LatestSnapshot
			if !st.LastSnapshotTime.IsZero() {
				lastTime = st.LastSnapshotTime.UTC().Format(time.RFC3339)
				age = formatDurationShort(st.BackupAge)
			}
		}
		checkState := "never"
		if st.HasCheck {
			if st.LastCheckOK {
				checkState = "ok"
			} else {
				checkState = "failed"
			}
		}
		errStr := st.LastError
		if errStr == "" {
			errStr = "-"
		}
		fmt.Fprintf(&b, "%s\t%s\t%s\t%d\t%s\t%s\t%s\t%s\t%d\t%s\n",
			r.Label, st.Format, st.State, st.SnapshotCount, latestID, lastTime, age, checkState, st.DiskCacheBytes, singleLine(errStr))
	}
	return []byte(b.String())
}

func (f *FuseFS) renderRepoStatus(r RepoMount) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "repo: %s\n", r.Label)
	fmt.Fprintf(&b, "format: %s\n", r.Format)
	fmt.Fprintf(&b, "repository: %s\n", r.Repository)
	fmt.Fprintf(&b, "config_path: %s\n", r.ConfigPath)
	fmt.Fprintf(&b, "cache_dir: %s\n", r.CacheDir)
	fmt.Fprintf(&b, "expose_latest: %v\n", r.ExposeLatest)
	if r.Engine == nil {
		fmt.Fprintf(&b, "state: error\n")
		fmt.Fprintf(&b, "snapshot_count: 0\n")
		fmt.Fprintf(&b, "last_check_status: never\n")
		fmt.Fprintf(&b, "disk_cache_bytes: 0\n")
		fmt.Fprintf(&b, "last_error: %s\n", singleLine(r.InitError))
		return []byte(b.String())
	}
	st := r.Engine.StatusSnapshot()
	fmt.Fprintf(&b, "state: %s\n", st.State)
	fmt.Fprintf(&b, "snapshot_count: %d\n", st.SnapshotCount)
	if st.HasSnapshot {
		fmt.Fprintf(&b, "latest_snapshot: %s\n", st.LatestSnapshot)
		if !st.LastSnapshotTime.IsZero() {
			fmt.Fprintf(&b, "last_snapshot_time: %s\n", st.LastSnapshotTime.UTC().Format(time.RFC3339))
			fmt.Fprintf(&b, "backup_age: %s\n", formatDurationShort(st.BackupAge))
			fmt.Fprintf(&b, "backup_age_seconds: %d\n", int64(st.BackupAge.Seconds()))
		}
	} else {
		fmt.Fprintf(&b, "latest_snapshot: none\n")
		fmt.Fprintf(&b, "last_snapshot_time: none\n")
		fmt.Fprintf(&b, "backup_age: unknown\n")
		fmt.Fprintf(&b, "backup_age_seconds: -1\n")
	}
	if st.HasCheck {
		if st.LastCheckOK {
			fmt.Fprintf(&b, "last_check_status: ok\n")
		} else {
			fmt.Fprintf(&b, "last_check_status: failed\n")
		}
		fmt.Fprintf(&b, "last_check_time: %s\n", st.LastCheckTime.UTC().Format(time.RFC3339))
		fmt.Fprintf(&b, "last_check_detail: %s\n", st.LastCheckDetail)
	} else {
		fmt.Fprintf(&b, "last_check_status: never\n")
	}
	fmt.Fprintf(&b, "disk_cache_bytes: %d\n", st.DiskCacheBytes)
	fmt.Fprintf(&b, "last_error: %s\n", singleLine(st.LastError))
	return []byte(b.String())
}

func (f *FuseFS) renderReadme() []byte {
	var b strings.Builder
	b.WriteString("# backup-fuse mount point\n\n")
	b.WriteString("This directory is a read-only FUSE mount managed by `backup-fuse`.\n")
	b.WriteString("It exposes snapshots from configured restic and borg backup repositories.\n\n")
	b.WriteString("## Layout\n\n")
	b.WriteString("- `<repo>/snapshots/<snapshot>/`: read-only tree for each snapshot or archive.\n")
	b.WriteString("- `<repo>/latest`: symlink pointing to `snapshots/<newest>` when enabled.\n")
	b.WriteString("- `.status/daemon`: daemon version, PID, uptime, mode, and `fuse_control_path`.\n")
	b.WriteString("- `.status/repos`: tab-separated summary of backup age, snapshot counts, and check status.\n")
	b.WriteString("- `.status/<repo>`: detailed metrics and last integrity check result for one repository.\n\n")
	b.WriteString("## Configured repositories\n\n")
	for _, r := range f.repos {
		fmt.Fprintf(&b, "- `%s` (%s)\n", r.Label, r.Format)
	}
	return []byte(b.String())
}

func (f *FuseFS) renderAgents() []byte {
	var b strings.Builder
	b.WriteString("# Agent instructions for backup-fuse\n\n")
	b.WriteString("1. This mount is strictly read-only; all write operations return `EROFS`.\n")
	b.WriteString("2. Read `.status/repos` or `.status/<repo>` first to check backup freshness and integrity without triggering repository scans.\n")
	b.WriteString("3. Browse `<repo>/latest/` for the newest snapshot or `<repo>/snapshots/<id>/` for historical restores.\n")
	b.WriteString("4. Avoid recursive scans across every historical snapshot at once because each snapshot lists its full file tree.\n")
	b.WriteString("5. Decrypted files are cached locally with bounded LRU eviction.\n")
	return []byte(b.String())
}

// --- Synthetic FUSE nodes ---

type statusRootDir struct {
	fs *FuseFS
}

func (d *statusRootDir) Attr(ctx context.Context, a *fuse.Attr) error {
	a.Inode = stableInode("status", "dir", "", statusDirName)
	a.Mode = os.ModeDir | 0o555
	a.Uid = uint32(os.Getuid())
	a.Gid = uint32(os.Getgid())
	a.Mtime = d.fs.startTime
	a.Ctime = d.fs.startTime
	a.Valid = time.Second
	return nil
}

func (d *statusRootDir) ReadDirAll(ctx context.Context) ([]fuse.Dirent, error) {
	entries := []fuse.Dirent{
		{Inode: stableInode("status", "file", "", "daemon"), Name: "daemon", Type: fuse.DT_File},
		{Inode: stableInode("status", "file", "", "repos"), Name: "repos", Type: fuse.DT_File},
	}
	names := make([]string, 0, len(d.fs.repos))
	for _, r := range d.fs.repos {
		names = append(names, r.Label)
	}
	sort.Strings(names)
	for _, name := range names {
		entries = append(entries, fuse.Dirent{
			Inode: stableInode("status", "repo", "", name),
			Name:  name,
			Type:  fuse.DT_File,
		})
	}
	return entries, nil
}

func (d *statusRootDir) Lookup(ctx context.Context, name string) (fusefs.Node, error) {
	switch name {
	case "daemon":
		return &syntheticFileNode{
			path:   "/.status/daemon",
			inode:  stableInode("status", "file", "", "daemon"),
			render: d.fs.renderDaemonStatus,
		}, nil
	case "repos":
		return &syntheticFileNode{
			path:   "/.status/repos",
			inode:  stableInode("status", "file", "", "repos"),
			render: d.fs.renderReposSummary,
		}, nil
	}
	if r, ok := d.fs.repoByLabel[name]; ok {
		rm := r
		return &syntheticFileNode{
			path:  "/.status/" + rm.Label,
			inode: stableInode("status", "repo", "", rm.Label),
			render: func() []byte {
				return d.fs.renderRepoStatus(rm)
			},
		}, nil
	}
	return nil, syscall.ENOENT
}

type syntheticFileNode struct {
	path   string
	inode  uint64
	render func() []byte
}

func (n *syntheticFileNode) Attr(ctx context.Context, a *fuse.Attr) error {
	data := n.render()
	a.Inode = n.inode
	a.Mode = 0o444
	a.Size = uint64(len(data))
	a.Uid = uint32(os.Getuid())
	a.Gid = uint32(os.Getgid())
	a.Mtime = time.Now().UTC()
	a.Valid = time.Second
	return nil
}

func (n *syntheticFileNode) Open(ctx context.Context, req *fuse.OpenRequest, resp *fuse.OpenResponse) (fusefs.Handle, error) {
	if !req.Flags.IsReadOnly() {
		return nil, syscall.EROFS
	}
	resp.Flags |= fuse.OpenDirectIO
	return &syntheticFileHandle{node: n, path: n.path, data: n.render()}, nil
}

func (n *syntheticFileNode) ReadAll(ctx context.Context) ([]byte, error) {
	return n.render(), nil
}

type syntheticFileHandle struct {
	node *syntheticFileNode
	path string
	data []byte
}

func (h *syntheticFileHandle) Read(ctx context.Context, req *fuse.ReadRequest, resp *fuse.ReadResponse) error {
	if req.Offset < 0 || req.Offset >= int64(len(h.data)) {
		return nil
	}
	end := req.Offset + int64(req.Size)
	if end > int64(len(h.data)) {
		end = int64(len(h.data))
	}
	resp.Data = h.data[req.Offset:end]
	return nil
}
