// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"context"
	"io"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/filmil/infra-fuse/internal/backup/config"
	"github.com/filmil/infra-fuse/internal/backup/repo"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

type fakeBackend struct {
	mu        sync.Mutex
	snapshots []repo.Snapshot
	trees     map[string][]repo.Node
	files     map[string]map[string]string
	checkRes  repo.CheckResult
	checkErr  error
	readCalls int
}

func newFakeBackend() *fakeBackend {
	t1 := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC)
	return &fakeBackend{
		snapshots: []repo.Snapshot{
			{ID: "snap-old", ShortID: "snap-old", Time: t1, Hostname: "box"},
			{ID: "snap-new", ShortID: "snap-new", Time: t2, Hostname: "box"},
		},
		trees: map[string][]repo.Node{
			"snap-old": {
				{Path: "/etc/hosts", Name: "hosts", Type: "file", Size: 11, Mode: 0o644, ModTime: t1},
			},
			"snap-new": {
				{Path: "/etc/hosts", Name: "hosts", Type: "file", Size: 15, Mode: 0o644, ModTime: t2},
				{Path: "/etc/current", Name: "current", Type: "symlink", LinkTarget: "hosts", Mode: 0o777, ModTime: t2},
			},
		},
		files: map[string]map[string]string{
			"snap-old": {"/etc/hosts": "127.0.0.1 a"},
			"snap-new": {"/etc/hosts": "127.0.0.1 new!\n"},
		},
		checkRes: repo.CheckResult{
			OK:        true,
			CheckedAt: t2.Add(5 * time.Minute),
			Summary:   "no errors found",
		},
	}
}

func (b *fakeBackend) ListSnapshots(ctx context.Context) ([]repo.Snapshot, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]repo.Snapshot(nil), b.snapshots...), nil
}

func (b *fakeBackend) ListTree(ctx context.Context, snapshotID string) ([]repo.Node, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	nodes, ok := b.trees[snapshotID]
	if !ok {
		return nil, repo.ErrNotFound
	}
	return append([]repo.Node(nil), nodes...), nil
}

func (b *fakeBackend) ReadFile(ctx context.Context, snapshotID, filePath string, dst io.Writer) (int64, error) {
	b.mu.Lock()
	b.readCalls++
	content, ok := b.files[snapshotID][filePath]
	b.mu.Unlock()
	if !ok {
		return 0, repo.ErrNotFound
	}
	n, err := io.WriteString(dst, content)
	return int64(n), err
}

func (b *fakeBackend) Check(ctx context.Context) (repo.CheckResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.checkRes, b.checkErr
}

func TestMountLayoutLatestCacheStatusAndEROFS(t *testing.T) {
	ctx := context.Background()
	fake := newFakeBackend()
	cacheDir := t.TempDir()
	diskCache, err := repo.NewDiskLRUCache(cacheDir, 1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	fixedNow := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	rcfg := &config.RepoConfig{
		Name:               "laptop",
		Format:             config.FormatRestic,
		Repository:         "/srv/restic/laptop",
		RefreshIntervalSec: 300,
		CacheDir:           cacheDir,
	}
	eng := NewEngine(EngineOptions{
		Config:  rcfg,
		Backend: fake,
		Cache:   diskCache,
		Now:     func() time.Time { return fixedNow },
	})
	defer eng.Shutdown()

	if _, err := eng.RunCheck(ctx); err != nil {
		t.Fatalf("RunCheck: %v", err)
	}

	ffs := NewMultiFuseFS(MultiOptions{
		Mountpoint:      "/tmp/backups",
		FuseControlPath: "/sys/fs/fuse/connections/77",
		CacheDir:        "/var/cache/infra-fuse/backup",
		Repos: []RepoMount{
			{
				Label:        "laptop",
				Format:       config.FormatRestic,
				Repository:   "/srv/restic/laptop",
				CacheDir:     cacheDir,
				ExposeLatest: true,
				Engine:       eng,
			},
		},
		Supervised:  true,
		HangTimeout: time.Minute,
	})

	rootNode, err := ffs.Root()
	if err != nil {
		t.Fatal(err)
	}
	root := rootNode.(*multiRootDir)

	// Root mutations return EROFS.
	if _, err := root.Mkdir(ctx, &fuse.MkdirRequest{Name: "x"}); err != syscall.EROFS {
		t.Fatalf("root Mkdir err = %v, want EROFS", err)
	}

	// Browse /laptop/latest -> snapshots/snap-new.
	repoNode, err := root.Lookup(ctx, "laptop")
	if err != nil {
		t.Fatalf("Lookup laptop: %v", err)
	}
	rdir := repoNode.(*repoRootDir)
	latestNode, err := rdir.Lookup(ctx, "latest")
	if err != nil {
		t.Fatalf("Lookup latest: %v", err)
	}
	target, err := latestNode.(*latestSymlinkNode).Readlink(ctx, &fuse.ReadlinkRequest{})
	if err != nil || target != "snapshots/snap-new" {
		t.Fatalf("latest Readlink = (%q, %v), want snapshots/snap-new", target, err)
	}

	// Browse /laptop/snapshots/snap-new/etc/hosts and verify LRU cache hit on second read.
	snapsNode, err := rdir.Lookup(ctx, "snapshots")
	if err != nil {
		t.Fatalf("Lookup snapshots: %v", err)
	}
	snapNode, err := snapsNode.(*snapshotsDir).Lookup(ctx, "snap-new")
	if err != nil {
		t.Fatalf("Lookup snap-new: %v", err)
	}
	etcNode, err := snapNode.(*snapDirNode).Lookup(ctx, "etc")
	if err != nil {
		t.Fatalf("Lookup etc: %v", err)
	}
	hostsNode, err := etcNode.(*snapDirNode).Lookup(ctx, "hosts")
	if err != nil {
		t.Fatalf("Lookup hosts: %v", err)
	}
	fnode := hostsNode.(*snapFileNode)

	// Opening for write must fail with EROFS.
	if _, err := fnode.Open(ctx, &fuse.OpenRequest{Flags: fuse.OpenReadWrite}, &fuse.OpenResponse{}); err != syscall.EROFS {
		t.Fatalf("OpenReadWrite err = %v, want EROFS", err)
	}

	h, err := fnode.Open(ctx, &fuse.OpenRequest{Flags: fuse.OpenReadOnly}, &fuse.OpenResponse{})
	if err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	fh := h.(*snapFileHandle)
	var r1, r2 fuse.ReadResponse
	if err := fh.Read(ctx, &fuse.ReadRequest{Offset: 0, Size: 64}, &r1); err != nil {
		t.Fatalf("Read 1: %v", err)
	}
	if string(r1.Data) != "127.0.0.1 new!\n" {
		t.Fatalf("Read 1 = %q", string(r1.Data))
	}
	if err := fh.Read(ctx, &fuse.ReadRequest{Offset: 10, Size: 5}, &r2); err != nil {
		t.Fatalf("Read 2: %v", err)
	}
	if string(r2.Data) != "new!\n" {
		t.Fatalf("Read 2 = %q", string(r2.Data))
	}
	if fake.readCalls != 1 {
		t.Fatalf("backend ReadFile calls = %d, want 1 (cached)", fake.readCalls)
	}

	// Verify symlink inside snapshot.
	symNode, err := etcNode.(*snapDirNode).Lookup(ctx, "current")
	if err != nil {
		t.Fatalf("Lookup current: %v", err)
	}
	if lt, err := symNode.(*snapSymlinkNode).Readlink(ctx, &fuse.ReadlinkRequest{}); err != nil || lt != "hosts" {
		t.Fatalf("symlink Readlink = (%q, %v), want hosts", lt, err)
	}

	// Verify .status/daemon, .status/repos, .status/laptop, README.md, AGENTS.md.
	statusDirNode, err := root.Lookup(ctx, ".status")
	if err != nil {
		t.Fatalf("Lookup .status: %v", err)
	}
	sdir := statusDirNode.(*statusRootDir)
	daemonNode, _ := sdir.Lookup(ctx, "daemon")
	daemonTxt, _ := daemonNode.(*syntheticFileNode).ReadAll(ctx)
	for _, want := range []string{"daemon: backup-fuse", "read_only: true", "fuse_control_path: /sys/fs/fuse/connections/77", "cache_dir: /var/cache/infra-fuse/backup"} {
		if !strings.Contains(string(daemonTxt), want) {
			t.Fatalf(".status/daemon missing %q:\n%s", want, string(daemonTxt))
		}
	}

	laptopStatusNode, _ := sdir.Lookup(ctx, "laptop")
	laptopTxt, _ := laptopStatusNode.(*syntheticFileNode).ReadAll(ctx)
	for _, want := range []string{
		"snapshot_count: 2",
		"latest_snapshot: snap-new",
		"last_snapshot_time: 2026-12-22T09:00:00Z",
		"backup_age: 3h0m0s",
		"backup_age_seconds: 10800",
		"last_check_status: ok",
		"disk_cache_bytes: 15",
	} {
		if !strings.Contains(string(laptopTxt), want) {
			t.Fatalf(".status/laptop missing %q:\n%s", want, string(laptopTxt))
		}
	}

	reposNode, _ := sdir.Lookup(ctx, "repos")
	reposTxt, _ := reposNode.(*syntheticFileNode).ReadAll(ctx)
	if !strings.Contains(string(reposTxt), "laptop\trestic\tready\t2\tsnap-new") {
		t.Fatalf("unexpected .status/repos:\n%s", string(reposTxt))
	}

	readmeNode, _ := root.Lookup(ctx, "README.md")
	readmeTxt, _ := readmeNode.(*syntheticFileNode).ReadAll(ctx)
	if !strings.Contains(string(readmeTxt), "backup-fuse") {
		t.Fatalf("unexpected README.md:\n%s", string(readmeTxt))
	}
	agentsNode, _ := root.Lookup(ctx, "AGENTS.md")
	agentsTxt, _ := agentsNode.(*syntheticFileNode).ReadAll(ctx)
	if !strings.Contains(string(agentsTxt), "read-only") {
		t.Fatalf("unexpected AGENTS.md:\n%s", string(agentsTxt))
	}
}
