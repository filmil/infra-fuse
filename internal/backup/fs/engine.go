// SPDX-License-Identifier: Apache-2.0

// Package fs implements the read-only FUSE filesystem, bounded disk cache
// integration, snapshot tree indexing, and .status/ observability for
// backup-fuse.
package fs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/filmil/infra-fuse/internal/backup/config"
	"github.com/filmil/infra-fuse/internal/backup/repo"
)

// EngineOptions configures a single backup repository Engine.
type EngineOptions struct {
	Config  *config.RepoConfig
	Backend repo.Backend
	Cache   *repo.DiskLRUCache
	Now     func() time.Time
}

// TreeEntry represents one directory, file, or symlink inside a cached snapshot tree.
type TreeEntry struct {
	Node     repo.Node
	Children []string
}

// SnapshotTree indexes all nodes in one immutable backup snapshot by normalized path.
type SnapshotTree struct {
	Snapshot repo.Snapshot
	Entries  map[string]*TreeEntry
}

// RepoStatus captures a non-blocking observability snapshot for .status/.
type RepoStatus struct {
	Name             string
	Format           string
	Repository       string
	State            string
	SnapshotCount    int
	LatestSnapshot   string
	LastSnapshotTime time.Time
	BackupAge        time.Duration
	HasSnapshot      bool
	HasCheck         bool
	LastCheckOK      bool
	LastCheckTime    time.Time
	LastCheckDetail  string
	DiskCacheBytes   int64
	LastError        string
}

// Engine manages snapshot metadata caching, decrypted file caching, and
// optional periodic integrity verification for one backup repository.
type Engine struct {
	cfg     *config.RepoConfig
	backend repo.Backend
	cache   *repo.DiskLRUCache
	nowFn   func() time.Time

	mu          sync.RWMutex
	snapshots   []repo.Snapshot
	snapByID    map[string]repo.Snapshot
	snapFetched time.Time
	trees       map[string]*SnapshotTree
	hasCheck    bool
	lastCheck   repo.CheckResult
	lastError   string

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewEngine constructs a repository Engine and optionally starts periodic checks.
func NewEngine(opts EngineOptions) *Engine {
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	e := &Engine{
		cfg:      opts.Config,
		backend:  opts.Backend,
		cache:    opts.Cache,
		nowFn:    nowFn,
		snapByID: make(map[string]repo.Snapshot),
		trees:    make(map[string]*SnapshotTree),
		stopCh:   make(chan struct{}),
	}
	if opts.Config != nil && opts.Config.CheckIntervalSec > 0 {
		interval := time.Duration(opts.Config.CheckIntervalSec) * time.Second
		e.wg.Add(1)
		go e.checkLoop(interval)
	}
	return e
}

func (e *Engine) checkLoop(interval time.Duration) {
	defer e.wg.Done()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-e.stopCh:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			_, _ = e.RunCheck(ctx)
			cancel()
		}
	}
}

// Shutdown stops background goroutines for this repository engine.
func (e *Engine) Shutdown() {
	e.stopOnce.Do(func() {
		close(e.stopCh)
	})
	e.wg.Wait()
}

func (e *Engine) refreshTTL() time.Duration {
	if e.cfg != nil && e.cfg.RefreshIntervalSec > 0 {
		return time.Duration(e.cfg.RefreshIntervalSec) * time.Second
	}
	return time.Duration(config.DefaultRefreshIntervalSec) * time.Second
}

// Snapshots returns cached snapshots ordered newest-first, refreshing when stale.
func (e *Engine) Snapshots(ctx context.Context) ([]repo.Snapshot, error) {
	now := e.nowFn()
	e.mu.RLock()
	if !e.snapFetched.IsZero() && now.Sub(e.snapFetched) < e.refreshTTL() {
		out := append([]repo.Snapshot(nil), e.snapshots...)
		e.mu.RUnlock()
		return out, nil
	}
	stale := append([]repo.Snapshot(nil), e.snapshots...)
	hasStale := !e.snapFetched.IsZero()
	e.mu.RUnlock()

	snaps, err := e.backend.ListSnapshots(ctx)
	if err != nil {
		e.mu.Lock()
		e.lastError = err.Error()
		e.mu.Unlock()
		if hasStale {
			return stale, nil
		}
		return nil, err
	}
	sort.Slice(snaps, func(i, j int) bool { return snaps[i].Time.After(snaps[j].Time) })

	byID := make(map[string]repo.Snapshot, len(snaps))
	for _, s := range snaps {
		byID[s.ID] = s
	}

	e.mu.Lock()
	e.snapshots = snaps
	e.snapByID = byID
	e.snapFetched = e.nowFn()
	e.lastError = ""
	e.mu.Unlock()
	return append([]repo.Snapshot(nil), snaps...), nil
}

// LatestSnapshot returns the newest snapshot if any exists.
func (e *Engine) LatestSnapshot(ctx context.Context) (repo.Snapshot, bool, error) {
	snaps, err := e.Snapshots(ctx)
	if err != nil {
		return repo.Snapshot{}, false, err
	}
	if len(snaps) == 0 {
		return repo.Snapshot{}, false, nil
	}
	return snaps[0], true, nil
}

// Tree loads and caches the immutable directory index for snapshotID.
func (e *Engine) Tree(ctx context.Context, snapshotID string) (*SnapshotTree, error) {
	e.mu.RLock()
	if t, ok := e.trees[snapshotID]; ok {
		e.mu.RUnlock()
		return t, nil
	}
	snap, hasSnap := e.snapByID[snapshotID]
	e.mu.RUnlock()

	if !hasSnap {
		snaps, err := e.Snapshots(ctx)
		if err != nil {
			return nil, err
		}
		for _, s := range snaps {
			if s.ID == snapshotID {
				snap = s
				hasSnap = true
				break
			}
		}
		if !hasSnap {
			return nil, repo.ErrNotFound
		}
	}

	nodes, err := e.backend.ListTree(ctx, snapshotID)
	if err != nil {
		e.mu.Lock()
		e.lastError = err.Error()
		e.mu.Unlock()
		return nil, err
	}

	tree := buildSnapshotTree(snap, nodes)
	e.mu.Lock()
	e.trees[snapshotID] = tree
	e.lastError = ""
	e.mu.Unlock()
	return tree, nil
}

func buildSnapshotTree(snap repo.Snapshot, nodes []repo.Node) *SnapshotTree {
	entries := map[string]*TreeEntry{
		"/": {
			Node: repo.Node{
				Path:    "/",
				Name:    snap.ID,
				Type:    "dir",
				Mode:    0o555,
				ModTime: snap.Time,
			},
		},
	}

	ensureDir := func(p string, modTime time.Time) *TreeEntry {
		p = normalizeSnapshotPath(p)
		if ent, ok := entries[p]; ok {
			return ent
		}
		var chain []string
		cur := p
		for cur != "/" {
			if _, ok := entries[cur]; ok {
				break
			}
			chain = append(chain, cur)
			cur = path.Dir(cur)
		}
		for i := len(chain) - 1; i >= 0; i-- {
			d := chain[i]
			entries[d] = &TreeEntry{
				Node: repo.Node{
					Path:    d,
					Name:    path.Base(d),
					Type:    "dir",
					Mode:    0o555,
					ModTime: modTime,
				},
			}
		}
		return entries[p]
	}

	for _, n := range nodes {
		p := normalizeSnapshotPath(n.Path)
		if p == "/" {
			continue
		}
		n.Path = p
		if n.Name == "" {
			n.Name = path.Base(p)
		}
		if n.ModTime.IsZero() {
			n.ModTime = snap.Time
		}
		ensureDir(path.Dir(p), n.ModTime)
		if existing, ok := entries[p]; ok && n.Type == "dir" {
			existing.Node = n
		} else {
			entries[p] = &TreeEntry{Node: n}
		}
	}

	// Build deterministic child lists.
	for p := range entries {
		if p == "/" {
			continue
		}
		parent := path.Dir(p)
		if pe, ok := entries[parent]; ok {
			pe.Children = append(pe.Children, path.Base(p))
		}
	}
	for _, ent := range entries {
		sort.Strings(ent.Children)
	}
	return &SnapshotTree{Snapshot: snap, Entries: entries}
}

func normalizeSnapshotPath(p string) string {
	clean := path.Clean("/" + strings.TrimSpace(p))
	return clean
}

// LookupInSnapshot resolves one path inside snapshotID.
func (e *Engine) LookupInSnapshot(ctx context.Context, snapshotID, relPath string) (*TreeEntry, error) {
	tree, err := e.Tree(ctx, snapshotID)
	if err != nil {
		return nil, err
	}
	ent, ok := tree.Entries[normalizeSnapshotPath(relPath)]
	if !ok {
		return nil, repo.ErrNotFound
	}
	return ent, nil
}

// ReadDirInSnapshot lists direct children of dirPath inside snapshotID.
func (e *Engine) ReadDirInSnapshot(ctx context.Context, snapshotID, dirPath string) ([]*TreeEntry, error) {
	tree, err := e.Tree(ctx, snapshotID)
	if err != nil {
		return nil, err
	}
	p := normalizeSnapshotPath(dirPath)
	ent, ok := tree.Entries[p]
	if !ok || ent.Node.Type != "dir" {
		return nil, repo.ErrNotFound
	}
	out := make([]*TreeEntry, 0, len(ent.Children))
	for _, name := range ent.Children {
		childPath := path.Join(p, name)
		if c, ok := tree.Entries[childPath]; ok {
			out = append(out, c)
		}
	}
	return out, nil
}

// ReadFile reads [offset, offset+size) from snapshotID:filePath using the
// bounded local LRU disk cache.
func (e *Engine) ReadFile(ctx context.Context, snapshotID, filePath string, offset int64, size int) ([]byte, error) {
	if offset < 0 || size <= 0 {
		return nil, nil
	}
	norm := normalizeSnapshotPath(filePath)
	cacheKey := snapshotID + ":" + norm

	var localPath string
	var ok bool
	if e.cache != nil {
		localPath, ok = e.cache.Get(cacheKey)
	}
	if !ok {
		if e.cache != nil {
			var err error
			localPath, err = e.cache.Put(cacheKey, func(dst io.Writer) (int64, error) {
				return e.backend.ReadFile(ctx, snapshotID, norm, dst)
			})
			if err != nil {
				e.mu.Lock()
				e.lastError = err.Error()
				e.mu.Unlock()
				return nil, err
			}
		} else {
			var buf strings.Builder
			if _, err := e.backend.ReadFile(ctx, snapshotID, norm, &buf); err != nil {
				return nil, err
			}
			data := []byte(buf.String())
			if offset >= int64(len(data)) {
				return nil, nil
			}
			end := offset + int64(size)
			if end > int64(len(data)) {
				end = int64(len(data))
			}
			return data[offset:end], nil
		}
	}

	f, err := os.Open(localPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	buf := make([]byte, size)
	n, err := f.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return buf[:n], nil
}

// RunCheck executes repository integrity verification and records the result.
func (e *Engine) RunCheck(ctx context.Context) (repo.CheckResult, error) {
	res, err := e.backend.Check(ctx)
	e.mu.Lock()
	e.hasCheck = true
	e.lastCheck = res
	if err != nil {
		e.lastError = err.Error()
	} else {
		e.lastError = ""
	}
	e.mu.Unlock()
	return res, err
}

// StatusSnapshot returns current health and cache metrics without blocking on
// subprocess execution.
func (e *Engine) StatusSnapshot() RepoStatus {
	now := e.nowFn()
	e.mu.RLock()
	defer e.mu.RUnlock()

	st := RepoStatus{
		Name:          e.cfg.EffectiveMountDir(),
		Format:        e.cfg.Format,
		Repository:    e.cfg.Repository,
		State:         "ready",
		SnapshotCount: len(e.snapshots),
		HasCheck:      e.hasCheck,
		LastError:     e.lastError,
	}
	if e.lastError != "" {
		st.State = "degraded"
	}
	if len(e.snapshots) > 0 {
		latest := e.snapshots[0]
		st.HasSnapshot = true
		st.LatestSnapshot = latest.ID
		st.LastSnapshotTime = latest.Time
		if !latest.Time.IsZero() && now.After(latest.Time) {
			st.BackupAge = now.Sub(latest.Time)
		}
	}
	if e.hasCheck {
		st.LastCheckOK = e.lastCheck.OK
		st.LastCheckTime = e.lastCheck.CheckedAt
		st.LastCheckDetail = singleLine(e.lastCheck.Summary)
	}
	if e.cache != nil {
		st.DiskCacheBytes = e.cache.TotalBytes()
	}
	return st
}

func singleLine(s string) string {
	s = strings.TrimSpace(s)
	s = strings.ReplaceAll(s, "\r\n", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\t", " ")
	if len(s) > 200 {
		return s[:200] + "..."
	}
	return s
}

func formatDurationShort(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	return d.Truncate(time.Second).String()
}

// RepoLabel returns the configured mount subdirectory name.
func (e *Engine) RepoLabel() string {
	if e.cfg == nil {
		return ""
	}
	return e.cfg.EffectiveMountDir()
}

// String summarizes the repository engine for diagnostics.
func (e *Engine) String() string {
	if e.cfg == nil {
		return "backup-engine"
	}
	return fmt.Sprintf("%s(%s:%s)", e.cfg.EffectiveMountDir(), e.cfg.Format, e.cfg.Repository)
}
