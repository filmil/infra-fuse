// SPDX-License-Identifier: Apache-2.0

// Package repo implements read-only restic and borg backup repository
// adapters and a bounded LRU disk cache for decrypted snapshot trees and files.
package repo

import (
	"bufio"
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/filmil/infra-fuse/internal/backup/config"
)

// ErrNotFound indicates a snapshot or path does not exist in the repository.
var ErrNotFound = errors.New("backup: not found")

// Snapshot summarizes one backup snapshot or archive.
type Snapshot struct {
	ID       string
	ShortID  string
	Time     time.Time
	Hostname string
	Paths    []string
	Tags     []string
}

// Node describes one file, directory, or symlink inside a snapshot tree.
type Node struct {
	Path       string
	Name       string
	Type       string // "file", "dir", "symlink"
	Size       int64
	Mode       os.FileMode
	ModTime    time.Time
	LinkTarget string
}

// CheckResult holds the outcome of a repository integrity verification run.
type CheckResult struct {
	OK        bool
	CheckedAt time.Time
	Summary   string
}

// Backend abstracts read-only restic and borg repository access.
type Backend interface {
	// ListSnapshots returns all snapshots ordered newest-first.
	ListSnapshots(ctx context.Context) ([]Snapshot, error)
	// ListTree returns all nodes within snapshotID.
	ListTree(ctx context.Context, snapshotID string) ([]Node, error)
	// ReadFile streams filePath inside snapshotID into dst.
	ReadFile(ctx context.Context, snapshotID, filePath string, dst io.Writer) (int64, error)
	// Check verifies repository metadata/index integrity.
	Check(ctx context.Context) (CheckResult, error)
}

// NewBackend constructs a ResticBackend or BorgBackend from cfg.
func NewBackend(cfg *config.RepoConfig) (Backend, error) {
	switch cfg.Format {
	case config.FormatRestic:
		return &ResticBackend{cfg: cfg}, nil
	case config.FormatBorg:
		return &BorgBackend{cfg: cfg}, nil
	default:
		return nil, fmt.Errorf("backup %q: unsupported format %q", cfg.Name, cfg.Format)
	}
}

// --- Restic backend ---

// ResticBackend reads restic repositories via the restic CLI without ever
// exposing passphrases in command-line arguments.
type ResticBackend struct {
	cfg *config.RepoConfig
}

func (b *ResticBackend) env() []string {
	env := append([]string(nil), os.Environ()...)
	env = append(env, "RESTIC_REPOSITORY="+b.cfg.Repository)
	if b.cfg.PasswordFile != "" {
		env = append(env, "RESTIC_PASSWORD_FILE="+b.cfg.PasswordFile)
	}
	if b.cfg.PasswordCommand != "" {
		env = append(env, "RESTIC_PASSWORD_COMMAND="+b.cfg.PasswordCommand)
	}
	for k, v := range b.cfg.ExtraEnv {
		env = append(env, k+"="+v)
	}
	return env
}

func (b *ResticBackend) timeout() time.Duration {
	if b.cfg.CommandTimeoutSec > 0 {
		return time.Duration(b.cfg.CommandTimeoutSec) * time.Second
	}
	return time.Duration(config.DefaultCommandTimeoutSec) * time.Second
}

// ListSnapshots runs `restic snapshots --json`.
func (b *ResticBackend) ListSnapshots(ctx context.Context) ([]Snapshot, error) {
	cctx, cancel := context.WithTimeout(ctx, b.timeout())
	defer cancel()
	cmd := exec.CommandContext(cctx, b.cfg.Binary, "snapshots", "--json")
	cmd.Env = b.env()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("restic snapshots: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	var raw []struct {
		ID       string    `json:"id"`
		ShortID  string    `json:"short_id"`
		Time     time.Time `json:"time"`
		Hostname string    `json:"hostname"`
		Paths    []string  `json:"paths"`
		Tags     []string  `json:"tags"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &raw); err != nil {
		return nil, fmt.Errorf("parsing restic snapshots JSON: %w", err)
	}
	out := make([]Snapshot, 0, len(raw))
	for _, s := range raw {
		id := s.ShortID
		if id == "" {
			id = s.ID
			if len(id) > 8 {
				id = id[:8]
			}
		}
		out = append(out, Snapshot{
			ID:       id,
			ShortID:  id,
			Time:     s.Time.UTC(),
			Hostname: s.Hostname,
			Paths:    s.Paths,
			Tags:     s.Tags,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time.After(out[j].Time) })
	return out, nil
}

// ListTree runs `restic ls --json <snapshotID>`.
func (b *ResticBackend) ListTree(ctx context.Context, snapshotID string) ([]Node, error) {
	cctx, cancel := context.WithTimeout(ctx, b.timeout())
	defer cancel()
	cmd := exec.CommandContext(cctx, b.cfg.Binary, "ls", "--json", snapshotID)
	cmd.Env = b.env()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("restic ls %s: %w (%s)", snapshotID, err, strings.TrimSpace(stderr.String()))
	}
	var nodes []Node
	scanner := bufio.NewScanner(&stdout)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var item struct {
			StructType string    `json:"struct_type"`
			Name       string    `json:"name"`
			Type       string    `json:"type"`
			Path       string    `json:"path"`
			Size       int64     `json:"size"`
			Mode       uint32    `json:"mode"`
			Mtime      time.Time `json:"mtime"`
			LinkTarget string    `json:"linktarget"`
		}
		if err := json.Unmarshal([]byte(line), &item); err != nil {
			continue
		}
		if item.StructType == "snapshot" || item.Path == "" {
			continue
		}
		clean := path.Clean("/" + item.Path)
		if clean == "/" {
			continue
		}
		nt := item.Type
		if nt == "" {
			nt = "file"
		}
		mode := os.FileMode(item.Mode) & os.ModePerm
		if mode == 0 {
			if nt == "dir" {
				mode = 0o555
			} else {
				mode = 0o444
			}
		}
		nodes = append(nodes, Node{
			Path:       clean,
			Name:       path.Base(clean),
			Type:       nt,
			Size:       item.Size,
			Mode:       mode,
			ModTime:    item.Mtime.UTC(),
			LinkTarget: item.LinkTarget,
		})
	}
	return nodes, scanner.Err()
}

// ReadFile runs `restic dump <snapshotID> <filePath>` streaming into dst.
func (b *ResticBackend) ReadFile(ctx context.Context, snapshotID, filePath string, dst io.Writer) (int64, error) {
	cctx, cancel := context.WithTimeout(ctx, b.timeout())
	defer cancel()
	clean := path.Clean("/" + filePath)
	cmd := exec.CommandContext(cctx, b.cfg.Binary, "dump", snapshotID, clean)
	cmd.Env = b.env()
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return 0, err
	}
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	n, copyErr := io.Copy(dst, stdout)
	waitErr := cmd.Wait()
	if copyErr != nil {
		return n, copyErr
	}
	if waitErr != nil {
		return n, fmt.Errorf("restic dump %s %s: %w (%s)", snapshotID, clean, waitErr, strings.TrimSpace(stderr.String()))
	}
	return n, nil
}

// Check runs `restic check` to verify repository structure and index integrity.
func (b *ResticBackend) Check(ctx context.Context) (CheckResult, error) {
	cctx, cancel := context.WithTimeout(ctx, b.timeout())
	defer cancel()
	cmd := exec.CommandContext(cctx, b.cfg.Binary, "check")
	cmd.Env = b.env()
	out, err := cmd.CombinedOutput()
	now := time.Now().UTC()
	summary := strings.TrimSpace(string(out))
	if err != nil {
		if summary == "" {
			summary = err.Error()
		}
		return CheckResult{OK: false, CheckedAt: now, Summary: summary}, err
	}
	if summary == "" {
		summary = "no errors were found"
	}
	return CheckResult{OK: true, CheckedAt: now, Summary: summary}, nil
}

// --- Borg backend ---

// BorgBackend reads BorgBackup repositories via the borg CLI, supplying
// passphrases strictly via BORG_PASSCOMMAND or BORG_PASSPHRASE env vars.
type BorgBackend struct {
	cfg *config.RepoConfig
}

func (b *BorgBackend) env() ([]string, error) {
	env := append([]string(nil), os.Environ()...)
	env = append(env, "BORG_REPO="+b.cfg.Repository)
	if b.cfg.PasswordCommand != "" {
		env = append(env, "BORG_PASSCOMMAND="+b.cfg.PasswordCommand)
	} else if b.cfg.PasswordFile != "" {
		data, err := os.ReadFile(b.cfg.PasswordFile)
		if err != nil {
			return nil, fmt.Errorf("reading borg password_file %s: %w", b.cfg.PasswordFile, err)
		}
		env = append(env, "BORG_PASSPHRASE="+strings.TrimRight(string(data), "\r\n"))
	}
	for k, v := range b.cfg.ExtraEnv {
		env = append(env, k+"="+v)
	}
	return env, nil
}

func (b *BorgBackend) timeout() time.Duration {
	if b.cfg.CommandTimeoutSec > 0 {
		return time.Duration(b.cfg.CommandTimeoutSec) * time.Second
	}
	return time.Duration(config.DefaultCommandTimeoutSec) * time.Second
}

// ListSnapshots runs `borg list --json`.
func (b *BorgBackend) ListSnapshots(ctx context.Context) ([]Snapshot, error) {
	env, err := b.env()
	if err != nil {
		return nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, b.timeout())
	defer cancel()
	cmd := exec.CommandContext(cctx, b.cfg.Binary, "list", "--json")
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("borg list: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	var raw struct {
		Archives []struct {
			Name string `json:"name"`
			ID   string `json:"id"`
			Time string `json:"time"`
		} `json:"archives"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &raw); err != nil {
		return nil, fmt.Errorf("parsing borg list JSON: %w", err)
	}
	out := make([]Snapshot, 0, len(raw.Archives))
	for _, a := range raw.Archives {
		t, _ := time.Parse("2006-01-02T15:04:05.999999", a.Time)
		if t.IsZero() {
			t, _ = time.Parse(time.RFC3339Nano, a.Time)
		}
		out = append(out, Snapshot{
			ID:      a.Name,
			ShortID: a.Name,
			Time:    t.UTC(),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Time.After(out[j].Time) })
	return out, nil
}

// ListTree runs `borg list --json-lines ::<archive>`.
func (b *BorgBackend) ListTree(ctx context.Context, snapshotID string) ([]Node, error) {
	env, err := b.env()
	if err != nil {
		return nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, b.timeout())
	defer cancel()
	cmd := exec.CommandContext(cctx, b.cfg.Binary, "list", "--json-lines", "::"+snapshotID)
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("borg list %s: %w (%s)", snapshotID, err, strings.TrimSpace(stderr.String()))
	}
	var nodes []Node
	scanner := bufio.NewScanner(&stdout)
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var item struct {
			Type       string `json:"type"` // "-", "d", "l"
			Path       string `json:"path"`
			Size       int64  `json:"size"`
			Mtime      string `json:"mtime"`
			LinkTarget string `json:"linktarget"`
		}
		if err := json.Unmarshal([]byte(line), &item); err != nil || item.Path == "" {
			continue
		}
		clean := path.Clean("/" + item.Path)
		if clean == "/" {
			continue
		}
		nt := "file"
		mode := os.FileMode(0o444)
		switch item.Type {
		case "d":
			nt = "dir"
			mode = 0o555
		case "l":
			nt = "symlink"
			mode = 0o777
		}
		mt, _ := time.Parse("2006-01-02T15:04:05.999999", item.Mtime)
		if mt.IsZero() {
			mt, _ = time.Parse(time.RFC3339Nano, item.Mtime)
		}
		nodes = append(nodes, Node{
			Path:       clean,
			Name:       path.Base(clean),
			Type:       nt,
			Size:       item.Size,
			Mode:       mode,
			ModTime:    mt.UTC(),
			LinkTarget: item.LinkTarget,
		})
	}
	return nodes, scanner.Err()
}

// ReadFile runs `borg extract --stdout ::<archive> <relPath>` into dst.
func (b *BorgBackend) ReadFile(ctx context.Context, snapshotID, filePath string, dst io.Writer) (int64, error) {
	env, err := b.env()
	if err != nil {
		return 0, err
	}
	cctx, cancel := context.WithTimeout(ctx, b.timeout())
	defer cancel()
	rel := strings.TrimPrefix(path.Clean("/"+filePath), "/")
	cmd := exec.CommandContext(cctx, b.cfg.Binary, "extract", "--stdout", "::"+snapshotID, rel)
	cmd.Env = env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return 0, err
	}
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	n, copyErr := io.Copy(dst, stdout)
	waitErr := cmd.Wait()
	if copyErr != nil {
		return n, copyErr
	}
	if waitErr != nil {
		return n, fmt.Errorf("borg extract %s %s: %w (%s)", snapshotID, rel, waitErr, strings.TrimSpace(stderr.String()))
	}
	return n, nil
}

// Check runs `borg check --repository-only` to verify repository integrity.
func (b *BorgBackend) Check(ctx context.Context) (CheckResult, error) {
	env, err := b.env()
	if err != nil {
		return CheckResult{OK: false, CheckedAt: time.Now().UTC(), Summary: err.Error()}, err
	}
	cctx, cancel := context.WithTimeout(ctx, b.timeout())
	defer cancel()
	cmd := exec.CommandContext(cctx, b.cfg.Binary, "check", "--repository-only")
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	now := time.Now().UTC()
	summary := strings.TrimSpace(string(out))
	if err != nil {
		if summary == "" {
			summary = err.Error()
		}
		return CheckResult{OK: false, CheckedAt: now, Summary: summary}, err
	}
	if summary == "" {
		summary = "repository check passed"
	}
	return CheckResult{OK: true, CheckedAt: now, Summary: summary}, nil
}

// --- Bounded LRU Disk Cache ---

type lruEntry struct {
	key  string
	path string
	size int64
	elem *list.Element
}

// DiskLRUCache caches extracted snapshot files on disk with bounded total byte
// size, evicting least-recently-used files when MaxBytes is exceeded.
type DiskLRUCache struct {
	dir      string
	maxBytes int64

	mu      sync.Mutex
	total   int64
	entries map[string]*lruEntry
	order   *list.List // front = MRU, back = LRU
}

// NewDiskLRUCache creates or initializes a bounded LRU cache directory.
func NewDiskLRUCache(dir string, maxBytes int64) (*DiskLRUCache, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	return &DiskLRUCache{
		dir:      dir,
		maxBytes: maxBytes,
		entries:  make(map[string]*lruEntry),
		order:    list.New(),
	}, nil
}

// TotalBytes returns the total bytes currently tracked in the cache.
func (c *DiskLRUCache) TotalBytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total
}

// Get returns the local cached file path for key if present on disk, updating LRU recency.
func (c *DiskLRUCache) Get(key string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ent, ok := c.entries[key]
	if !ok {
		return "", false
	}
	if _, err := os.Stat(ent.path); err != nil {
		c.removeLocked(ent)
		return "", false
	}
	c.order.MoveToFront(ent.elem)
	return ent.path, true
}

// Put writes a cached file for key using fill and evicts least-recently-used
// entries until TotalBytes() <= maxBytes.
func (c *DiskLRUCache) Put(key string, fill func(dst io.Writer) (int64, error)) (string, error) {
	sum := sha256.Sum256([]byte(key))
	filePath := filepath.Join(c.dir, hex.EncodeToString(sum[:16]))
	tmpPath := filePath + ".tmp"

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return "", err
	}
	n, err := fill(f)
	_ = f.Close()
	if err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := os.Rename(tmpPath, filePath); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.entries[key]; ok {
		c.total -= existing.size
		existing.size = n
		c.total += n
		c.order.MoveToFront(existing.elem)
	} else {
		ent := &lruEntry{key: key, path: filePath, size: n}
		ent.elem = c.order.PushFront(ent)
		c.entries[key] = ent
		c.total += n
	}
	c.evictLocked()
	return filePath, nil
}

func (c *DiskLRUCache) evictLocked() {
	if c.maxBytes <= 0 {
		return
	}
	for c.total > c.maxBytes && c.order.Len() > 1 {
		oldest := c.order.Back()
		if oldest == nil {
			break
		}
		ent := oldest.Value.(*lruEntry)
		_ = os.Remove(ent.path)
		c.removeLocked(ent)
	}
}

func (c *DiskLRUCache) removeLocked(ent *lruEntry) {
	c.order.Remove(ent.elem)
	delete(c.entries, ent.key)
	c.total -= ent.size
	if c.total < 0 {
		c.total = 0
	}
}
