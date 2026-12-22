// SPDX-License-Identifier: Apache-2.0

// Package fs implements the fortified multi-host SFTP FUSE filesystem with
// TTL metadata caching, .status/ telemetry, and journaled crash recovery.
package fs

import (
	"path"
	"strings"
	"sync"
	"time"

	"github.com/filmil/infra-fuse/internal/sftp/client"
)

const (
	negativeCacheTTL  = time.Second
	maxMetaCacheItems = 16384
)

type attrEntry struct {
	info      *client.FileInfo
	notFound  bool
	expiresAt time.Time
}

type dirEntry struct {
	entries   []*client.FileInfo
	expiresAt time.Time
}

// metaCache caches per-host Lstat attributes and ReadDir listings with
// independent TTLs and automatic invalidation on local mutations.
type metaCache struct {
	attrTTL time.Duration
	dirTTL  time.Duration

	mu    sync.RWMutex
	attrs map[string]attrEntry
	dirs  map[string]dirEntry
}

func newMetaCache(attrTTL, dirTTL time.Duration) *metaCache {
	return &metaCache{
		attrTTL: attrTTL,
		dirTTL:  dirTTL,
		attrs:   make(map[string]attrEntry),
		dirs:    make(map[string]dirEntry),
	}
}

func (c *metaCache) getAttr(remotePath string) (*client.FileInfo, bool, bool) {
	if c.attrTTL <= 0 {
		return nil, false, false
	}
	c.mu.RLock()
	e, ok := c.attrs[remotePath]
	c.mu.RUnlock()
	if !ok || time.Now().After(e.expiresAt) {
		return nil, false, false
	}
	if e.notFound {
		return nil, true, true
	}
	cp := *e.info
	return &cp, false, true
}

func (c *metaCache) putAttr(remotePath string, info *client.FileInfo) {
	if c.attrTTL <= 0 || info == nil {
		return
	}
	cp := *info
	c.mu.Lock()
	if len(c.attrs) >= maxMetaCacheItems {
		clear(c.attrs)
	}
	c.attrs[remotePath] = attrEntry{
		info:      &cp,
		expiresAt: time.Now().Add(c.attrTTL),
	}
	c.mu.Unlock()
}

func (c *metaCache) putNotFound(remotePath string) {
	if c.attrTTL <= 0 {
		return
	}
	ttl := negativeCacheTTL
	if c.attrTTL < ttl {
		ttl = c.attrTTL
	}
	c.mu.Lock()
	if len(c.attrs) >= maxMetaCacheItems {
		clear(c.attrs)
	}
	c.attrs[remotePath] = attrEntry{
		notFound:  true,
		expiresAt: time.Now().Add(ttl),
	}
	c.mu.Unlock()
}

func (c *metaCache) getDir(remotePath string) ([]*client.FileInfo, bool) {
	if c.dirTTL <= 0 {
		return nil, false
	}
	c.mu.RLock()
	e, ok := c.dirs[remotePath]
	c.mu.RUnlock()
	if !ok || time.Now().After(e.expiresAt) {
		return nil, false
	}
	out := make([]*client.FileInfo, len(e.entries))
	for i, fi := range e.entries {
		cp := *fi
		out[i] = &cp
	}
	return out, true
}

func (c *metaCache) putDir(remotePath string, entries []*client.FileInfo) {
	if c.dirTTL <= 0 {
		return
	}
	now := time.Now()
	dirExp := now.Add(c.dirTTL)
	attrExp := now.Add(c.attrTTL)

	copied := make([]*client.FileInfo, len(entries))
	for i, fi := range entries {
		cp := *fi
		copied[i] = &cp
	}

	c.mu.Lock()
	if len(c.dirs) >= maxMetaCacheItems/4 {
		clear(c.dirs)
	}
	c.dirs[remotePath] = dirEntry{
		entries:   copied,
		expiresAt: dirExp,
	}
	if c.attrTTL > 0 {
		if len(c.attrs)+len(copied) >= maxMetaCacheItems {
			clear(c.attrs)
		}
		for _, fi := range copied {
			childPath := joinRemotePath(remotePath, fi.Name)
			cp := *fi
			c.attrs[childPath] = attrEntry{
				info:      &cp,
				expiresAt: attrExp,
			}
		}
	}
	c.mu.Unlock()
}

func (c *metaCache) invalidatePath(remotePath string) {
	parent := path.Dir(remotePath)
	c.mu.Lock()
	delete(c.attrs, remotePath)
	delete(c.dirs, remotePath)
	delete(c.dirs, parent)
	c.mu.Unlock()
}

func (c *metaCache) invalidateTree(remotePath string) {
	parent := path.Dir(remotePath)
	prefix := remotePath
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}
	c.mu.Lock()
	delete(c.dirs, parent)
	for k := range c.attrs {
		if k == remotePath || strings.HasPrefix(k, prefix) {
			delete(c.attrs, k)
		}
	}
	for k := range c.dirs {
		if k == remotePath || strings.HasPrefix(k, prefix) {
			delete(c.dirs, k)
		}
	}
	c.mu.Unlock()
}

func (c *metaCache) len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.attrs) + len(c.dirs)
}

func joinRemotePath(base, name string) string {
	if base == "" || base == "." {
		return name
	}
	if base == "/" {
		return "/" + strings.TrimPrefix(name, "/")
	}
	return strings.TrimSuffix(base, "/") + "/" + strings.TrimPrefix(name, "/")
}
