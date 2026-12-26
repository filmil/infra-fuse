// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"context"
	"hash/fnv"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/filmil/infra-fuse/internal/gdrive/cache"
	"github.com/filmil/infra-fuse/pkg/journal"
	"github.com/filmil/infra-fuse/pkg/supervise"
	"github.com/filmil/infra-fuse/third_party/fuse"
	fusefs "github.com/filmil/infra-fuse/third_party/fuse/fs"
	"github.com/golang/glog"
)

const (
	// DaemonName identifies gdrive-fuse in supervisor probe paths and memfd names.
	DaemonName = "gdrive-fuse"

	attrValidDuration = 5 * time.Second
)

// FuseFS serves a multi-account Google Drive mount root containing one
// directory per account, a synthetic .status/ directory, README.md, and
// AGENTS.md. It implements fs.TableObserver so node/handle tables and dirty
// local cache files survive server restarts.
type FuseFS struct {
	mountpoint      string
	fuseControlPath string
	cacheDir        string
	probeName       string
	supervised      bool
	hangTimeout     time.Duration
	startedAt       time.Time
	uid             uint32
	gid             uint32

	accounts map[string]*AccountMount

	// Lock order: fusefs.Server.meta -> mu -> jmu (TableObserver callbacks
	// acquire only jmu, never mu, preventing lock inversion).
	mu      sync.Mutex
	root    *fuseNode
	nodeMap map[string]*fuseNode

	jmu            sync.Mutex
	journal        *journal.Journal
	byID           map[fuse.NodeID]*fuseNode
	restoredWrites []*restoredWrite
}

type restoredWrite struct {
	node *fuseNode
	dc   journal.DirtyCacheRecord
}

var (
	_ fusefs.FS            = (*FuseFS)(nil)
	_ fusefs.FSStatfser    = (*FuseFS)(nil)
	_ fusefs.TableObserver = (*FuseFS)(nil)
)

// NewMultiFuseFS constructs a fortified multi-account FUSE filesystem with
// top-level account directories, .status/, README.md, and AGENTS.md.
func NewMultiFuseFS(opts MultiOptions) *FuseFS {
	uid := opts.UID
	gid := opts.GID
	if uid == 0 && gid == 0 {
		uid = uint32(os.Getuid())
		gid = uint32(os.Getgid())
	}
	accs := make(map[string]*AccountMount, len(opts.Accounts))
	for i := range opts.Accounts {
		a := opts.Accounts[i]
		accs[a.Label] = &a
	}
	f := &FuseFS{
		mountpoint:      opts.Mountpoint,
		fuseControlPath: opts.FuseControlPath,
		cacheDir:        opts.CacheDir,
		probeName:       supervise.ProbeName(DaemonName),
		supervised:      opts.Supervised,
		hangTimeout:     opts.HangTimeout,
		startedAt:       time.Now(),
		uid:             uid,
		gid:             gid,
		accounts:        accs,
		nodeMap:         make(map[string]*fuseNode),
		byID:            make(map[fuse.NodeID]*fuseNode),
	}
	f.root = &fuseNode{
		fs:      f,
		inode:   1,
		path:    "/",
		mode:    os.ModeDir | 0o555,
		mapped:  true,
		jpath:   "/",
		jmode:   uint32(os.ModeDir | 0o555),
		jmapped: true,
	}
	f.nodeMap["/"] = f.root
	return f
}

// Serve mounts f onto conn, restoring tables from restored when non-nil and
// enabling AbortLost when adopted is true. It returns a channel delivering the
// final Serve error once the mount closes.
func (f *FuseFS) Serve(conn *fuse.Conn, j *journal.Journal, restored *journal.State, adopted bool) (<-chan error, error) {
	f.jmu.Lock()
	f.journal = j
	f.jmu.Unlock()

	var tableState *fusefs.State
	if restored != nil && len(restored.Nodes) > 0 {
		st := f.restore(*restored)
		tableState = &st
	}

	cfg := &fusefs.Config{Observer: f}
	if adopted {
		cfg.AbortLost = supervise.AbortLostWindow
	}
	srv := fusefs.New(conn, cfg)
	if tableState != nil {
		if err := srv.Restore(*tableState); err != nil {
			return nil, err
		}
		glog.Infof("%s: restored %d nodes and %d open handles from journal",
			DaemonName, len(tableState.Nodes), len(tableState.Handles))
	}

	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(f)
		close(done)
	}()

	if tableState != nil {
		go f.FinishRestoredWrites(context.Background())
	}
	return done, nil
}

// Root implements fusefs.FS.
func (f *FuseFS) Root() (fusefs.Node, error) {
	return f.root, nil
}

// Statfs implements fusefs.FSStatfser without blocking on network I/O,
// summing quota blocks across all healthy mounted accounts.
func (f *FuseFS) Statfs(_ context.Context, _ *fuse.StatfsRequest, resp *fuse.StatfsResponse) error {
	const bsize uint32 = 4096
	var total, free, avail uint64
	healthy := 0
	for _, acc := range f.accounts {
		if acc.Engine == nil {
			continue
		}
		healthy++
		t, fr, av, _ := acc.Engine.Statfs()
		total += t
		free += fr
		avail += av
	}
	if healthy == 0 {
		const fallback = uint64(1<<50) / uint64(bsize)
		total, free, avail = fallback, fallback, fallback
	}
	resp.Blocks = total
	resp.Bfree = free
	resp.Bavail = avail
	resp.Bsize = bsize
	resp.Namelen = 256
	resp.Frsize = bsize
	return nil
}

// resolveAccountPath maps a full mount path (such as "/filmil@gmail.com/a/b")
// to its account entry and account-relative path ("/a/b").
func (f *FuseFS) resolveAccountPath(fullPath string) (*AccountMount, string, bool) {
	fullPath = cleanMountPath(fullPath)
	if fullPath == "/" || fullPath == RootReadmePath || fullPath == RootAgentsPath ||
		fullPath == StatusDirPath || strings.HasPrefix(fullPath, StatusDirPath+"/") {
		return nil, "", false
	}
	trimmed := strings.TrimPrefix(fullPath, "/")
	acctName, rest, hasSlash := strings.Cut(trimmed, "/")
	acc, ok := f.accounts[acctName]
	if !ok {
		return nil, "", false
	}
	if !hasSlash || rest == "" {
		return acc, "/", true
	}
	return acc, "/" + rest, true
}

// --- fusefs.TableObserver implementation ---

// NodeSaved implements fusefs.TableObserver.
func (f *FuseFS) NodeSaved(e fusefs.NodeEntry) {
	n, ok := e.Node.(*fuseNode)
	if !ok {
		return
	}
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if old := f.byID[e.ID]; old != nil && old != n {
		old.kernelID = 0
	}
	isNew := n.kernelID != e.ID
	n.kernelID = e.ID
	f.byID[e.ID] = n
	if f.journal == nil {
		return
	}
	f.journal.PutNode(e.ID, journal.NodeRecord{
		Inode:    e.Inode,
		Gen:      e.Generation,
		Refs:     e.Refs,
		Mode:     n.jmode,
		Path:     n.jpath,
		RemoteID: n.jremoteID,
		Mapped:   n.jmapped,
	})
	if isNew {
		if n.jcache != nil {
			f.journal.PutDirtyCache(e.ID, *n.jcache)
		} else if f.journal.HasDirtyCache(e.ID) {
			f.journal.DropDirtyCache(e.ID)
		}
	}
	f.checkJournalLocked()
}

// NodeRemoved implements fusefs.TableObserver.
func (f *FuseFS) NodeRemoved(id fuse.NodeID) {
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if n := f.byID[id]; n != nil {
		n.kernelID = 0
		delete(f.byID, id)
	}
	if f.journal != nil {
		f.journal.ForgetNode(id)
		f.checkJournalLocked()
	}
}

// HandleSaved implements fusefs.TableObserver.
func (f *FuseFS) HandleSaved(e fusefs.HandleEntry) {
	h, ok := e.Handle.(*fuseHandle)
	if !ok {
		return
	}
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if f.journal != nil {
		f.journal.PutHandle(e.ID, journal.HandleRecord{
			Node:  h.node.kernelID,
			Flags: uint32(h.flags),
		})
		f.checkJournalLocked()
	}
}

// HandleRemoved implements fusefs.TableObserver.
func (f *FuseFS) HandleRemoved(id fuse.HandleID) {
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if _, ok := f.journal.LiveHandle(id); ok {
		f.journal.ReleaseHandle(id)
		f.checkJournalLocked()
	}
}

func (f *FuseFS) checkJournalLocked() {
	if err := f.journal.Err(); err != nil {
		glog.Errorf("%s: journal write failed; restarts will not preserve open files: %v", DaemonName, err)
		f.journal = nil
	}
}

func (f *FuseFS) recordDirtyCache(n *fuseNode, dc *journal.DirtyCacheRecord) {
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if dc == nil && n.jcache == nil {
		return
	}
	n.jcache = dc
	if f.journal == nil || n.kernelID == 0 {
		return
	}
	if dc == nil {
		f.journal.DropDirtyCache(n.kernelID)
	} else {
		f.journal.PutDirtyCache(n.kernelID, *dc)
	}
	f.checkJournalLocked()
}

func (f *FuseFS) recordPathChange(n *fuseNode, newPath string) {
	f.jmu.Lock()
	defer f.jmu.Unlock()
	n.jpath = newPath
	if f.journal != nil && n.kernelID != 0 {
		f.journal.SetPath(n.kernelID, newPath)
		f.checkJournalLocked()
	}
}

func (f *FuseFS) recordMappedChange(n *fuseNode, mapped bool) {
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if n.jmapped == mapped {
		return
	}
	n.jmapped = mapped
	if f.journal != nil && n.kernelID != 0 {
		f.journal.SetMapped(n.kernelID, mapped)
		f.checkJournalLocked()
	}
}

func (f *FuseFS) restore(st journal.State) fusefs.State {
	out := fusefs.State{NodeGeneration: st.MaxGen}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jmu.Lock()
	defer f.jmu.Unlock()

	nids := make([]fuse.NodeID, 0, len(st.Nodes))
	for id := range st.Nodes {
		nids = append(nids, id)
	}
	sort.Slice(nids, func(i, j int) bool { return nids[i] < nids[j] })

	for _, id := range nids {
		jn := st.Nodes[id]
		if id == 1 {
			f.root.kernelID = 1
			f.byID[1] = f.root
			out.Nodes = append(out.Nodes, fusefs.NodeEntry{
				ID: id, Inode: jn.Inode, Generation: jn.Gen, Refs: jn.Refs,
			})
			continue
		}
		if existing := f.nodeMap[jn.Path]; existing != nil && jn.Mapped {
			jn.Mapped = false
			if f.journal != nil {
				f.journal.SetMapped(id, false)
			}
		}
		n := &fuseNode{
			fs:        f,
			inode:     jn.Inode,
			path:      jn.Path,
			remoteID:  jn.RemoteID,
			mode:      os.FileMode(jn.Mode),
			mapped:    jn.Mapped,
			kernelID:  id,
			jpath:     jn.Path,
			jremoteID: jn.RemoteID,
			jmode:     jn.Mode,
			jmapped:   jn.Mapped,
		}
		f.byID[id] = n
		if jn.Mapped {
			f.nodeMap[jn.Path] = n
		}
		out.Nodes = append(out.Nodes, fusefs.NodeEntry{
			ID: id, Inode: jn.Inode, Generation: jn.Gen, Refs: jn.Refs, Node: n,
		})
	}

	cids := make([]fuse.NodeID, 0, len(st.DirtyCaches))
	for id := range st.DirtyCaches {
		cids = append(cids, id)
	}
	sort.Slice(cids, func(i, j int) bool { return cids[i] < cids[j] })
	for _, id := range cids {
		dc := st.DirtyCaches[id]
		n := f.byID[id]
		if n == nil || !n.jmapped {
			if f.journal != nil {
				f.journal.DropDirtyCache(id)
			}
			continue
		}
		dcCopy := dc
		n.jcache = &dcCopy
		f.restoredWrites = append(f.restoredWrites, &restoredWrite{node: n, dc: dcCopy})
	}

	hids := make([]fuse.HandleID, 0, len(st.Handles))
	for id := range st.Handles {
		hids = append(hids, id)
	}
	sort.Slice(hids, func(i, j int) bool { return hids[i] < hids[j] })
	for _, id := range hids {
		jh := st.Handles[id]
		n := f.byID[jh.Node]
		if n == nil || n == f.root {
			if f.journal != nil {
				f.journal.ReleaseHandle(id)
			}
			continue
		}
		h := &fuseHandle{
			node:  n,
			flags: fuse.OpenFlags(jh.Flags) &^ (fuse.OpenTruncate | fuse.OpenCreate | fuse.OpenExclusive),
		}
		out.Handles = append(out.Handles, fusefs.HandleEntry{ID: id, Handle: h})
	}

	if f.journal != nil {
		f.checkJournalLocked()
	}
	return out
}

// FinishRestoredWrites uploads any dirty cache files recorded in the journal
// before a server restart to the corresponding account's Google Drive.
func (f *FuseFS) FinishRestoredWrites(ctx context.Context) {
	f.jmu.Lock()
	pending := f.restoredWrites
	f.restoredWrites = nil
	f.jmu.Unlock()

	for _, w := range pending {
		acc, relPath, ok := f.resolveAccountPath(w.node.currentPath())
		if !ok || acc.Engine == nil {
			f.recordDirtyCache(w.node, nil)
			continue
		}
		info, err := os.Stat(w.dc.Path)
		if err != nil {
			f.recordDirtyCache(w.node, nil)
			continue
		}
		var res *cache.Resource
		if w.dc.RemoteID != "" {
			res = acc.Engine.store.SelectFirstByRemoteID(w.dc.RemoteID)
		}
		if res == nil {
			res, _ = acc.Engine.GetResource(ctx, relPath)
		}
		if res == nil {
			glog.Warningf("%s: cannot upload restored dirty write for %q: resource not found", DaemonName, w.node.currentPath())
			f.recordDirtyCache(w.node, nil)
			continue
		}
		_ = acc.Engine.store.UpdateResourceStateAndSize(res.ID, cache.StateToUpload, info.Size())
		if err := acc.Engine.UploadIfDirty(ctx, res.ID); err != nil {
			glog.Errorf("%s: writing back restored file %q: %v", DaemonName, w.node.currentPath(), err)
			continue
		}
		f.recordDirtyCache(w.node, nil)
	}
}

func (f *FuseFS) getOrCreateNode(fullPath string, mode os.FileMode, res *cache.Resource) *fuseNode {
	fullPath = cleanMountPath(fullPath)
	f.mu.Lock()
	defer f.mu.Unlock()
	if fullPath == "/" {
		return f.root
	}
	if existing := f.nodeMap[fullPath]; existing != nil {
		if res != nil && res.RemoteID != "" {
			existing.setRemoteID(res.RemoteID)
		}
		return existing
	}
	remoteID := ""
	if res != nil {
		remoteID = res.RemoteID
	}
	n := &fuseNode{
		fs:        f,
		inode:     inodeFor(fullPath, res),
		path:      fullPath,
		remoteID:  remoteID,
		mode:      mode,
		mapped:    true,
		jpath:     fullPath,
		jremoteID: remoteID,
		jmode:     uint32(mode),
		jmapped:   true,
	}
	f.nodeMap[fullPath] = n
	return n
}

func fileModeForAccount(eng *Engine, relPath string, res *cache.Resource) os.FileMode {
	if relPath == TrashDirPath || relPath == SharedDirPath {
		return os.ModeDir | 0o555
	}
	if relPath == "/" || relPath == LostAndFoundDirPath {
		if eng == nil {
			return os.ModeDir | 0o555
		}
		return os.ModeDir | os.FileMode(0o777&^eng.cfg.Umask)
	}
	if res == nil || eng == nil {
		return 0o444
	}
	if res.IsFolder() {
		perm := os.FileMode(0o777 &^ eng.cfg.Umask)
		if res.HasFileModeBits {
			perm = os.FileMode(res.FileModeBits & 0o7777)
		}
		if eng.cfg.ReadOnly || res.Trashed || (res.HasCanEdit && !res.CanEdit) {
			perm &^= 0o222
		}
		return os.ModeDir | perm
	}
	if res.IsSymlink() || res.IsShortcut() {
		return os.ModeSymlink | 0o777
	}
	perm := os.FileMode(0o666 &^ eng.cfg.Umask)
	if res.HasFileModeBits {
		perm = os.FileMode(res.FileModeBits & 0o7777)
	}
	if !eng.CanWrite(res) {
		perm &^= 0o222
	}
	return perm
}

func inodeFor(fullPath string, res *cache.Resource) uint64 {
	if fullPath == "/" {
		return 1
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(fullPath))
	if res != nil && res.RemoteID != "" {
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(res.RemoteID))
	}
	v := h.Sum64()
	if v <= 1 {
		v += 2
	}
	return v
}

// --- fuseNode ---

type fuseNode struct {
	fs *FuseFS

	mu       sync.Mutex
	inode    uint64
	path     string
	remoteID string
	mode     os.FileMode
	mapped   bool

	// Journal-shadow fields protected by fs.jmu.
	kernelID  fuse.NodeID
	jpath     string
	jremoteID string
	jmode     uint32
	jmapped   bool
	jcache    *journal.DirtyCacheRecord
}

func (n *fuseNode) currentPath() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.path
}

func (n *fuseNode) isMapped() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.mapped
}

func (n *fuseNode) setRemoteID(id string) {
	n.mu.Lock()
	n.remoteID = id
	n.mu.Unlock()
	n.fs.jmu.Lock()
	n.jremoteID = id
	n.fs.jmu.Unlock()
}

var (
	_ fusefs.Node               = (*fuseNode)(nil)
	_ fusefs.NodeStringLookuper = (*fuseNode)(nil)
	_ fusefs.NodeCreater        = (*fuseNode)(nil)
	_ fusefs.NodeMkdirer        = (*fuseNode)(nil)
	_ fusefs.NodeRemover        = (*fuseNode)(nil)
	_ fusefs.NodeRenamer        = (*fuseNode)(nil)
	_ fusefs.NodeSymlinker      = (*fuseNode)(nil)
	_ fusefs.NodeReadlinker     = (*fuseNode)(nil)
	_ fusefs.NodeSetattrer      = (*fuseNode)(nil)
	_ fusefs.NodeOpener         = (*fuseNode)(nil)
	_ fusefs.NodeGetxattrer     = (*fuseNode)(nil)
	_ fusefs.NodeListxattrer    = (*fuseNode)(nil)
	_ fusefs.NodeSetxattrer     = (*fuseNode)(nil)
	_ fusefs.NodeRemovexattrer  = (*fuseNode)(nil)
	_ fusefs.HandleReadDirAller = (*fuseNode)(nil)
)

func (n *fuseNode) Attr(ctx context.Context, a *fuse.Attr) error {
	if !n.isMapped() {
		return syscall.ENOENT
	}
	p := n.currentPath()
	now := time.Now()
	a.Inode = n.inode
	a.Uid = n.fs.uid
	a.Gid = n.fs.gid
	a.BlockSize = 4096
	a.Nlink = 1

	// Synthetic mount root and .status directory.
	if p == "/" || p == StatusDirPath {
		a.Valid = attrValidDuration
		a.Mode = os.ModeDir | 0o555
		a.Size = 4096
		a.Blocks = 8
		a.Atime, a.Mtime, a.Ctime = now, now, now
		return nil
	}

	// Synthetic read-only files: README.md, AGENTS.md, .status/*.
	if content, ok := n.fs.syntheticFileContent(p); ok {
		// Short validity so live status files reflect recent updates immediately.
		a.Valid = time.Second
		a.Mode = 0o444
		a.Size = uint64(len(content))
		a.Blocks = (a.Size + 511) / 512
		a.Atime, a.Mtime, a.Ctime = now, now, now
		return nil
	}

	acc, relPath, ok := n.fs.resolveAccountPath(p)
	if !ok {
		return syscall.ENOENT
	}
	if acc.Engine == nil {
		if relPath == "/" {
			a.Valid = time.Second
			a.Mode = os.ModeDir | 0o555
			a.Size = 4096
			a.Blocks = 8
			a.Atime, a.Mtime, a.Ctime = now, now, now
			return nil
		}
		return syscall.EIO
	}
	eng := acc.Engine
	a.Valid = attrValidDuration
	a.Uid = eng.uid
	a.Gid = eng.gid

	if eng.IsVirtualDir(relPath) {
		a.Mode = fileModeForAccount(eng, relPath, nil)
		a.Size = 4096
		a.Blocks = 8
		a.Atime, a.Mtime, a.Ctime = now, now, now
		return nil
	}

	res, err := eng.GetResource(ctx, relPath)
	if err != nil {
		return err
	}
	a.Mode = fileModeForAccount(eng, relPath, res)
	if res.HasUID {
		a.Uid = uint32(res.UID)
	}
	if res.HasGID {
		a.Gid = uint32(res.GID)
	}
	if res.IsFolder() {
		a.Size = 4096
	} else if res.IsSymlink() || res.IsShortcut() {
		if target, err := eng.Readlink(ctx, res); err == nil {
			a.Size = uint64(len(target))
		}
	} else if res.IsDocument() && eng.cfg.DownloadDocs {
		if _, sz, err := eng.EnsureDownloaded(ctx, res); err == nil {
			a.Size = uint64(sz)
		}
	} else if res.HasSize && res.Size >= 0 {
		a.Size = uint64(res.Size)
	}
	a.Blocks = (a.Size + 511) / 512

	mtime := timeFromSec(res.ModifiedTime, now)
	atime := timeFromSec(res.ViewedByMeTime, mtime)
	ctime := timeFromSec(res.CreatedTime, mtime)
	if res.State == cache.StateToUpload {
		if info, err := os.Stat(eng.store.ContentPath(res.RemoteID)); err == nil {
			mtime = info.ModTime()
			ctime = mtime
			a.Size = uint64(info.Size())
			a.Blocks = (a.Size + 511) / 512
		}
	}
	a.Atime, a.Mtime, a.Ctime = atime, mtime, ctime
	return nil
}

func (n *fuseNode) Lookup(ctx context.Context, name string) (fusefs.Node, error) {
	if !n.isMapped() {
		return nil, syscall.ENOENT
	}
	p := n.currentPath()

	// Memory-only fast path for supervisor liveness and lost-request probes.
	if p == "/" && name == n.fs.probeName {
		return nil, syscall.ENOENT
	}

	childPath := path.Join(p, name)

	// Mount root lookups: README.md, AGENTS.md, .status, and <account> dirs.
	if p == "/" {
		switch name {
		case RootReadmeName, RootAgentsName:
			return n.fs.getOrCreateNode(childPath, 0o444, nil), nil
		case StatusDirName:
			return n.fs.getOrCreateNode(childPath, os.ModeDir|0o555, nil), nil
		default:
			acc, ok := n.fs.accounts[name]
			if !ok {
				return nil, syscall.ENOENT
			}
			return n.fs.getOrCreateNode(childPath, fileModeForAccount(acc.Engine, "/", nil), nil), nil
		}
	}

	// .status/ directory lookups.
	if p == StatusDirPath {
		if _, ok := n.fs.syntheticFileContent(childPath); ok {
			return n.fs.getOrCreateNode(childPath, 0o444, nil), nil
		}
		return nil, syscall.ENOENT
	}

	// Account-backed lookups.
	acc, relPath, ok := n.fs.resolveAccountPath(childPath)
	if !ok {
		return nil, syscall.ENOENT
	}
	if acc.Engine == nil {
		return nil, syscall.EIO
	}
	if acc.Engine.IsVirtualDir(relPath) {
		return n.fs.getOrCreateNode(childPath, fileModeForAccount(acc.Engine, relPath, nil), nil), nil
	}
	res, err := acc.Engine.GetResource(ctx, relPath)
	if err != nil {
		return nil, err
	}
	return n.fs.getOrCreateNode(childPath, fileModeForAccount(acc.Engine, relPath, res), res), nil
}

func (n *fuseNode) ReadDirAll(ctx context.Context) ([]fuse.Dirent, error) {
	if !n.isMapped() {
		return nil, syscall.ENOENT
	}
	p := n.currentPath()

	// Mount root listing: .status, README.md, AGENTS.md, and each <account>/.
	if p == "/" {
		ents := []fuse.Dirent{
			{Inode: inodeFor(StatusDirPath, nil), Name: StatusDirName, Type: fuse.DT_Dir},
			{Inode: inodeFor(RootReadmePath, nil), Name: RootReadmeName, Type: fuse.DT_File},
			{Inode: inodeFor(RootAgentsPath, nil), Name: RootAgentsName, Type: fuse.DT_File},
		}
		for _, name := range n.fs.sortedAccountNames() {
			ents = append(ents, fuse.Dirent{
				Inode: inodeFor("/"+name, nil),
				Name:  name,
				Type:  fuse.DT_Dir,
			})
		}
		return ents, nil
	}

	// .status/ listing: daemon, accounts, and one file per account.
	if p == StatusDirPath {
		ents := []fuse.Dirent{
			{Inode: inodeFor(StatusDirPath+"/daemon", nil), Name: "daemon", Type: fuse.DT_File},
			{Inode: inodeFor(StatusDirPath+"/accounts", nil), Name: "accounts", Type: fuse.DT_File},
		}
		for _, name := range n.fs.sortedAccountNames() {
			ents = append(ents, fuse.Dirent{
				Inode: inodeFor(StatusDirPath+"/"+name, nil),
				Name:  name,
				Type:  fuse.DT_File,
			})
		}
		return ents, nil
	}

	acc, relPath, ok := n.fs.resolveAccountPath(p)
	if !ok {
		return nil, syscall.ENOENT
	}
	if acc.Engine == nil {
		return nil, syscall.EIO
	}
	eng := acc.Engine
	children, err := eng.ReadDir(ctx, relPath)
	if err != nil {
		return nil, err
	}
	var ents []fuse.Dirent
	if relPath == "/" {
		if !eng.cfg.DisableTrash {
			ents = append(ents, fuse.Dirent{Inode: inodeFor(path.Join(p, TrashDirName), nil), Name: TrashDirName, Type: fuse.DT_Dir})
		}
		ents = append(ents, fuse.Dirent{Inode: inodeFor(path.Join(p, SharedDirName), nil), Name: SharedDirName, Type: fuse.DT_Dir})
		if eng.cfg.LostAndFound {
			ents = append(ents, fuse.Dirent{Inode: inodeFor(path.Join(p, LostAndFoundDirName), nil), Name: LostAndFoundDirName, Type: fuse.DT_Dir})
		}
	}
	for _, r := range children {
		name := path.Base(r.Path)
		dt := fuse.DT_File
		switch {
		case r.IsFolder():
			dt = fuse.DT_Dir
		case r.IsSymlink() || r.IsShortcut():
			dt = fuse.DT_Link
		}
		ents = append(ents, fuse.Dirent{
			Inode: inodeFor(path.Join(p, name), r),
			Name:  name,
			Type:  dt,
		})
	}
	return ents, nil
}

func (n *fuseNode) Create(ctx context.Context, req *fuse.CreateRequest, resp *fuse.CreateResponse) (fusefs.Node, fusefs.Handle, error) {
	if !n.isMapped() {
		return nil, nil, syscall.ENOENT
	}
	p := n.currentPath()
	acc, relParent, ok := n.fs.resolveAccountPath(p)
	if !ok {
		return nil, nil, syscall.EACCES
	}
	if acc.Engine == nil {
		return nil, nil, syscall.EIO
	}
	res, err := acc.Engine.CreateNode(ctx, relParent, req.Name, req.Mode, false)
	if err != nil {
		return nil, nil, err
	}
	childFull := path.Join(p, req.Name)
	childRel := path.Join(relParent, req.Name)
	child := n.fs.getOrCreateNode(childFull, fileModeForAccount(acc.Engine, childRel, res), res)
	h := &fuseHandle{node: child, flags: req.Flags}
	resp.Attr.Valid = attrValidDuration
	_ = child.Attr(ctx, &resp.Attr)
	return child, h, nil
}

func (n *fuseNode) Mkdir(ctx context.Context, req *fuse.MkdirRequest) (fusefs.Node, error) {
	if !n.isMapped() {
		return nil, syscall.ENOENT
	}
	p := n.currentPath()
	acc, relParent, ok := n.fs.resolveAccountPath(p)
	if !ok {
		return nil, syscall.EACCES
	}
	if acc.Engine == nil {
		return nil, syscall.EIO
	}
	res, err := acc.Engine.CreateNode(ctx, relParent, req.Name, req.Mode, true)
	if err != nil {
		return nil, err
	}
	childFull := path.Join(p, req.Name)
	childRel := path.Join(relParent, req.Name)
	return n.fs.getOrCreateNode(childFull, fileModeForAccount(acc.Engine, childRel, res), res), nil
}

func (n *fuseNode) Remove(ctx context.Context, req *fuse.RemoveRequest) error {
	if !n.isMapped() {
		return syscall.ENOENT
	}
	childFull := path.Join(n.currentPath(), req.Name)
	acc, relChild, ok := n.fs.resolveAccountPath(childFull)
	if !ok || relChild == "/" {
		return syscall.EACCES
	}
	if acc.Engine == nil {
		return syscall.EIO
	}
	if err := acc.Engine.Remove(ctx, relChild, req.Dir); err != nil {
		return err
	}
	n.fs.mu.Lock()
	if victim := n.fs.nodeMap[childFull]; victim != nil {
		delete(n.fs.nodeMap, childFull)
		victim.mu.Lock()
		victim.mapped = false
		victim.mu.Unlock()
		n.fs.recordMappedChange(victim, false)
		n.fs.recordDirtyCache(victim, nil)
	}
	n.fs.mu.Unlock()
	return nil
}

func (n *fuseNode) Rename(ctx context.Context, req *fuse.RenameRequest, newDir fusefs.Node) error {
	dstDir, ok := newDir.(*fuseNode)
	if !ok || !n.isMapped() || !dstDir.isMapped() {
		return syscall.EINVAL
	}
	oldFull := path.Join(n.currentPath(), req.OldName)
	newFull := path.Join(dstDir.currentPath(), req.NewName)
	oldAcc, oldRel, okOld := n.fs.resolveAccountPath(oldFull)
	newAcc, newRel, okNew := n.fs.resolveAccountPath(newFull)
	if !okOld || !okNew || oldRel == "/" || newRel == "/" {
		return syscall.EACCES
	}
	if oldAcc.Label != newAcc.Label {
		return syscall.EXDEV
	}
	if oldAcc.Engine == nil {
		return syscall.EIO
	}
	if err := oldAcc.Engine.Rename(ctx, oldRel, newRel); err != nil {
		return err
	}

	n.fs.mu.Lock()
	defer n.fs.mu.Unlock()
	if displaced := n.fs.nodeMap[newFull]; displaced != nil {
		delete(n.fs.nodeMap, newFull)
		displaced.mu.Lock()
		displaced.mapped = false
		displaced.mu.Unlock()
		n.fs.recordMappedChange(displaced, false)
		n.fs.recordDirtyCache(displaced, nil)
	}
	if moved := n.fs.nodeMap[oldFull]; moved != nil {
		delete(n.fs.nodeMap, oldFull)
		moved.mu.Lock()
		moved.path = newFull
		moved.mu.Unlock()
		n.fs.nodeMap[newFull] = moved
		n.fs.recordPathChange(moved, newFull)
	}
	return nil
}

func (n *fuseNode) Symlink(ctx context.Context, req *fuse.SymlinkRequest) (fusefs.Node, error) {
	if !n.isMapped() {
		return nil, syscall.ENOENT
	}
	p := n.currentPath()
	acc, relParent, ok := n.fs.resolveAccountPath(p)
	if !ok {
		return nil, syscall.EACCES
	}
	if acc.Engine == nil {
		return nil, syscall.EIO
	}
	res, err := acc.Engine.Symlink(ctx, relParent, req.NewName, req.Target)
	if err != nil {
		return nil, err
	}
	childFull := path.Join(p, req.NewName)
	childRel := path.Join(relParent, req.NewName)
	return n.fs.getOrCreateNode(childFull, fileModeForAccount(acc.Engine, childRel, res), res), nil
}

func (n *fuseNode) Readlink(ctx context.Context, _ *fuse.ReadlinkRequest) (string, error) {
	if !n.isMapped() {
		return "", syscall.ENOENT
	}
	acc, relPath, ok := n.fs.resolveAccountPath(n.currentPath())
	if !ok || acc.Engine == nil {
		return "", syscall.EINVAL
	}
	res, err := acc.Engine.GetResource(ctx, relPath)
	if err != nil {
		return "", err
	}
	return acc.Engine.Readlink(ctx, res)
}

func (n *fuseNode) Setattr(ctx context.Context, req *fuse.SetattrRequest, resp *fuse.SetattrResponse) error {
	if !n.isMapped() {
		return syscall.ENOENT
	}
	acc, relPath, ok := n.fs.resolveAccountPath(n.currentPath())
	if !ok || relPath == "/" {
		return syscall.EACCES
	}
	if acc.Engine == nil {
		return syscall.EIO
	}
	eng := acc.Engine
	res, err := eng.GetResource(ctx, relPath)
	if err != nil {
		return err
	}
	if req.Valid.Size() {
		if err := eng.TruncateFile(ctx, res, int64(req.Size)); err != nil {
			return err
		}
		n.fs.recordDirtyCache(n, &journal.DirtyCacheRecord{
			Seq:      res.Version,
			Path:     eng.store.ContentPath(res.RemoteID),
			RemoteID: res.RemoteID,
		})
	}
	if req.Valid.Mode() {
		if err := eng.Chmod(ctx, res, req.Mode); err != nil {
			return err
		}
	}
	if req.Valid.Uid() || req.Valid.Gid() {
		uid := int64(-1)
		gid := int64(-1)
		if req.Valid.Uid() {
			uid = int64(req.Uid)
		}
		if req.Valid.Gid() {
			gid = int64(req.Gid)
		}
		if err := eng.Chown(ctx, res, uid, gid); err != nil {
			return err
		}
	}
	if req.Valid.Mtime() || req.Valid.MtimeNow() {
		mt := req.Mtime
		if req.Valid.MtimeNow() {
			mt = time.Now()
		}
		if err := eng.Utimens(ctx, res, mt); err != nil {
			return err
		}
	}
	return n.Attr(ctx, &resp.Attr)
}

func (n *fuseNode) Open(ctx context.Context, req *fuse.OpenRequest, _ *fuse.OpenResponse) (fusefs.Handle, error) {
	if !n.isMapped() {
		return nil, syscall.ENOENT
	}
	if req.Dir {
		return n, nil
	}
	p := n.currentPath()
	// Synthetic read-only files (README.md, AGENTS.md, .status/*).
	if content, ok := n.fs.syntheticFileContent(p); ok {
		if !req.Flags.IsReadOnly() {
			return nil, syscall.EACCES
		}
		return &syntheticHandle{data: content}, nil
	}

	acc, relPath, ok := n.fs.resolveAccountPath(p)
	if !ok {
		return nil, syscall.ENOENT
	}
	if acc.Engine == nil {
		return nil, syscall.EIO
	}
	eng := acc.Engine
	res, err := eng.GetResource(ctx, relPath)
	if err != nil {
		return nil, err
	}
	if !req.Flags.IsReadOnly() && !eng.CanWrite(res) {
		return nil, syscall.EACCES
	}
	if req.Flags&fuse.OpenTruncate != 0 {
		if err := eng.TruncateFile(ctx, res, 0); err != nil {
			return nil, err
		}
	}
	n.setRemoteID(res.RemoteID)
	return &fuseHandle{node: n, flags: req.Flags}, nil
}

func (n *fuseNode) Getxattr(ctx context.Context, req *fuse.GetxattrRequest, resp *fuse.GetxattrResponse) error {
	if !n.isMapped() {
		return syscall.ENOENT
	}
	acc, relPath, ok := n.fs.resolveAccountPath(n.currentPath())
	if !ok || acc.Engine == nil {
		return syscall.ENODATA
	}
	res, err := acc.Engine.GetResource(ctx, relPath)
	if err != nil {
		return err
	}
	val, err := acc.Engine.Getxattr(res, req.Name)
	if err != nil {
		return err
	}
	resp.Xattr = val
	return nil
}

func (n *fuseNode) Listxattr(ctx context.Context, _ *fuse.ListxattrRequest, resp *fuse.ListxattrResponse) error {
	if !n.isMapped() {
		return syscall.ENOENT
	}
	acc, relPath, ok := n.fs.resolveAccountPath(n.currentPath())
	if !ok || acc.Engine == nil {
		return nil
	}
	res, err := acc.Engine.GetResource(ctx, relPath)
	if err != nil {
		return err
	}
	resp.Append(acc.Engine.Listxattr(res)...)
	return nil
}

func (n *fuseNode) Setxattr(ctx context.Context, req *fuse.SetxattrRequest) error {
	if !n.isMapped() {
		return syscall.ENOENT
	}
	acc, relPath, ok := n.fs.resolveAccountPath(n.currentPath())
	if !ok || relPath == "/" {
		return syscall.EACCES
	}
	if acc.Engine == nil {
		return syscall.EIO
	}
	res, err := acc.Engine.GetResource(ctx, relPath)
	if err != nil {
		return err
	}
	return acc.Engine.Setxattr(ctx, res, req.Name, req.Xattr, req.Flags)
}

func (n *fuseNode) Removexattr(ctx context.Context, req *fuse.RemovexattrRequest) error {
	if !n.isMapped() {
		return syscall.ENOENT
	}
	acc, relPath, ok := n.fs.resolveAccountPath(n.currentPath())
	if !ok || relPath == "/" {
		return syscall.EACCES
	}
	if acc.Engine == nil {
		return syscall.EIO
	}
	res, err := acc.Engine.GetResource(ctx, relPath)
	if err != nil {
		return err
	}
	return acc.Engine.Removexattr(ctx, res, req.Name)
}

// --- syntheticHandle (for README.md, AGENTS.md, .status/*) ---

type syntheticHandle struct {
	data []byte
}

var (
	_ fusefs.Handle       = (*syntheticHandle)(nil)
	_ fusefs.HandleReader = (*syntheticHandle)(nil)
)

func (h *syntheticHandle) Read(_ context.Context, req *fuse.ReadRequest, resp *fuse.ReadResponse) error {
	if req.Offset >= int64(len(h.data)) {
		resp.Data = nil
		return nil
	}
	end := req.Offset + int64(req.Size)
	if end > int64(len(h.data)) {
		end = int64(len(h.data))
	}
	resp.Data = h.data[req.Offset:end]
	return nil
}

// --- fuseHandle ---

type fuseHandle struct {
	node  *fuseNode
	flags fuse.OpenFlags
}

var (
	_ fusefs.Handle         = (*fuseHandle)(nil)
	_ fusefs.HandleReader   = (*fuseHandle)(nil)
	_ fusefs.HandleWriter   = (*fuseHandle)(nil)
	_ fusefs.HandleFlusher  = (*fuseHandle)(nil)
	_ fusefs.HandleReleaser = (*fuseHandle)(nil)
)

func (h *fuseHandle) Read(ctx context.Context, req *fuse.ReadRequest, resp *fuse.ReadResponse) error {
	if !h.node.isMapped() {
		return syscall.ENOENT
	}
	acc, relPath, ok := h.node.fs.resolveAccountPath(h.node.currentPath())
	if !ok {
		return syscall.ENOENT
	}
	if acc.Engine == nil {
		return syscall.EIO
	}
	res, err := acc.Engine.GetResource(ctx, relPath)
	if err != nil {
		return err
	}
	buf := make([]byte, req.Size)
	n, err := acc.Engine.ReadFile(ctx, res, buf, req.Offset)
	if err != nil {
		return err
	}
	resp.Data = buf[:n]
	return nil
}

func (h *fuseHandle) Write(ctx context.Context, req *fuse.WriteRequest, resp *fuse.WriteResponse) error {
	if !h.node.isMapped() {
		return syscall.ENOENT
	}
	acc, relPath, ok := h.node.fs.resolveAccountPath(h.node.currentPath())
	if !ok {
		return syscall.ENOENT
	}
	if acc.Engine == nil {
		return syscall.EIO
	}
	res, err := acc.Engine.GetResource(ctx, relPath)
	if err != nil {
		return err
	}
	n, err := acc.Engine.WriteFile(ctx, res, req.Data, req.Offset)
	if err != nil {
		return err
	}
	h.node.setRemoteID(res.RemoteID)
	h.node.fs.recordDirtyCache(h.node, &journal.DirtyCacheRecord{
		Seq:      res.Version,
		Path:     acc.Engine.store.ContentPath(res.RemoteID),
		RemoteID: res.RemoteID,
	})
	resp.Size = n
	return nil
}

func (h *fuseHandle) Flush(ctx context.Context, _ *fuse.FlushRequest) error {
	return h.syncDirty(ctx)
}

func (h *fuseHandle) Release(ctx context.Context, _ *fuse.ReleaseRequest) error {
	return h.syncDirty(ctx)
}

func (h *fuseHandle) syncDirty(ctx context.Context) error {
	if !h.node.isMapped() {
		return nil
	}
	acc, relPath, ok := h.node.fs.resolveAccountPath(h.node.currentPath())
	if !ok || acc.Engine == nil {
		return nil
	}
	res, err := acc.Engine.GetResource(ctx, relPath)
	if err != nil {
		return nil
	}
	if err := acc.Engine.UploadIfDirty(ctx, res.ID); err != nil {
		return err
	}
	h.node.fs.recordDirtyCache(h.node, nil)
	return nil
}

func timeFromSec(sec float64, fallback time.Time) time.Time {
	if sec <= 0 {
		return fallback
	}
	return time.Unix(0, int64(sec*1e9))
}
