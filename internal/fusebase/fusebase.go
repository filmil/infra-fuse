// SPDX-License-Identifier: Apache-2.0

// Package fusebase provides a shared fortified FUSE mount shell for multi-target
// daemons (cloud-fuse, dropbox-fuse, and webdav-fuse). It owns the synthetic
// root layout (.status/, README.md, AGENTS.md), node and handle tables,
// pkg/journal crash recovery, and FUSE method dispatch onto per-target Engines.
package fusebase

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
	// RootAgentsPath is the mount-root path of the synthetic agent instructions file.
	RootAgentsPath = "/AGENTS.md"

	attrValidDuration = 5 * time.Second
)

// Engine is the per-target backend interface served beneath /<target>/.
type Engine interface {
	// ReadOnly reports whether writes and mutations are disallowed on this target.
	ReadOnly() bool
	// GetAttr returns cached or fetched metadata for relPath.
	GetAttr(ctx context.Context, relPath string) (*cache.Resource, error)
	// ReadDir lists directory entries under relPath.
	ReadDir(ctx context.Context, relPath string) ([]*cache.Resource, error)
	// ReadFile reads up to size bytes from relPath starting at offset.
	ReadFile(ctx context.Context, relPath string, offset int64, size int) ([]byte, error)
	// WriteFile writes data at offset into the local cache file and returns
	// bytes written and the local dirty cache path.
	WriteFile(ctx context.Context, relPath string, offset int64, data []byte) (int, string, error)
	// FlushFile uploads any dirty local cache changes for relPath.
	FlushFile(ctx context.Context, relPath string) error
	// UploadLocalFile uploads a restored dirty cache file at localPath to relPath.
	UploadLocalFile(ctx context.Context, relPath, localPath string) error
	// CreateFile creates an empty file at relPath.
	CreateFile(ctx context.Context, relPath string) (*cache.Resource, error)
	// Truncate resizes relPath to size bytes.
	Truncate(ctx context.Context, relPath string, size int64) error
	// Mkdir creates a directory at relPath.
	Mkdir(ctx context.Context, relPath string) (*cache.Resource, error)
	// RemoveEntry deletes the file or directory at relPath.
	RemoveEntry(ctx context.Context, relPath string, isDir bool) error
	// Rename moves oldRel to newRel within the same target.
	Rename(ctx context.Context, oldRel, newRel string) error
}

// Options configures a shared multi-target FUSE filesystem.
type Options struct {
	// DaemonName identifies the daemon in logs and supervisor probe names.
	DaemonName string
	// StatusPluralName is the summary filename inside .status/ (e.g. "profiles", "accounts", "mounts").
	StatusPluralName string
	// TargetRootRO forces the target's top-level directory (/<target>/) to mode 0555.
	TargetRootRO bool
	// Targets maps target directory names to their Engine (nil for errored targets).
	Targets map[string]Engine
	// StartedAt records when the daemon started serving (defaults to time.Now()).
	StartedAt time.Time
	// UID and GID own all synthetic and served entries (default to current process UID/GID).
	UID uint32
	GID uint32

	// RenderRootReadme renders /README.md.
	RenderRootReadme func() []byte
	// RenderRootAgents renders /AGENTS.md.
	RenderRootAgents func() []byte
	// RenderDaemonStatus renders /.status/daemon.
	RenderDaemonStatus func() []byte
	// RenderPluralStatus renders /.status/<StatusPluralName>.
	RenderPluralStatus func() []byte
	// RenderTargetDetail renders /.status/<target>.
	RenderTargetDetail func(name string) ([]byte, bool)
}

// FS serves a fortified multi-target FUSE filesystem with synthetic status files
// and journal-backed crash recovery.
type FS struct {
	opts      Options
	probeName string
	startedAt time.Time
	uid       uint32
	gid       uint32

	// Lock order: fusefs.Server.meta -> mu -> jmu.
	mu      sync.Mutex
	root    *Node
	nodeMap map[string]*Node

	jmu            sync.Mutex
	journal        *journal.Journal
	byID           map[fuse.NodeID]*Node
	restoredWrites []*restoredWrite
}

type restoredWrite struct {
	nodeID fuse.NodeID
	dc     journal.DirtyCacheRecord
}

var (
	_ fusefs.FS            = (*FS)(nil)
	_ fusefs.FSStatfser    = (*FS)(nil)
	_ fusefs.TableObserver = (*FS)(nil)
)

// New constructs a shared multi-target FUSE filesystem from opts.
func New(opts Options) *FS {
	uid := opts.UID
	gid := opts.GID
	if uid == 0 && gid == 0 {
		uid = uint32(os.Getuid())
		gid = uint32(os.Getgid())
	}
	startedAt := opts.StartedAt
	if startedAt.IsZero() {
		startedAt = time.Now()
	}
	f := &FS{
		opts:      opts,
		probeName: supervise.ProbeName(opts.DaemonName),
		startedAt: startedAt,
		uid:       uid,
		gid:       gid,
		nodeMap:   make(map[string]*Node),
		byID:      make(map[fuse.NodeID]*Node),
	}
	f.root = &Node{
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

func (f *FS) sortedTargetNames() []string {
	names := make([]string, 0, len(f.opts.Targets))
	for name := range f.opts.Targets {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Serve mounts f onto conn, restoring node/handle tables when restored is non-nil.
func (f *FS) Serve(conn *fuse.Conn, j *journal.Journal, restored *journal.State, adopted bool) (<-chan error, error) {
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
			f.opts.DaemonName, len(tableState.Nodes), len(tableState.Handles))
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
func (f *FS) Root() (fusefs.Node, error) { return f.root, nil }

// Statfs implements fusefs.FSStatfser without blocking on network I/O.
func (f *FS) Statfs(_ context.Context, _ *fuse.StatfsRequest, resp *fuse.StatfsResponse) error {
	const bsize uint32 = 4096
	const fallback = uint64(1<<50) / uint64(bsize)
	resp.Blocks = fallback
	resp.Bfree = fallback
	resp.Bavail = fallback
	resp.Bsize = bsize
	resp.Namelen = 256
	resp.Frsize = bsize
	return nil
}

// FinishRestoredWrites uploads any dirty local cache files persisted before restart.
func (f *FS) FinishRestoredWrites(ctx context.Context) {
	f.jmu.Lock()
	pending := f.restoredWrites
	f.restoredWrites = nil
	f.jmu.Unlock()

	for _, rw := range pending {
		target, rel := splitTargetPath(rw.dc.RemoteID)
		eng := f.opts.Targets[target]
		if eng == nil {
			continue
		}
		if err := eng.UploadLocalFile(ctx, rel, rw.dc.Path); err != nil {
			glog.Errorf("%s: flushing restored dirty cache %s: %v", f.opts.DaemonName, rw.dc.RemoteID, err)
			continue
		}
		f.jmu.Lock()
		if f.journal != nil {
			f.journal.DropDirtyCache(rw.nodeID)
		}
		f.jmu.Unlock()
	}
}

func (f *FS) restore(st journal.State) fusefs.State {
	out := fusefs.State{NodeGeneration: st.MaxGen}
	nodesByID := make(map[fuse.NodeID]*Node, len(st.Nodes))
	f.mu.Lock()
	defer f.mu.Unlock()

	for id, rec := range st.Nodes {
		if id == 1 {
			nodesByID[1] = f.root
			out.Nodes = append(out.Nodes, fusefs.NodeEntry{
				ID: 1, Node: f.root, Inode: 1, Generation: rec.Gen, Refs: rec.Refs,
			})
			continue
		}
		target, rel := splitTargetPath(rec.Path)
		n := &Node{
			fs:       f,
			inode:    rec.Inode,
			path:     rec.Path,
			target:   target,
			relPath:  rel,
			mode:     os.FileMode(rec.Mode),
			mapped:   rec.Mapped,
			kernelID: id,
			jpath:    rec.Path,
			jmode:    rec.Mode,
			jmapped:  rec.Mapped,
		}
		if n.inode == 0 {
			n.inode = pathInode(rec.Path)
		}
		f.nodeMap[rec.Path] = n
		nodesByID[id] = n
		out.Nodes = append(out.Nodes, fusefs.NodeEntry{
			ID: id, Node: n, Inode: n.inode, Generation: rec.Gen, Refs: rec.Refs,
		})
	}
	f.jmu.Lock()
	for id, n := range nodesByID {
		f.byID[id] = n
	}
	for id, dc := range st.DirtyCaches {
		if _, ok := nodesByID[id]; ok {
			f.restoredWrites = append(f.restoredWrites, &restoredWrite{nodeID: id, dc: dc})
		}
	}
	f.jmu.Unlock()

	for id, hrec := range st.Handles {
		n, ok := nodesByID[hrec.Node]
		if !ok {
			continue
		}
		h := &Handle{fs: f, node: n, flags: fuse.OpenFlags(hrec.Flags)}
		out.Handles = append(out.Handles, fusefs.HandleEntry{ID: id, Handle: h})
	}
	return out
}

// NodeSaved implements fusefs.TableObserver.
func (f *FS) NodeSaved(e fusefs.NodeEntry) {
	n, ok := e.Node.(*Node)
	if !ok {
		return
	}
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if old := f.byID[e.ID]; old != nil && old != n {
		old.kernelID = 0
	}
	n.kernelID = e.ID
	f.byID[e.ID] = n
	if f.journal != nil {
		f.journal.PutNode(e.ID, journal.NodeRecord{
			Inode:  e.Inode,
			Gen:    e.Generation,
			Refs:   e.Refs,
			Path:   n.jpath,
			Mode:   n.jmode,
			Mapped: n.jmapped,
		})
	}
}

// NodeRemoved implements fusefs.TableObserver.
func (f *FS) NodeRemoved(id fuse.NodeID) {
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if n := f.byID[id]; n != nil {
		n.kernelID = 0
		delete(f.byID, id)
	}
	if f.journal != nil {
		f.journal.ForgetNode(id)
	}
}

// HandleSaved implements fusefs.TableObserver.
func (f *FS) HandleSaved(e fusefs.HandleEntry) {
	h, ok := e.Handle.(*Handle)
	if !ok || h.node == nil {
		return
	}
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if f.journal != nil {
		f.journal.PutHandle(e.ID, journal.HandleRecord{
			Node:  h.node.kernelID,
			Flags: uint32(h.flags),
		})
	}
}

// HandleRemoved implements fusefs.TableObserver.
func (f *FS) HandleRemoved(id fuse.HandleID) {
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if f.journal != nil {
		if _, ok := f.journal.LiveHandle(id); ok {
			f.journal.ReleaseHandle(id)
		}
	}
}

func (f *FS) getOrCreateNode(fullPath, target, rel string, mode os.FileMode) *Node {
	f.mu.Lock()
	defer f.mu.Unlock()
	if existing, ok := f.nodeMap[fullPath]; ok {
		existing.mode = mode
		f.jmu.Lock()
		existing.jmode = uint32(mode)
		f.jmu.Unlock()
		return existing
	}
	n := &Node{
		fs:      f,
		inode:   pathInode(fullPath),
		path:    fullPath,
		target:  target,
		relPath: rel,
		mode:    mode,
		mapped:  true,
		jpath:   fullPath,
		jmode:   uint32(mode),
		jmapped: true,
	}
	f.nodeMap[fullPath] = n
	return n
}

func (f *FS) removeNode(fullPath string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.nodeMap, fullPath)
}

func (f *FS) moveNode(oldPath, newPath, target, newRel string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n, ok := f.nodeMap[oldPath]; ok {
		delete(f.nodeMap, oldPath)
		n.path = newPath
		n.target = target
		n.relPath = newRel
		f.nodeMap[newPath] = n
		f.jmu.Lock()
		n.jpath = newPath
		if f.journal != nil && n.kernelID != 0 {
			f.journal.SetPath(n.kernelID, newPath)
		}
		f.jmu.Unlock()
	}
}

// Node represents a directory or file node in a shared multi-target FUSE mount.
type Node struct {
	fs      *FS
	inode   uint64
	path    string
	target  string
	relPath string
	mode    os.FileMode
	mapped  bool

	// Guarded by fs.jmu.
	kernelID fuse.NodeID
	jpath    string
	jmode    uint32
	jmapped  bool
}

var (
	_ fusefs.Node               = (*Node)(nil)
	_ fusefs.NodeStringLookuper = (*Node)(nil)
	_ fusefs.HandleReadDirAller = (*Node)(nil)
	_ fusefs.NodeOpener         = (*Node)(nil)
	_ fusefs.NodeCreater        = (*Node)(nil)
	_ fusefs.NodeMkdirer        = (*Node)(nil)
	_ fusefs.NodeRemover        = (*Node)(nil)
	_ fusefs.NodeRenamer        = (*Node)(nil)
	_ fusefs.NodeSetattrer      = (*Node)(nil)
)

func (n *Node) isRoot() bool { return n.path == "/" }

func (n *Node) syntheticContent() ([]byte, bool) {
	switch n.path {
	case RootReadmePath:
		if n.fs.opts.RenderRootReadme != nil {
			return n.fs.opts.RenderRootReadme(), true
		}
	case RootAgentsPath:
		if n.fs.opts.RenderRootAgents != nil {
			return n.fs.opts.RenderRootAgents(), true
		}
	case StatusDirPath + "/daemon":
		if n.fs.opts.RenderDaemonStatus != nil {
			return n.fs.opts.RenderDaemonStatus(), true
		}
	case StatusDirPath + "/" + n.fs.opts.StatusPluralName:
		if n.fs.opts.RenderPluralStatus != nil {
			return n.fs.opts.RenderPluralStatus(), true
		}
	}
	if strings.HasPrefix(n.path, StatusDirPath+"/") && n.fs.opts.RenderTargetDetail != nil {
		name := strings.TrimPrefix(n.path, StatusDirPath+"/")
		if !strings.Contains(name, "/") {
			return n.fs.opts.RenderTargetDetail(name)
		}
	}
	return nil, false
}

// Attr implements fusefs.Node.
func (n *Node) Attr(ctx context.Context, a *fuse.Attr) error {
	now := time.Now()
	a.Inode = n.inode
	a.Uid = n.fs.uid
	a.Gid = n.fs.gid
	a.Valid = attrValidDuration

	if n.isRoot() {
		a.Mode = os.ModeDir | 0o555
		a.Nlink = 2 + uint32(len(n.fs.opts.Targets)) + 1
		a.Mtime = n.fs.startedAt
		a.Ctime = n.fs.startedAt
		a.Atime = now
		return nil
	}
	if n.path == StatusDirPath {
		a.Mode = os.ModeDir | 0o555
		a.Nlink = 2
		a.Mtime = n.fs.startedAt
		a.Ctime = n.fs.startedAt
		a.Atime = now
		return nil
	}
	if data, ok := n.syntheticContent(); ok {
		a.Mode = 0o444
		a.Nlink = 1
		a.Size = uint64(len(data))
		a.Valid = 0
		a.Mtime = now
		a.Ctime = n.fs.startedAt
		a.Atime = now
		return nil
	}
	if !n.mapped {
		a.Mode = n.mode
		a.Nlink = 1
		a.Mtime = now
		a.Ctime = now
		a.Atime = now
		return nil
	}

	eng := n.fs.opts.Targets[n.target]
	if eng == nil {
		if n.relPath == "/" {
			a.Mode = os.ModeDir | 0o555
			a.Nlink = 2
			return nil
		}
		return syscall.EIO
	}
	res, err := eng.GetAttr(ctx, n.relPath)
	if err != nil {
		return err
	}
	if res.IsFolder() {
		if eng.ReadOnly() || (n.fs.opts.TargetRootRO && n.relPath == "/") {
			a.Mode = os.ModeDir | 0o555
		} else {
			a.Mode = os.ModeDir | 0o755
		}
		a.Nlink = 2
	} else {
		if eng.ReadOnly() {
			a.Mode = 0o444
		} else {
			a.Mode = 0o644
		}
		a.Nlink = 1
		if res.Size > 0 {
			a.Size = uint64(res.Size)
		}
	}
	if res.LastUpdate > 0 {
		t := time.Unix(int64(res.LastUpdate), 0)
		a.Mtime = t
		a.Ctime = t
		a.Atime = t
	} else {
		a.Mtime = n.fs.startedAt
		a.Ctime = n.fs.startedAt
		a.Atime = now
	}
	return nil
}

// Lookup implements fusefs.NodeStringLookuper.
func (n *Node) Lookup(ctx context.Context, name string) (fusefs.Node, error) {
	if n.isRoot() {
		if name == n.fs.probeName {
			return nil, syscall.ENOENT
		}
		switch name {
		case StatusDirName:
			return n.fs.getOrCreateNode(StatusDirPath, "", "", os.ModeDir|0o555), nil
		case RootReadmeName:
			return n.fs.getOrCreateNode(RootReadmePath, "", "", 0o444), nil
		case RootAgentsName:
			return n.fs.getOrCreateNode(RootAgentsPath, "", "", 0o444), nil
		}
		if _, ok := n.fs.opts.Targets[name]; ok {
			mode := os.ModeDir | 0o755
			if n.fs.opts.TargetRootRO {
				mode = os.ModeDir | 0o555
			}
			return n.fs.getOrCreateNode("/"+name, name, "/", mode), nil
		}
		return nil, syscall.ENOENT
	}
	if n.path == StatusDirPath {
		if name == "daemon" || name == n.fs.opts.StatusPluralName {
			return n.fs.getOrCreateNode(StatusDirPath+"/"+name, "", "", 0o444), nil
		}
		if _, ok := n.fs.opts.Targets[name]; ok {
			return n.fs.getOrCreateNode(StatusDirPath+"/"+name, "", "", 0o444), nil
		}
		return nil, syscall.ENOENT
	}

	eng := n.fs.opts.Targets[n.target]
	if eng == nil {
		return nil, syscall.EIO
	}
	childRel := path.Join(n.relPath, name)
	res, err := eng.GetAttr(ctx, childRel)
	if err != nil {
		return nil, err
	}
	mode := os.FileMode(0o644)
	if res.IsFolder() {
		mode = os.ModeDir | 0o755
	}
	return n.fs.getOrCreateNode("/"+n.target+childRel, n.target, childRel, mode), nil
}

// ReadDirAll implements fusefs.HandleReadDirAller.
func (n *Node) ReadDirAll(ctx context.Context) ([]fuse.Dirent, error) {
	if n.isRoot() {
		entries := []fuse.Dirent{
			{Inode: pathInode(StatusDirPath), Type: fuse.DT_Dir, Name: StatusDirName},
			{Inode: pathInode(RootReadmePath), Type: fuse.DT_File, Name: RootReadmeName},
			{Inode: pathInode(RootAgentsPath), Type: fuse.DT_File, Name: RootAgentsName},
		}
		for _, t := range n.fs.sortedTargetNames() {
			entries = append(entries, fuse.Dirent{Inode: pathInode("/" + t), Type: fuse.DT_Dir, Name: t})
		}
		return entries, nil
	}
	if n.path == StatusDirPath {
		entries := []fuse.Dirent{
			{Inode: pathInode(StatusDirPath + "/daemon"), Type: fuse.DT_File, Name: "daemon"},
			{Inode: pathInode(StatusDirPath + "/" + n.fs.opts.StatusPluralName), Type: fuse.DT_File, Name: n.fs.opts.StatusPluralName},
		}
		for _, t := range n.fs.sortedTargetNames() {
			entries = append(entries, fuse.Dirent{Inode: pathInode(StatusDirPath + "/" + t), Type: fuse.DT_File, Name: t})
		}
		return entries, nil
	}

	eng := n.fs.opts.Targets[n.target]
	if eng == nil {
		return nil, syscall.EIO
	}
	children, err := eng.ReadDir(ctx, n.relPath)
	if err != nil {
		return nil, err
	}
	sort.Slice(children, func(i, j int) bool { return children[i].Name < children[j].Name })
	entries := make([]fuse.Dirent, 0, len(children))
	for _, c := range children {
		dt := fuse.DT_File
		if c.IsFolder() {
			dt = fuse.DT_Dir
		}
		entries = append(entries, fuse.Dirent{
			Inode: pathInode("/" + n.target + c.Path),
			Type:  dt,
			Name:  c.Name,
		})
	}
	return entries, nil
}

// Open implements fusefs.NodeOpener.
func (n *Node) Open(_ context.Context, req *fuse.OpenRequest, resp *fuse.OpenResponse) (fusefs.Handle, error) {
	if req.Dir {
		return n, nil
	}
	if _, ok := n.syntheticContent(); ok {
		if !req.Flags.IsReadOnly() {
			return nil, syscall.EROFS
		}
		resp.Flags |= fuse.OpenDirectIO
		return &Handle{fs: n.fs, node: n, flags: req.Flags}, nil
	}
	eng := n.fs.opts.Targets[n.target]
	if eng == nil {
		return nil, syscall.EIO
	}
	if eng.ReadOnly() && !req.Flags.IsReadOnly() {
		return nil, syscall.EROFS
	}
	return &Handle{fs: n.fs, node: n, flags: req.Flags}, nil
}

// Create implements fusefs.NodeCreater.
func (n *Node) Create(ctx context.Context, req *fuse.CreateRequest, _ *fuse.CreateResponse) (fusefs.Node, fusefs.Handle, error) {
	eng := n.fs.opts.Targets[n.target]
	if eng == nil {
		return nil, nil, syscall.EROFS
	}
	childRel := path.Join(n.relPath, req.Name)
	if _, err := eng.CreateFile(ctx, childRel); err != nil {
		return nil, nil, err
	}
	child := n.fs.getOrCreateNode("/"+n.target+childRel, n.target, childRel, 0o644)
	return child, &Handle{fs: n.fs, node: child, flags: req.Flags}, nil
}

// Mkdir implements fusefs.NodeMkdirer.
func (n *Node) Mkdir(ctx context.Context, req *fuse.MkdirRequest) (fusefs.Node, error) {
	eng := n.fs.opts.Targets[n.target]
	if eng == nil {
		return nil, syscall.EROFS
	}
	childRel := path.Join(n.relPath, req.Name)
	if _, err := eng.Mkdir(ctx, childRel); err != nil {
		return nil, err
	}
	return n.fs.getOrCreateNode("/"+n.target+childRel, n.target, childRel, os.ModeDir|0o755), nil
}

// Remove implements fusefs.NodeRemover.
func (n *Node) Remove(ctx context.Context, req *fuse.RemoveRequest) error {
	eng := n.fs.opts.Targets[n.target]
	if eng == nil {
		return syscall.EROFS
	}
	childRel := path.Join(n.relPath, req.Name)
	if err := eng.RemoveEntry(ctx, childRel, req.Dir); err != nil {
		return err
	}
	n.fs.removeNode("/" + n.target + childRel)
	return nil
}

// Rename implements fusefs.NodeRenamer.
func (n *Node) Rename(ctx context.Context, req *fuse.RenameRequest, newDir fusefs.Node) error {
	dst, ok := newDir.(*Node)
	if !ok || n.target == "" || n.target != dst.target {
		return syscall.EXDEV
	}
	eng := n.fs.opts.Targets[n.target]
	if eng == nil {
		return syscall.EROFS
	}
	oldRel := path.Join(n.relPath, req.OldName)
	newRel := path.Join(dst.relPath, req.NewName)
	if err := eng.Rename(ctx, oldRel, newRel); err != nil {
		return err
	}
	n.fs.moveNode("/"+n.target+oldRel, "/"+n.target+newRel, n.target, newRel)
	return nil
}

// Setattr implements fusefs.NodeSetattrer (handling truncate).
func (n *Node) Setattr(ctx context.Context, req *fuse.SetattrRequest, resp *fuse.SetattrResponse) error {
	eng := n.fs.opts.Targets[n.target]
	if eng == nil || eng.ReadOnly() {
		return syscall.EROFS
	}
	if req.Valid.Size() {
		if err := eng.Truncate(ctx, n.relPath, int64(req.Size)); err != nil {
			return err
		}
	}
	return n.Attr(ctx, &resp.Attr)
}

// Handle represents an open file handle on a shared multi-target FUSE mount.
type Handle struct {
	fs    *FS
	node  *Node
	flags fuse.OpenFlags

	mu    sync.Mutex
	dirty bool
}

var (
	_ fusefs.Handle         = (*Handle)(nil)
	_ fusefs.HandleReader   = (*Handle)(nil)
	_ fusefs.HandleWriter   = (*Handle)(nil)
	_ fusefs.HandleFlusher  = (*Handle)(nil)
	_ fusefs.HandleReleaser = (*Handle)(nil)
)

// Read implements fusefs.HandleReader.
func (h *Handle) Read(ctx context.Context, req *fuse.ReadRequest, resp *fuse.ReadResponse) error {
	if data, ok := h.node.syntheticContent(); ok {
		if req.Offset >= int64(len(data)) {
			resp.Data = nil
			return nil
		}
		end := req.Offset + int64(req.Size)
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		resp.Data = data[req.Offset:end]
		return nil
	}
	eng := h.fs.opts.Targets[h.node.target]
	if eng == nil {
		return syscall.EIO
	}
	data, err := eng.ReadFile(ctx, h.node.relPath, req.Offset, req.Size)
	if err != nil {
		return err
	}
	resp.Data = data
	return nil
}

// Write implements fusefs.HandleWriter.
func (h *Handle) Write(ctx context.Context, req *fuse.WriteRequest, resp *fuse.WriteResponse) error {
	eng := h.fs.opts.Targets[h.node.target]
	if eng == nil {
		return syscall.EROFS
	}
	n, cachePath, err := eng.WriteFile(ctx, h.node.relPath, req.Offset, req.Data)
	if err != nil {
		return err
	}
	resp.Size = n
	h.mu.Lock()
	h.dirty = true
	h.mu.Unlock()

	h.fs.jmu.Lock()
	if h.fs.journal != nil && h.node.kernelID != 0 {
		h.fs.journal.PutDirtyCache(h.node.kernelID, journal.DirtyCacheRecord{
			Path:     cachePath,
			RemoteID: h.node.path,
		})
	}
	h.fs.jmu.Unlock()
	return nil
}

// Flush implements fusefs.HandleFlusher.
func (h *Handle) Flush(ctx context.Context, _ *fuse.FlushRequest) error {
	return h.flushIfDirty(ctx)
}

// Release implements fusefs.HandleReleaser.
func (h *Handle) Release(ctx context.Context, _ *fuse.ReleaseRequest) error {
	return h.flushIfDirty(ctx)
}

func (h *Handle) flushIfDirty(ctx context.Context) error {
	h.mu.Lock()
	isDirty := h.dirty
	h.mu.Unlock()
	if !isDirty {
		return nil
	}
	eng := h.fs.opts.Targets[h.node.target]
	if eng == nil {
		return nil
	}
	if err := eng.FlushFile(ctx, h.node.relPath); err != nil {
		return err
	}
	h.mu.Lock()
	h.dirty = false
	h.mu.Unlock()

	h.fs.jmu.Lock()
	if h.fs.journal != nil && h.node.kernelID != 0 {
		h.fs.journal.DropDirtyCache(h.node.kernelID)
	}
	h.fs.jmu.Unlock()
	return nil
}

func splitTargetPath(full string) (string, string) {
	trimmed := strings.TrimPrefix(path.Clean("/"+full), "/")
	if trimmed == "" {
		return "", "/"
	}
	if idx := strings.IndexByte(trimmed, '/'); idx >= 0 {
		return trimmed[:idx], "/" + trimmed[idx+1:]
	}
	return trimmed, "/"
}

func pathInode(p string) uint64 {
	if p == "/" {
		return 1
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(p))
	v := h.Sum64()
	if v <= 1 {
		v = 2
	}
	return v
}
