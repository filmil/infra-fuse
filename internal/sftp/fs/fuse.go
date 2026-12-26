// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"context"
	"errors"
	"hash/fnv"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/filmil/infra-fuse/internal/sftp/client"
	"github.com/filmil/infra-fuse/pkg/journal"
	"github.com/filmil/infra-fuse/pkg/supervise"
	"github.com/filmil/infra-fuse/third_party/fuse"
	fusefs "github.com/filmil/infra-fuse/third_party/fuse/fs"
	"github.com/golang/glog"
	"github.com/pkg/sftp"
)

const (
	// DaemonName identifies sftp-fuse in supervisor probe paths and memfd names.
	DaemonName = "sftp-fuse"

	defaultAttrValidDuration = 5 * time.Second
)

// FuseFS serves a multi-host SFTP mount root containing one directory per
// configured SSH host, a synthetic .status/ directory, README.md, and
// AGENTS.md. It implements fs.TableObserver so node and handle tables survive
// supervisor worker restarts.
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

	hosts map[string]*HostMount

	// Lock order: fusefs.Server.meta -> mu -> jmu (TableObserver callbacks
	// acquire only jmu, never mu, preventing lock inversion).
	mu      sync.Mutex
	root    *fuseNode
	nodeMap map[string]*fuseNode

	jmu     sync.Mutex
	journal *journal.Journal
	byID    map[fuse.NodeID]*fuseNode
}

var (
	_ fusefs.FS            = (*FuseFS)(nil)
	_ fusefs.FSStatfser    = (*FuseFS)(nil)
	_ fusefs.TableObserver = (*FuseFS)(nil)
)

// NewMultiFuseFS constructs a fortified multi-host SFTP FUSE filesystem.
func NewMultiFuseFS(opts MultiOptions) *FuseFS {
	uid := opts.UID
	gid := opts.GID
	if uid == 0 && gid == 0 {
		uid = uint32(os.Getuid())
		gid = uint32(os.Getgid())
	}
	hosts := make(map[string]*HostMount, len(opts.Hosts))
	for i := range opts.Hosts {
		h := opts.Hosts[i]
		attrTTL := defaultAttrValidDuration
		dirTTL := defaultAttrValidDuration
		if h.Config != nil {
			attrTTL = h.Config.AttrCacheTTL.Duration
			dirTTL = h.Config.DirCacheTTL.Duration
		}
		h.cache = newMetaCache(attrTTL, dirTTL)
		hosts[h.Name] = &h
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
		hosts:           hosts,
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

// Serve mounts f onto conn, restoring node and handle tables from restored when
// non-nil and enabling AbortLost when adopted is true.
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
	return done, nil
}

// Root implements fusefs.FS.
func (f *FuseFS) Root() (fusefs.Node, error) {
	return f.root, nil
}

// Statfs implements fusefs.FSStatfser without blocking on remote SSH I/O.
func (f *FuseFS) Statfs(_ context.Context, _ *fuse.StatfsRequest, resp *fuse.StatfsResponse) error {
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

// resolveHostPath maps a full mount path (such as "/devbox/a/b") to its
// HostMount and host-relative path ("/a/b").
func (f *FuseFS) resolveHostPath(fullPath string) (*HostMount, string, bool) {
	fullPath = cleanMountPath(fullPath)
	if fullPath == "/" || fullPath == RootReadmePath || fullPath == RootAgentsPath ||
		fullPath == StatusDirPath || strings.HasPrefix(fullPath, StatusDirPath+"/") {
		return nil, "", false
	}
	trimmed := strings.TrimPrefix(fullPath, "/")
	hostName, rest, hasSlash := strings.Cut(trimmed, "/")
	hm, ok := f.hosts[hostName]
	if !ok {
		return nil, "", false
	}
	if !hasSlash || rest == "" {
		return hm, "/", true
	}
	return hm, "/" + rest, true
}

func remotePathFor(hm *HostMount, relPath string) string {
	base := "."
	if hm.Config != nil && hm.Config.RemotePath != "" {
		base = hm.Config.RemotePath
	}
	rel := strings.TrimPrefix(cleanMountPath(relPath), "/")
	if rel == "" {
		return base
	}
	return joinRemotePath(base, rel)
}

func (f *FuseFS) cachedLstat(ctx context.Context, hm *HostMount, remotePath string) (*client.FileInfo, error) {
	if hm.Client == nil {
		return nil, syscall.EIO
	}
	if fi, notFound, ok := hm.cache.getAttr(remotePath); ok {
		if notFound {
			return nil, syscall.ENOENT
		}
		return fi, nil
	}
	fi, err := hm.Client.Lstat(ctx, remotePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			hm.cache.putNotFound(remotePath)
		}
		return nil, toFuseError(err)
	}
	hm.cache.putAttr(remotePath, fi)
	return fi, nil
}

func (f *FuseFS) cachedReadDir(ctx context.Context, hm *HostMount, remotePath string) ([]*client.FileInfo, error) {
	if hm.Client == nil {
		return nil, syscall.EIO
	}
	if entries, ok := hm.cache.getDir(remotePath); ok {
		return entries, nil
	}
	entries, err := hm.Client.ReadDir(ctx, remotePath)
	if err != nil {
		return nil, toFuseError(err)
	}
	hm.cache.putDir(remotePath, entries)
	return entries, nil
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
	n.kernelID = e.ID
	f.byID[e.ID] = n
	if f.journal == nil {
		return
	}
	f.journal.PutNode(e.ID, journal.NodeRecord{
		Inode:  e.Inode,
		Gen:    e.Generation,
		Refs:   e.Refs,
		Mode:   n.jmode,
		Path:   n.jpath,
		Mapped: n.jmapped,
	})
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
	if f.journal == nil {
		return
	}
	f.journal.PutHandle(e.ID, journal.HandleRecord{
		Node:  h.node.kernelID,
		Flags: uint32(h.flags),
	})
	f.checkJournalLocked()
}

// HandleRemoved implements fusefs.TableObserver.
func (f *FuseFS) HandleRemoved(id fuse.HandleID) {
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if f.journal != nil {
		if _, ok := f.journal.LiveHandle(id); ok {
			f.journal.ReleaseHandle(id)
			f.checkJournalLocked()
		}
	}
}

func (f *FuseFS) checkJournalLocked() {
	if f.journal == nil {
		return
	}
	if err := f.journal.Err(); err != nil {
		glog.Errorf("%s: journal write error: %v", DaemonName, err)
		f.journal = nil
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
		nr := st.Nodes[id]
		if id == 1 {
			f.root.kernelID = 1
			f.byID[1] = f.root
			out.Nodes = append(out.Nodes, fusefs.NodeEntry{
				ID: id, Inode: nr.Inode, Generation: nr.Gen, Refs: nr.Refs,
			})
			continue
		}
		if existing := f.nodeMap[nr.Path]; existing != nil && nr.Mapped {
			nr.Mapped = false
			if f.journal != nil {
				f.journal.SetMapped(id, false)
			}
		}
		n := &fuseNode{
			fs:       f,
			inode:    nr.Inode,
			path:     nr.Path,
			mode:     os.FileMode(nr.Mode),
			mapped:   nr.Mapped,
			kernelID: id,
			jpath:    nr.Path,
			jmode:    nr.Mode,
			jmapped:  nr.Mapped,
		}
		f.byID[id] = n
		if nr.Mapped {
			f.nodeMap[nr.Path] = n
		}
		out.Nodes = append(out.Nodes, fusefs.NodeEntry{
			ID:         id,
			Node:       n,
			Inode:      nr.Inode,
			Generation: nr.Gen,
			Refs:       nr.Refs,
		})
	}

	hids := make([]fuse.HandleID, 0, len(st.Handles))
	for id := range st.Handles {
		hids = append(hids, id)
	}
	sort.Slice(hids, func(i, j int) bool { return hids[i] < hids[j] })
	for _, id := range hids {
		hr := st.Handles[id]
		n := f.byID[hr.Node]
		if n == nil || n == f.root {
			if f.journal != nil {
				f.journal.ReleaseHandle(id)
			}
			continue
		}
		h := &fuseHandle{
			node:  n,
			flags: fuse.OpenFlags(hr.Flags) &^ (fuse.OpenTruncate | fuse.OpenCreate | fuse.OpenExclusive),
		}
		out.Handles = append(out.Handles, fusefs.HandleEntry{
			ID:     id,
			Handle: h,
		})
	}
	if f.journal != nil {
		f.checkJournalLocked()
	}
	return out
}

func (f *FuseFS) getOrCreateNode(fullPath string, mode os.FileMode) *fuseNode {
	fullPath = cleanMountPath(fullPath)
	f.mu.Lock()
	defer f.mu.Unlock()
	if n, ok := f.nodeMap[fullPath]; ok {
		n.mode = mode
		f.jmu.Lock()
		n.jmode = uint32(mode)
		f.jmu.Unlock()
		return n
	}
	ino := inodeFor(fullPath)
	n := &fuseNode{
		fs:      f,
		inode:   ino,
		path:    fullPath,
		mode:    mode,
		mapped:  true,
		jpath:   fullPath,
		jmode:   uint32(mode),
		jmapped: true,
	}
	f.nodeMap[fullPath] = n
	return n
}

func inodeFor(fullPath string) uint64 {
	if fullPath == "/" {
		return 1
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(fullPath))
	v := h.Sum64()
	if v < 2 {
		v += 2
	}
	return v
}

func cleanMountPath(p string) string {
	if p == "" {
		return "/"
	}
	cleaned := path.Clean("/" + p)
	if cleaned == "." {
		return "/"
	}
	return cleaned
}

// --- fuseNode ---

type fuseNode struct {
	fs     *FuseFS
	inode  uint64
	path   string
	mode   os.FileMode
	mapped bool

	// Fields protected by fs.jmu.
	kernelID fuse.NodeID
	jpath    string
	jmode    uint32
	jmapped  bool
}

var (
	_ fusefs.Node                = (*fuseNode)(nil)
	_ fusefs.NodeStringLookuper  = (*fuseNode)(nil)
	_ fusefs.HandleReadDirAller  = (*fuseNode)(nil)
	_ fusefs.NodeReadlinker      = (*fuseNode)(nil)
	_ fusefs.NodeOpener          = (*fuseNode)(nil)
	_ fusefs.NodeCreater         = (*fuseNode)(nil)
	_ fusefs.NodeMkdirer         = (*fuseNode)(nil)
	_ fusefs.NodeRemover         = (*fuseNode)(nil)
	_ fusefs.NodeRenamer         = (*fuseNode)(nil)
	_ fusefs.NodeSymlinker       = (*fuseNode)(nil)
	_ fusefs.NodeSetattrer       = (*fuseNode)(nil)
)

func (n *fuseNode) currentPath() string {
	n.fs.mu.Lock()
	defer n.fs.mu.Unlock()
	return n.path
}

// Attr implements fusefs.Node.
func (n *fuseNode) Attr(ctx context.Context, attr *fuse.Attr) error {
	p := n.currentPath()
	now := time.Now()
	attr.Inode = n.inode
	attr.Uid = n.fs.uid
	attr.Gid = n.fs.gid

	if p == "/" || p == StatusDirPath {
		attr.Mode = os.ModeDir | 0o555
		attr.Nlink = 2
		attr.Valid = defaultAttrValidDuration
		attr.Atime = now
		attr.Mtime = now
		attr.Ctime = now
		return nil
	}
	if data, ok := n.fs.syntheticFileContent(p); ok {
		attr.Mode = 0o444
		attr.Size = uint64(len(data))
		attr.Nlink = 1
		attr.Valid = time.Second
		attr.Atime = now
		attr.Mtime = now
		attr.Ctime = now
		return nil
	}

	hm, rel, ok := n.fs.resolveHostPath(p)
	if !ok {
		return syscall.ENOENT
	}
	// Host root directory itself is always stat-able even while the host is
	// offline so `ls ~/m` never blocks on a single unreachable machine.
	if rel == "/" {
		attr.Mode = os.ModeDir | 0o755
		if hm.Config != nil && hm.Config.ReadOnly {
			attr.Mode = os.ModeDir | 0o555
		}
		attr.Nlink = 2
		attr.Valid = defaultAttrValidDuration
		attr.Atime = now
		attr.Mtime = now
		attr.Ctime = now
		return nil
	}

	fi, err := n.fs.cachedLstat(ctx, hm, remotePathFor(hm, rel))
	if err != nil {
		return err
	}
	n.fillAttrFromFileInfo(hm, fi, attr)
	return nil
}

func (n *fuseNode) fillAttrFromFileInfo(hm *HostMount, fi *client.FileInfo, attr *fuse.Attr) {
	attr.Inode = n.inode
	attr.Size = uint64(fi.Size)
	attr.Blocks = (attr.Size + 511) / 512
	attr.Mode = fi.Mode
	if fi.IsDir {
		attr.Mode |= os.ModeDir
		attr.Nlink = 2
	} else {
		attr.Nlink = 1
	}
	if fi.IsSymlink {
		attr.Mode |= os.ModeSymlink
	}
	if hm.Config != nil && hm.Config.ReadOnly {
		attr.Mode &^= 0o222
	}
	attr.Uid = n.fs.uid
	attr.Gid = n.fs.gid
	attr.Mtime = fi.ModTime
	attr.Atime = fi.ModTime
	attr.Ctime = fi.ModTime
	if hm.Config != nil && hm.Config.AttrCacheTTL.Duration > 0 {
		attr.Valid = hm.Config.AttrCacheTTL.Duration
	} else {
		attr.Valid = defaultAttrValidDuration
	}
}

// Lookup implements fusefs.NodeStringLookuper.
func (n *fuseNode) Lookup(ctx context.Context, name string) (fusefs.Node, error) {
	parent := n.currentPath()
	// Supervisor hang-timeout liveness probe: answer immediately with ENOENT.
	if parent == "/" && name == n.fs.probeName {
		return nil, syscall.ENOENT
	}
	child := cleanMountPath(path.Join(parent, name))

	if parent == "/" {
		switch name {
		case StatusDirName:
			return n.fs.getOrCreateNode(StatusDirPath, os.ModeDir|0o555), nil
		case RootReadmeName:
			return n.fs.getOrCreateNode(RootReadmePath, 0o444), nil
		case RootAgentsName:
			return n.fs.getOrCreateNode(RootAgentsPath, 0o444), nil
		}
		if hm, ok := n.fs.hosts[name]; ok {
			mode := os.ModeDir | 0o755
			if hm.Config != nil && hm.Config.ReadOnly {
				mode = os.ModeDir | 0o555
			}
			return n.fs.getOrCreateNode("/"+name, mode), nil
		}
		return nil, syscall.ENOENT
	}

	if parent == StatusDirPath {
		if _, ok := n.fs.syntheticFileContent(child); ok {
			return n.fs.getOrCreateNode(child, 0o444), nil
		}
		return nil, syscall.ENOENT
	}

	hm, rel, ok := n.fs.resolveHostPath(child)
	if !ok {
		return nil, syscall.ENOENT
	}
	fi, err := n.fs.cachedLstat(ctx, hm, remotePathFor(hm, rel))
	if err != nil {
		return nil, err
	}
	return n.fs.getOrCreateNode(child, fi.Mode), nil
}

// ReadDirAll implements fusefs.HandleReadDirAller.
func (n *fuseNode) ReadDirAll(ctx context.Context) ([]fuse.Dirent, error) {
	p := n.currentPath()
	if p == "/" {
		var out []fuse.Dirent
		out = append(out,
			fuse.Dirent{Inode: inodeFor(StatusDirPath), Name: StatusDirName, Type: fuse.DT_Dir},
			fuse.Dirent{Inode: inodeFor(RootReadmePath), Name: RootReadmeName, Type: fuse.DT_File},
			fuse.Dirent{Inode: inodeFor(RootAgentsPath), Name: RootAgentsName, Type: fuse.DT_File},
		)
		for _, name := range n.fs.sortedHostNames() {
			out = append(out, fuse.Dirent{
				Inode: inodeFor("/" + name),
				Name:  name,
				Type:  fuse.DT_Dir,
			})
		}
		return out, nil
	}
	if p == StatusDirPath {
		out := []fuse.Dirent{
			{Inode: inodeFor(StatusDirPath + "/daemon"), Name: "daemon", Type: fuse.DT_File},
			{Inode: inodeFor(StatusDirPath + "/hosts"), Name: "hosts", Type: fuse.DT_File},
		}
		for _, name := range n.fs.sortedHostNames() {
			out = append(out, fuse.Dirent{
				Inode: inodeFor(StatusDirPath + "/" + name),
				Name:  name,
				Type:  fuse.DT_File,
			})
		}
		return out, nil
	}

	hm, rel, ok := n.fs.resolveHostPath(p)
	if !ok {
		return nil, syscall.ENOENT
	}
	entries, err := n.fs.cachedReadDir(ctx, hm, remotePathFor(hm, rel))
	if err != nil {
		return nil, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	out := make([]fuse.Dirent, 0, len(entries))
	for _, fi := range entries {
		dt := fuse.DT_File
		if fi.IsDir {
			dt = fuse.DT_Dir
		} else if fi.IsSymlink {
			dt = fuse.DT_Link
		}
		childPath := cleanMountPath(path.Join(p, fi.Name))
		out = append(out, fuse.Dirent{
			Inode: inodeFor(childPath),
			Name:  fi.Name,
			Type:  dt,
		})
	}
	return out, nil
}

// Readlink implements fusefs.NodeReadlinker.
func (n *fuseNode) Readlink(ctx context.Context, _ *fuse.ReadlinkRequest) (string, error) {
	p := n.currentPath()
	hm, rel, ok := n.fs.resolveHostPath(p)
	if !ok || hm.Client == nil {
		return "", syscall.EINVAL
	}
	target, err := hm.Client.ReadLink(ctx, remotePathFor(hm, rel))
	if err != nil {
		return "", toFuseError(err)
	}
	return target, nil
}

// Open implements fusefs.NodeOpener.
func (n *fuseNode) Open(ctx context.Context, req *fuse.OpenRequest, resp *fuse.OpenResponse) (fusefs.Handle, error) {
	if req.Dir {
		return n, nil
	}
	p := n.currentPath()
	if data, ok := n.fs.syntheticFileContent(p); ok {
		if !req.Flags.IsReadOnly() {
			return nil, syscall.EROFS
		}
		resp.Flags |= fuse.OpenDirectIO
		return &fuseHandle{node: n, flags: req.Flags, synthetic: data}, nil
	}
	hm, rel, ok := n.fs.resolveHostPath(p)
	if !ok || hm.Client == nil {
		return nil, syscall.ENOENT
	}
	if !req.Flags.IsReadOnly() && hm.Config != nil && hm.Config.ReadOnly {
		return nil, syscall.EROFS
	}
	if req.Flags&fuse.OpenTruncate != 0 {
		rpath := remotePathFor(hm, rel)
		if err := hm.Client.Truncate(ctx, rpath, 0); err != nil {
			return nil, toFuseError(err)
		}
		hm.cache.invalidatePath(rpath)
	}
	return &fuseHandle{node: n, flags: req.Flags}, nil
}

// Create implements fusefs.NodeCreater.
func (n *fuseNode) Create(ctx context.Context, req *fuse.CreateRequest, _ *fuse.CreateResponse) (fusefs.Node, fusefs.Handle, error) {
	parent := n.currentPath()
	child := cleanMountPath(path.Join(parent, req.Name))
	hm, rel, ok := n.fs.resolveHostPath(child)
	if !ok || rel == "/" {
		return nil, nil, syscall.EROFS
	}
	if hm.Client == nil {
		return nil, nil, syscall.EIO
	}
	if hm.Config != nil && hm.Config.ReadOnly {
		return nil, nil, syscall.EROFS
	}
	rpath := remotePathFor(hm, rel)
	perm := req.Mode.Perm()
	if perm == 0 {
		perm = 0o644
	}
	if err := hm.Client.Create(ctx, rpath, perm); err != nil {
		return nil, nil, toFuseError(err)
	}
	hm.cache.invalidatePath(rpath)
	childNode := n.fs.getOrCreateNode(child, perm)
	return childNode, &fuseHandle{node: childNode, flags: req.Flags}, nil
}

// Mkdir implements fusefs.NodeMkdirer.
func (n *fuseNode) Mkdir(ctx context.Context, req *fuse.MkdirRequest) (fusefs.Node, error) {
	parent := n.currentPath()
	child := cleanMountPath(path.Join(parent, req.Name))
	hm, rel, ok := n.fs.resolveHostPath(child)
	if !ok || rel == "/" {
		return nil, syscall.EROFS
	}
	if hm.Client == nil {
		return nil, syscall.EIO
	}
	if hm.Config != nil && hm.Config.ReadOnly {
		return nil, syscall.EROFS
	}
	rpath := remotePathFor(hm, rel)
	perm := req.Mode.Perm()
	if perm == 0 {
		perm = 0o755
	}
	if err := hm.Client.Mkdir(ctx, rpath, perm); err != nil {
		return nil, toFuseError(err)
	}
	hm.cache.invalidatePath(rpath)
	return n.fs.getOrCreateNode(child, os.ModeDir|perm), nil
}

// Remove implements fusefs.NodeRemover.
func (n *fuseNode) Remove(ctx context.Context, req *fuse.RemoveRequest) error {
	parent := n.currentPath()
	child := cleanMountPath(path.Join(parent, req.Name))
	hm, rel, ok := n.fs.resolveHostPath(child)
	if !ok || rel == "/" {
		return syscall.EROFS
	}
	if hm.Client == nil {
		return syscall.EIO
	}
	if hm.Config != nil && hm.Config.ReadOnly {
		return syscall.EROFS
	}
	rpath := remotePathFor(hm, rel)
	var err error
	if req.Dir {
		err = hm.Client.RemoveDirectory(ctx, rpath)
	} else {
		err = hm.Client.Remove(ctx, rpath)
	}
	if err != nil {
		return toFuseError(err)
	}
	hm.cache.invalidateTree(rpath)
	n.fs.mu.Lock()
	if existing, ok := n.fs.nodeMap[child]; ok {
		delete(n.fs.nodeMap, child)
		existing.mapped = false
		n.fs.jmu.Lock()
		existing.jmapped = false
		if n.fs.journal != nil && existing.kernelID != 0 {
			n.fs.journal.SetMapped(existing.kernelID, false)
			n.fs.checkJournalLocked()
		}
		n.fs.jmu.Unlock()
	}
	n.fs.mu.Unlock()
	return nil
}

// Rename implements fusefs.NodeRenamer.
func (n *fuseNode) Rename(ctx context.Context, req *fuse.RenameRequest, newDir fusefs.Node) error {
	dstDirNode, ok := newDir.(*fuseNode)
	if !ok {
		return syscall.EINVAL
	}
	oldPath := cleanMountPath(path.Join(n.currentPath(), req.OldName))
	newPath := cleanMountPath(path.Join(dstDirNode.currentPath(), req.NewName))
	oldHM, oldRel, oldOK := n.fs.resolveHostPath(oldPath)
	newHM, newRel, newOK := n.fs.resolveHostPath(newPath)
	if !oldOK || !newOK || oldRel == "/" || newRel == "/" {
		return syscall.EROFS
	}
	if oldHM.Name != newHM.Name {
		return syscall.EXDEV
	}
	if oldHM.Client == nil {
		return syscall.EIO
	}
	if oldHM.Config != nil && oldHM.Config.ReadOnly {
		return syscall.EROFS
	}
	oldRemote := remotePathFor(oldHM, oldRel)
	newRemote := remotePathFor(newHM, newRel)
	if err := oldHM.Client.Rename(ctx, oldRemote, newRemote); err != nil {
		return toFuseError(err)
	}
	oldHM.cache.invalidateTree(oldRemote)
	oldHM.cache.invalidateTree(newRemote)

	n.fs.mu.Lock()
	if moved, ok := n.fs.nodeMap[oldPath]; ok {
		delete(n.fs.nodeMap, oldPath)
		moved.path = newPath
		n.fs.nodeMap[newPath] = moved
		n.fs.jmu.Lock()
		moved.jpath = newPath
		if n.fs.journal != nil && moved.kernelID != 0 {
			n.fs.journal.SetPath(moved.kernelID, newPath)
			n.fs.checkJournalLocked()
		}
		n.fs.jmu.Unlock()
	}
	n.fs.mu.Unlock()
	return nil
}

// Symlink implements fusefs.NodeSymlinker.
func (n *fuseNode) Symlink(ctx context.Context, req *fuse.SymlinkRequest) (fusefs.Node, error) {
	parent := n.currentPath()
	child := cleanMountPath(path.Join(parent, req.NewName))
	hm, rel, ok := n.fs.resolveHostPath(child)
	if !ok || rel == "/" {
		return nil, syscall.EROFS
	}
	if hm.Client == nil {
		return nil, syscall.EIO
	}
	if hm.Config != nil && hm.Config.ReadOnly {
		return nil, syscall.EROFS
	}
	rpath := remotePathFor(hm, rel)
	if err := hm.Client.Symlink(ctx, req.Target, rpath); err != nil {
		return nil, toFuseError(err)
	}
	hm.cache.invalidatePath(rpath)
	return n.fs.getOrCreateNode(child, os.ModeSymlink|0o777), nil
}

// Setattr implements fusefs.NodeSetattrer.
func (n *fuseNode) Setattr(ctx context.Context, req *fuse.SetattrRequest, resp *fuse.SetattrResponse) error {
	p := n.currentPath()
	hm, rel, ok := n.fs.resolveHostPath(p)
	if !ok || rel == "/" {
		return syscall.EROFS
	}
	if hm.Client == nil {
		return syscall.EIO
	}
	if hm.Config != nil && hm.Config.ReadOnly {
		return syscall.EROFS
	}
	rpath := remotePathFor(hm, rel)
	if req.Valid.Size() {
		if err := hm.Client.Truncate(ctx, rpath, int64(req.Size)); err != nil {
			return toFuseError(err)
		}
	}
	if req.Valid.Mode() {
		if err := hm.Client.Chmod(ctx, rpath, req.Mode); err != nil {
			return toFuseError(err)
		}
	}
	if req.Valid.Mtime() || req.Valid.Atime() {
		mtime := req.Mtime
		atime := req.Atime
		if !req.Valid.Mtime() {
			mtime = time.Now()
		}
		if !req.Valid.Atime() {
			atime = mtime
		}
		if err := hm.Client.Chtimes(ctx, rpath, atime, mtime); err != nil {
			return toFuseError(err)
		}
	}
	hm.cache.invalidatePath(rpath)
	return n.Attr(ctx, &resp.Attr)
}

// --- fuseHandle ---

type fuseHandle struct {
	node      *fuseNode
	flags     fuse.OpenFlags
	synthetic []byte
}

var (
	_ fusefs.Handle         = (*fuseHandle)(nil)
	_ fusefs.HandleReader   = (*fuseHandle)(nil)
	_ fusefs.HandleWriter   = (*fuseHandle)(nil)
	_ fusefs.HandleFlusher  = (*fuseHandle)(nil)
	_ fusefs.HandleReleaser = (*fuseHandle)(nil)
)

// Read implements fusefs.HandleReader.
func (h *fuseHandle) Read(ctx context.Context, req *fuse.ReadRequest, resp *fuse.ReadResponse) error {
	if h.synthetic != nil {
		if req.Offset >= int64(len(h.synthetic)) {
			resp.Data = nil
			return nil
		}
		end := req.Offset + int64(req.Size)
		if end > int64(len(h.synthetic)) {
			end = int64(len(h.synthetic))
		}
		resp.Data = append(resp.Data[:0], h.synthetic[req.Offset:end]...)
		return nil
	}
	p := h.node.currentPath()
	// Restored handles on synthetic files have h.synthetic == nil; regenerate.
	if data, ok := h.node.fs.syntheticFileContent(p); ok {
		if req.Offset >= int64(len(data)) {
			resp.Data = nil
			return nil
		}
		end := req.Offset + int64(req.Size)
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		resp.Data = append(resp.Data[:0], data[req.Offset:end]...)
		return nil
	}

	hm, rel, ok := h.node.fs.resolveHostPath(p)
	if !ok || hm.Client == nil {
		return syscall.ENOENT
	}
	buf := make([]byte, req.Size)
	n, err := hm.Client.ReadAt(ctx, remotePathFor(hm, rel), buf, req.Offset)
	if err != nil {
		return toFuseError(err)
	}
	resp.Data = buf[:n]
	return nil
}

// Write implements fusefs.HandleWriter.
func (h *fuseHandle) Write(ctx context.Context, req *fuse.WriteRequest, resp *fuse.WriteResponse) error {
	if h.synthetic != nil {
		return syscall.EROFS
	}
	p := h.node.currentPath()
	hm, rel, ok := h.node.fs.resolveHostPath(p)
	if !ok || rel == "/" {
		return syscall.EROFS
	}
	if hm.Client == nil {
		return syscall.EIO
	}
	if hm.Config != nil && hm.Config.ReadOnly {
		return syscall.EROFS
	}
	rpath := remotePathFor(hm, rel)
	n, err := hm.Client.WriteAt(ctx, rpath, req.Data, req.Offset)
	if err != nil {
		return toFuseError(err)
	}
	hm.cache.invalidatePath(rpath)
	resp.Size = n
	return nil
}

// Flush implements fusefs.HandleFlusher.
func (h *fuseHandle) Flush(_ context.Context, _ *fuse.FlushRequest) error {
	return nil
}

// Release implements fusefs.HandleReleaser.
func (h *fuseHandle) Release(_ context.Context, _ *fuse.ReleaseRequest) error {
	return nil
}

func toFuseError(err error) error {
	if err == nil {
		return nil
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno
	}
	if errors.Is(err, os.ErrNotExist) {
		return syscall.ENOENT
	}
	if errors.Is(err, os.ErrPermission) {
		return syscall.EACCES
	}
	if errors.Is(err, os.ErrExist) {
		return syscall.EEXIST
	}
	var statusErr *sftp.StatusError
	if errors.As(err, &statusErr) {
		switch statusErr.Code {
		case 2: // SSH_FX_NO_SUCH_FILE
			return syscall.ENOENT
		case 3: // SSH_FX_PERMISSION_DENIED
			return syscall.EACCES
		case 8: // SSH_FX_OP_UNSUPPORTED
			return syscall.ENOSYS
		}
	}
	return syscall.EIO
}
