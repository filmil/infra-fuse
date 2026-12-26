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

	"github.com/filmil/infra-fuse/pkg/journal"
	"github.com/filmil/infra-fuse/pkg/supervise"
	"github.com/filmil/infra-fuse/third_party/fuse"
	fusefs "github.com/filmil/infra-fuse/third_party/fuse/fs"
	"github.com/golang/glog"
)

const (
	// DaemonName identifies dropbox-fuse in supervisor probes and memfd journals.
	DaemonName = "dropbox-fuse"

	attrValidDuration = 5 * time.Second
)

// FuseFS serves a fortified multi-account Dropbox mount root with synthetic
// .status/, README.md, and AGENTS.md entries. It implements fs.TableObserver
// so node/handle IDs and dirty local cache writes survive worker restarts.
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

	// Lock order: fusefs.Server.meta -> mu -> jmu.
	mu      sync.Mutex
	root    *fuseNode
	nodeMap map[string]*fuseNode

	jmu            sync.Mutex
	journal        *journal.Journal
	byID           map[fuse.NodeID]*fuseNode
	restoredWrites []*restoredWrite
}

type restoredWrite struct {
	nodeID fuse.NodeID
	dc     journal.DirtyCacheRecord
}

var (
	_ fusefs.FS            = (*FuseFS)(nil)
	_ fusefs.FSStatfser    = (*FuseFS)(nil)
	_ fusefs.TableObserver = (*FuseFS)(nil)
)

// NewMultiFuseFS constructs a fortified multi-account Dropbox FUSE filesystem.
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

// Serve mounts f onto conn, restoring node/handle tables from restored when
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

	if tableState != nil {
		go f.FinishRestoredWrites(context.Background())
	}
	return done, nil
}

// Root implements fusefs.FS.
func (f *FuseFS) Root() (fusefs.Node, error) { return f.root, nil }

// Statfs implements fusefs.FSStatfser without blocking on network calls.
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

// FinishRestoredWrites flushes any dirty cache files recorded in the journal
// before a crash and releases their journal records.
func (f *FuseFS) FinishRestoredWrites(ctx context.Context) {
	f.jmu.Lock()
	pending := f.restoredWrites
	f.restoredWrites = nil
	f.jmu.Unlock()

	for _, rw := range pending {
		acct, rel := splitAccountPath(rw.dc.RemoteID)
		am := f.accounts[acct]
		if am == nil || am.Engine == nil {
			continue
		}
		if err := am.Engine.UploadLocalFile(ctx, rel, rw.dc.Path); err != nil {
			glog.Errorf("%s: flushing restored dirty cache %s: %v", DaemonName, rw.dc.RemoteID, err)
			continue
		}
		f.jmu.Lock()
		if f.journal != nil {
			f.journal.DropDirtyCache(rw.nodeID)
		}
		f.jmu.Unlock()
	}
}

func (f *FuseFS) restore(st journal.State) fusefs.State {
	out := fusefs.State{NodeGeneration: st.MaxGen}
	nodesByID := make(map[fuse.NodeID]*fuseNode, len(st.Nodes))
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
		acct, rel := splitAccountPath(rec.Path)
		n := &fuseNode{
			fs:       f,
			inode:    rec.Inode,
			path:     rec.Path,
			account:  acct,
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
		h := &fuseHandle{
			fs:    f,
			node:  n,
			flags: fuse.OpenFlags(hrec.Flags),
		}
		out.Handles = append(out.Handles, fusefs.HandleEntry{ID: id, Handle: h})
	}
	return out
}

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
func (f *FuseFS) NodeRemoved(id fuse.NodeID) {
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
func (f *FuseFS) HandleSaved(e fusefs.HandleEntry) {
	h, ok := e.Handle.(*fuseHandle)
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
func (f *FuseFS) HandleRemoved(id fuse.HandleID) {
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if _, ok := f.journal.LiveHandle(id); ok {
		f.journal.ReleaseHandle(id)
	}
}

func (f *FuseFS) getOrCreateNode(fullPath, acct, rel string, mode os.FileMode) *fuseNode {
	f.mu.Lock()
	defer f.mu.Unlock()
	if existing, ok := f.nodeMap[fullPath]; ok {
		existing.mode = mode
		f.jmu.Lock()
		existing.jmode = uint32(mode)
		f.jmu.Unlock()
		return existing
	}
	n := &fuseNode{
		fs:      f,
		inode:   pathInode(fullPath),
		path:    fullPath,
		account: acct,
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

func (f *FuseFS) removeNode(fullPath string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.nodeMap, fullPath)
}

func (f *FuseFS) moveNode(oldPath, newPath, acct, newRel string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n, ok := f.nodeMap[oldPath]; ok {
		delete(f.nodeMap, oldPath)
		n.path = newPath
		n.account = acct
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

type fuseNode struct {
	fs      *FuseFS
	inode   uint64
	path    string
	account string
	relPath string
	mode    os.FileMode
	mapped  bool

	// Journal-shadow fields protected by fs.jmu.
	kernelID fuse.NodeID
	jpath    string
	jmode    uint32
	jmapped  bool
}

var (
	_ fusefs.Node                = (*fuseNode)(nil)
	_ fusefs.NodeStringLookuper  = (*fuseNode)(nil)
	_ fusefs.HandleReadDirAller  = (*fuseNode)(nil)
	_ fusefs.NodeOpener          = (*fuseNode)(nil)
	_ fusefs.NodeCreater         = (*fuseNode)(nil)
	_ fusefs.NodeMkdirer         = (*fuseNode)(nil)
	_ fusefs.NodeRemover         = (*fuseNode)(nil)
	_ fusefs.NodeRenamer         = (*fuseNode)(nil)
	_ fusefs.NodeSetattrer       = (*fuseNode)(nil)
)

func (n *fuseNode) isRoot() bool { return n.path == "/" }

func (n *fuseNode) syntheticContent() ([]byte, bool) {
	switch n.path {
	case RootReadmePath:
		return n.fs.renderRootReadme(), true
	case RootAgentsPath:
		return n.fs.renderRootAgents(), true
	case StatusDirPath + "/daemon":
		return n.fs.renderDaemonStatus(), true
	case StatusDirPath + "/accounts":
		return n.fs.renderAccountsStatus(), true
	}
	if strings.HasPrefix(n.path, StatusDirPath+"/") {
		name := strings.TrimPrefix(n.path, StatusDirPath+"/")
		if !strings.Contains(name, "/") {
			return n.fs.renderAccountDetail(name)
		}
	}
	return nil, false
}

// Attr implements fusefs.Node.
func (n *fuseNode) Attr(ctx context.Context, a *fuse.Attr) error {
	now := time.Now()
	a.Inode = n.inode
	a.Uid = n.fs.uid
	a.Gid = n.fs.gid
	a.Valid = attrValidDuration

	if n.isRoot() {
		a.Mode = os.ModeDir | 0o555
		a.Nlink = 2 + uint32(len(n.fs.accounts)) + 1
		a.Mtime = n.fs.startedAt
		a.Ctime = n.fs.startedAt
		a.Atime = now
		return nil
	}
	if n.path == StatusDirPath {
		a.Mode = os.ModeDir | 0o555
		a.Nlink = 2
		a.Mtime = now
		a.Ctime = n.fs.startedAt
		a.Atime = now
		return nil
	}
	if data, ok := n.syntheticContent(); ok {
		a.Mode = 0o444
		a.Nlink = 1
		a.Size = uint64(len(data))
		a.Mtime = now
		a.Ctime = n.fs.startedAt
		a.Atime = now
		return nil
	}
	if n.path == "/"+n.fs.probeName {
		a.Mode = 0o444
		a.Nlink = 1
		a.Mtime = now
		return nil
	}

	am := n.fs.accounts[n.account]
	if am == nil || am.Engine == nil {
		if n.relPath == "/" {
			a.Mode = os.ModeDir | 0o555
			a.Nlink = 2
			return nil
		}
		return syscall.EIO
	}
	res, err := am.Engine.GetAttr(ctx, n.relPath)
	if err != nil {
		return err
	}
	if res.IsFolder() {
		if am.Engine.acct.ReadOnly {
			a.Mode = os.ModeDir | 0o555
		} else {
			a.Mode = os.ModeDir | 0o755
		}
		a.Nlink = 2
	} else {
		if am.Engine.acct.ReadOnly {
			a.Mode = 0o444
		} else {
			a.Mode = 0o644
		}
		a.Nlink = 1
		a.Size = uint64(res.Size)
		a.Blocks = (a.Size + 511) / 512
	}
	mt := time.Unix(int64(res.ModifiedTime), 0)
	if res.ModifiedTime == 0 {
		mt = n.fs.startedAt
	}
	a.Mtime = mt
	a.Ctime = mt
	a.Atime = mt
	return nil
}

// Lookup implements fusefs.NodeStringLookuper.
func (n *fuseNode) Lookup(ctx context.Context, name string) (fusefs.Node, error) {
	if n.isRoot() {
		switch name {
		case n.fs.probeName:
			return n.fs.getOrCreateNode("/"+name, "", "", 0o444), nil
		case StatusDirName:
			return n.fs.getOrCreateNode(StatusDirPath, "", "", os.ModeDir|0o555), nil
		case RootReadmeName:
			return n.fs.getOrCreateNode(RootReadmePath, "", "", 0o444), nil
		case RootAgentsName:
			return n.fs.getOrCreateNode(RootAgentsPath, "", "", 0o444), nil
		}
		if _, ok := n.fs.accounts[name]; ok {
			return n.fs.getOrCreateNode("/"+name, name, "/", os.ModeDir|0o755), nil
		}
		return nil, syscall.ENOENT
	}

	if n.path == StatusDirPath {
		if name == "daemon" || name == "accounts" {
			return n.fs.getOrCreateNode(StatusDirPath+"/"+name, "", "", 0o444), nil
		}
		if _, ok := n.fs.accounts[name]; ok {
			return n.fs.getOrCreateNode(StatusDirPath+"/"+name, "", "", 0o444), nil
		}
		return nil, syscall.ENOENT
	}

	am := n.fs.accounts[n.account]
	if am == nil || am.Engine == nil {
		return nil, syscall.EIO
	}
	childRel := path.Join(n.relPath, name)
	res, err := am.Engine.GetAttr(ctx, childRel)
	if err != nil {
		return nil, err
	}
	mode := os.FileMode(0o644)
	if res.IsFolder() {
		mode = os.ModeDir | 0o755
	}
	return n.fs.getOrCreateNode("/"+n.account+childRel, n.account, childRel, mode), nil
}

// ReadDirAll implements fusefs.HandleReadDirAller.
func (n *fuseNode) ReadDirAll(ctx context.Context) ([]fuse.Dirent, error) {
	if n.isRoot() {
		entries := []fuse.Dirent{
			{Inode: pathInode(StatusDirPath), Type: fuse.DT_Dir, Name: StatusDirName},
			{Inode: pathInode(RootReadmePath), Type: fuse.DT_File, Name: RootReadmeName},
			{Inode: pathInode(RootAgentsPath), Type: fuse.DT_File, Name: RootAgentsName},
		}
		for _, acct := range n.fs.sortedAccountNames() {
			entries = append(entries, fuse.Dirent{
				Inode: pathInode("/" + acct),
				Type:  fuse.DT_Dir,
				Name:  acct,
			})
		}
		return entries, nil
	}

	if n.path == StatusDirPath {
		entries := []fuse.Dirent{
			{Inode: pathInode(StatusDirPath + "/daemon"), Type: fuse.DT_File, Name: "daemon"},
			{Inode: pathInode(StatusDirPath + "/accounts"), Type: fuse.DT_File, Name: "accounts"},
		}
		for _, acct := range n.fs.sortedAccountNames() {
			entries = append(entries, fuse.Dirent{
				Inode: pathInode(StatusDirPath + "/" + acct),
				Type:  fuse.DT_File,
				Name:  acct,
			})
		}
		return entries, nil
	}

	am := n.fs.accounts[n.account]
	if am == nil || am.Engine == nil {
		return nil, syscall.EIO
	}
	children, err := am.Engine.ReadDir(ctx, n.relPath)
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
			Inode: pathInode("/" + n.account + c.Path),
			Type:  dt,
			Name:  c.Name,
		})
	}
	return entries, nil
}

// Open implements fusefs.NodeOpener.
func (n *fuseNode) Open(_ context.Context, req *fuse.OpenRequest, resp *fuse.OpenResponse) (fusefs.Handle, error) {
	if req.Dir {
		return n, nil
	}
	if _, ok := n.syntheticContent(); ok {
		if !req.Flags.IsReadOnly() {
			return nil, syscall.EROFS
		}
		resp.Flags |= fuse.OpenDirectIO
		return &fuseHandle{fs: n.fs, node: n, flags: req.Flags}, nil
	}
	am := n.fs.accounts[n.account]
	if am == nil || am.Engine == nil {
		return nil, syscall.EIO
	}
	if am.Engine.acct.ReadOnly && !req.Flags.IsReadOnly() {
		return nil, syscall.EROFS
	}
	return &fuseHandle{fs: n.fs, node: n, flags: req.Flags}, nil
}

// Create implements fusefs.NodeCreater.
func (n *fuseNode) Create(ctx context.Context, req *fuse.CreateRequest, _ *fuse.CreateResponse) (fusefs.Node, fusefs.Handle, error) {
	am := n.fs.accounts[n.account]
	if am == nil || am.Engine == nil {
		return nil, nil, syscall.EROFS
	}
	childRel := path.Join(n.relPath, req.Name)
	if _, err := am.Engine.CreateFile(ctx, childRel); err != nil {
		return nil, nil, err
	}
	child := n.fs.getOrCreateNode("/"+n.account+childRel, n.account, childRel, 0o644)
	h := &fuseHandle{fs: n.fs, node: child, flags: req.Flags}
	return child, h, nil
}

// Mkdir implements fusefs.NodeMkdirer.
func (n *fuseNode) Mkdir(ctx context.Context, req *fuse.MkdirRequest) (fusefs.Node, error) {
	am := n.fs.accounts[n.account]
	if am == nil || am.Engine == nil {
		return nil, syscall.EROFS
	}
	childRel := path.Join(n.relPath, req.Name)
	if _, err := am.Engine.Mkdir(ctx, childRel); err != nil {
		return nil, err
	}
	return n.fs.getOrCreateNode("/"+n.account+childRel, n.account, childRel, os.ModeDir|0o755), nil
}

// Remove implements fusefs.NodeRemover.
func (n *fuseNode) Remove(ctx context.Context, req *fuse.RemoveRequest) error {
	am := n.fs.accounts[n.account]
	if am == nil || am.Engine == nil {
		return syscall.EROFS
	}
	childRel := path.Join(n.relPath, req.Name)
	if err := am.Engine.Remove(ctx, childRel); err != nil {
		return err
	}
	n.fs.removeNode("/" + n.account + childRel)
	return nil
}

// Rename implements fusefs.NodeRenamer.
func (n *fuseNode) Rename(ctx context.Context, req *fuse.RenameRequest, newDir fusefs.Node) error {
	dst, ok := newDir.(*fuseNode)
	if !ok || n.account == "" || n.account != dst.account {
		return syscall.EXDEV
	}
	am := n.fs.accounts[n.account]
	if am == nil || am.Engine == nil {
		return syscall.EROFS
	}
	oldRel := path.Join(n.relPath, req.OldName)
	newRel := path.Join(dst.relPath, req.NewName)
	if err := am.Engine.Rename(ctx, oldRel, newRel); err != nil {
		return err
	}
	n.fs.moveNode("/"+n.account+oldRel, "/"+n.account+newRel, n.account, newRel)
	return nil
}

// Setattr implements fusefs.NodeSetattrer (handling truncate).
func (n *fuseNode) Setattr(ctx context.Context, req *fuse.SetattrRequest, resp *fuse.SetattrResponse) error {
	if n.account == "" {
		return syscall.EROFS
	}
	am := n.fs.accounts[n.account]
	if am == nil || am.Engine == nil {
		return syscall.EROFS
	}
	if am.Engine.acct.ReadOnly {
		return syscall.EROFS
	}
	if req.Valid.Size() {
		if err := am.Engine.Truncate(ctx, n.relPath, int64(req.Size)); err != nil {
			return err
		}
	}
	return n.Attr(ctx, &resp.Attr)
}

type fuseHandle struct {
	fs    *FuseFS
	node  *fuseNode
	flags fuse.OpenFlags

	mu    sync.Mutex
	dirty bool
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
	am := h.fs.accounts[h.node.account]
	if am == nil || am.Engine == nil {
		return syscall.EIO
	}
	data, err := am.Engine.ReadFile(ctx, h.node.relPath, req.Offset, req.Size)
	if err != nil {
		return err
	}
	resp.Data = data
	return nil
}

// Write implements fusefs.HandleWriter.
func (h *fuseHandle) Write(ctx context.Context, req *fuse.WriteRequest, resp *fuse.WriteResponse) error {
	am := h.fs.accounts[h.node.account]
	if am == nil || am.Engine == nil {
		return syscall.EROFS
	}
	n, cachePath, err := am.Engine.WriteFile(ctx, h.node.relPath, req.Offset, req.Data)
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
func (h *fuseHandle) Flush(ctx context.Context, _ *fuse.FlushRequest) error {
	return h.flushIfDirty(ctx)
}

// Release implements fusefs.HandleReleaser.
func (h *fuseHandle) Release(ctx context.Context, _ *fuse.ReleaseRequest) error {
	return h.flushIfDirty(ctx)
}

func (h *fuseHandle) flushIfDirty(ctx context.Context) error {
	h.mu.Lock()
	isDirty := h.dirty
	h.mu.Unlock()
	if !isDirty {
		return nil
	}
	am := h.fs.accounts[h.node.account]
	if am == nil || am.Engine == nil {
		return nil
	}
	if err := am.Engine.FlushFile(ctx, h.node.relPath); err != nil {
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

func splitAccountPath(full string) (string, string) {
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
