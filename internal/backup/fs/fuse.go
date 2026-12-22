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

	"github.com/filmil/infra-fuse/internal/backup/repo"
	"github.com/filmil/infra-fuse/pkg/journal"
	"github.com/filmil/infra-fuse/pkg/supervise"
	"github.com/filmil/infra-fuse/third_party/fuse"
	fusefs "github.com/filmil/infra-fuse/third_party/fuse/fs"
	"github.com/golang/glog"
)

// FuseFS adapts multiple read-only backup repositories onto a single FUSE mount.
type FuseFS struct {
	opts        MultiOptions
	repos       []RepoMount
	repoByLabel map[string]RepoMount
	startTime   time.Time

	jmu     sync.Mutex
	journal *journal.Journal
	nodeIDs map[fusefs.Node]fuse.NodeID
	byID    map[fuse.NodeID]fusefs.Node
}

var (
	_ fusefs.FS            = (*FuseFS)(nil)
	_ fusefs.FSStatfser    = (*FuseFS)(nil)
	_ fusefs.TableObserver = (*FuseFS)(nil)
)

// NewMultiFuseFS builds a root FUSE filesystem exposing all configured backup
// repositories alongside .status/, README.md, and AGENTS.md.
func NewMultiFuseFS(opts MultiOptions) *FuseFS {
	repos := append([]RepoMount(nil), opts.Repos...)
	sort.Slice(repos, func(i, j int) bool { return repos[i].Label < repos[j].Label })
	byLabel := make(map[string]RepoMount, len(repos))
	for _, r := range repos {
		byLabel[r.Label] = r
	}
	return &FuseFS{
		opts:        opts,
		repos:       repos,
		repoByLabel: byLabel,
		startTime:   time.Now().UTC(),
		nodeIDs:     make(map[fusefs.Node]fuse.NodeID),
		byID:        make(map[fuse.NodeID]fusefs.Node),
	}
}

// Root returns the FUSE root directory node.
func (f *FuseFS) Root() (fusefs.Node, error) {
	return &multiRootDir{fs: f}, nil
}

// Statfs reports synthetic read-only filesystem capacity without blocking on
// backup subprocesses.
func (f *FuseFS) Statfs(_ context.Context, _ *fuse.StatfsRequest, resp *fuse.StatfsResponse) error {
	const bsize uint32 = 4096
	const fallback = uint64(1<<50) / uint64(bsize)
	resp.Blocks = fallback
	resp.Bfree = 0
	resp.Bavail = 0
	resp.Bsize = bsize
	resp.Namelen = 256
	resp.Frsize = bsize
	return nil
}

// Serve attaches f to conn, replaying any memfd journal state when adopted by
// a supervisor process and aborting lost in-flight requests.
func (f *FuseFS) Serve(conn *fuse.Conn, j *journal.Journal, restored *journal.State, adopted bool) (<-chan error, error) {
	f.jmu.Lock()
	f.journal = j
	f.jmu.Unlock()

	var tableState *fusefs.State
	if restored != nil && len(restored.Nodes) > 0 {
		st := f.buildRestoredState(restored)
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

func (f *FuseFS) buildRestoredState(st *journal.State) fusefs.State {
	out := fusefs.State{NodeGeneration: st.MaxGen}
	nodesByID := make(map[fuse.NodeID]fusefs.Node, len(st.Nodes))

	for id, rn := range st.Nodes {
		node := f.reconstructNode(rn.Path)
		if node == nil {
			continue
		}
		nodesByID[id] = node
		out.Nodes = append(out.Nodes, fusefs.NodeEntry{
			ID:         id,
			Node:       node,
			Inode:      rn.Inode,
			Generation: rn.Gen,
			Refs:       rn.Refs,
		})
	}
	f.jmu.Lock()
	for id, n := range nodesByID {
		f.byID[id] = n
		f.nodeIDs[n] = id
	}
	f.jmu.Unlock()

	for id, rh := range st.Handles {
		node, ok := nodesByID[rh.Node]
		if !ok {
			continue
		}
		handle := handleForRestoredNode(node)
		if handle == nil {
			continue
		}
		out.Handles = append(out.Handles, fusefs.HandleEntry{
			ID:     id,
			Handle: handle,
		})
	}
	return out
}

func handleForRestoredNode(node fusefs.Node) fusefs.Handle {
	switch n := node.(type) {
	case *syntheticFileNode:
		return &syntheticFileHandle{node: n, path: n.path, data: n.render()}
	case *snapFileNode:
		return &snapFileHandle{node: n}
	default:
		return nil
	}
}

func (f *FuseFS) reconstructNode(p string) fusefs.Node {
	p = path.Clean("/" + p)
	if p == "/" {
		return &multiRootDir{fs: f}
	}
	if p == "/"+statusDirName {
		return &statusRootDir{fs: f}
	}
	if p == "/"+readmeName {
		return &syntheticFileNode{path: p, inode: stableInode("root", "file", "", readmeName), render: f.renderReadme}
	}
	if p == "/"+agentsName {
		return &syntheticFileNode{path: p, inode: stableInode("root", "file", "", agentsName), render: f.renderAgents}
	}
	if strings.HasPrefix(p, "/"+statusDirName+"/") {
		name := strings.TrimPrefix(p, "/"+statusDirName+"/")
		d := &statusRootDir{fs: f}
		n, err := d.Lookup(context.Background(), name)
		if err == nil {
			return n
		}
		return nil
	}
	parts := strings.Split(strings.TrimPrefix(p, "/"), "/")
	if len(parts) == 0 {
		return nil
	}
	rm, ok := f.repoByLabel[parts[0]]
	if !ok {
		return nil
	}
	if len(parts) == 1 {
		return &repoRootDir{fs: f, mount: rm}
	}
	if len(parts) == 2 && parts[1] == "snapshots" {
		return &snapshotsDir{fs: f, mount: rm}
	}
	if len(parts) == 2 && parts[1] == "latest" && rm.ExposeLatest {
		return &latestSymlinkNode{fs: f, mount: rm}
	}
	if len(parts) >= 3 && parts[1] == "snapshots" && rm.Engine != nil {
		snapID := parts[2]
		rel := "/"
		if len(parts) > 3 {
			rel = "/" + strings.Join(parts[3:], "/")
		}
		ent, err := rm.Engine.LookupInSnapshot(context.Background(), snapID, rel)
		if err != nil {
			if rel == "/" {
				return &snapDirNode{fs: f, mount: rm, snapID: snapID, relPath: "/"}
			}
			return &snapFileNode{fs: f, mount: rm, snapID: snapID, relPath: rel}
		}
		return f.nodeForEntry(rm, snapID, ent)
	}
	return nil
}

// --- TableObserver ---

type journalPathNode interface {
	journalPath() string
}

// NodeSaved records kernel node table entries into the memfd journal.
func (f *FuseFS) NodeSaved(e fusefs.NodeEntry) {
	p := ""
	if pn, ok := e.Node.(journalPathNode); ok {
		p = pn.journalPath()
	} else if sf, ok := e.Node.(*syntheticFileNode); ok {
		p = sf.path
	}
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if old := f.byID[e.ID]; old != nil && old != e.Node {
		delete(f.nodeIDs, old)
	}
	f.byID[e.ID] = e.Node
	f.nodeIDs[e.Node] = e.ID
	if f.journal != nil && p != "" {
		f.journal.PutNode(e.ID, journal.NodeRecord{
			Inode:  e.Inode,
			Gen:    e.Generation,
			Refs:   e.Refs,
			Path:   p,
			Mapped: true,
		})
	}
}

// NodeRemoved drops forgotten kernel node entries from the memfd journal.
func (f *FuseFS) NodeRemoved(id fuse.NodeID) {
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if old := f.byID[id]; old != nil {
		delete(f.nodeIDs, old)
		delete(f.byID, id)
	}
	if f.journal != nil {
		f.journal.ForgetNode(id)
	}
}

// HandleSaved records open read-only file handles into the memfd journal.
func (f *FuseFS) HandleSaved(e fusefs.HandleEntry) {
	var node fusefs.Node
	switch h := e.Handle.(type) {
	case *snapFileHandle:
		node = h.node
	case *syntheticFileHandle:
		node = h.node
	}
	if node == nil {
		return
	}
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if f.journal == nil {
		return
	}
	nodeID, ok := f.nodeIDs[node]
	if !ok {
		return
	}
	f.journal.PutHandle(e.ID, journal.HandleRecord{
		Node:  nodeID,
		Flags: uint32(fuse.OpenReadOnly),
	})
}

// HandleRemoved deletes closed handles from the memfd journal.
func (f *FuseFS) HandleRemoved(id fuse.HandleID) {
	f.jmu.Lock()
	defer f.jmu.Unlock()
	if f.journal == nil {
		return
	}
	if _, ok := f.journal.LiveHandle(id); ok {
		f.journal.ReleaseHandle(id)
	}
}

// --- Root directory ---

type multiRootDir struct {
	fs *FuseFS
}

func (d *multiRootDir) journalPath() string { return "/" }

func (d *multiRootDir) Attr(ctx context.Context, a *fuse.Attr) error {
	a.Inode = 1
	a.Mode = os.ModeDir | 0o555
	a.Uid = uint32(os.Getuid())
	a.Gid = uint32(os.Getgid())
	a.Mtime = d.fs.startTime
	a.Ctime = d.fs.startTime
	a.Valid = time.Second
	return nil
}

func (d *multiRootDir) ReadDirAll(ctx context.Context) ([]fuse.Dirent, error) {
	out := []fuse.Dirent{
		{Inode: stableInode("status", "dir", "", statusDirName), Name: statusDirName, Type: fuse.DT_Dir},
		{Inode: stableInode("root", "file", "", readmeName), Name: readmeName, Type: fuse.DT_File},
		{Inode: stableInode("root", "file", "", agentsName), Name: agentsName, Type: fuse.DT_File},
	}
	for _, r := range d.fs.repos {
		out = append(out, fuse.Dirent{
			Inode: stableInode(r.Label, "repo", "", "/"),
			Name:  r.Label,
			Type:  fuse.DT_Dir,
		})
	}
	return out, nil
}

func (d *multiRootDir) Lookup(ctx context.Context, name string) (fusefs.Node, error) {
	switch name {
	case statusDirName:
		return &statusRootDir{fs: d.fs}, nil
	case readmeName:
		return &syntheticFileNode{
			path:   "/" + readmeName,
			inode:  stableInode("root", "file", "", readmeName),
			render: d.fs.renderReadme,
		}, nil
	case agentsName:
		return &syntheticFileNode{
			path:   "/" + agentsName,
			inode:  stableInode("root", "file", "", agentsName),
			render: d.fs.renderAgents,
		}, nil
	}
	if rm, ok := d.fs.repoByLabel[name]; ok {
		return &repoRootDir{fs: d.fs, mount: rm}, nil
	}
	return nil, syscall.ENOENT
}

func (d *multiRootDir) Mkdir(ctx context.Context, req *fuse.MkdirRequest) (fusefs.Node, error) {
	return nil, syscall.EROFS
}

func (d *multiRootDir) Create(ctx context.Context, req *fuse.CreateRequest, resp *fuse.CreateResponse) (fusefs.Node, fusefs.Handle, error) {
	return nil, nil, syscall.EROFS
}

func (d *multiRootDir) Remove(ctx context.Context, req *fuse.RemoveRequest) error {
	return syscall.EROFS
}

func (d *multiRootDir) Rename(ctx context.Context, req *fuse.RenameRequest, newDir fusefs.Node) error {
	return syscall.EROFS
}

// --- Per-repo root: /<repo>/ ---

type repoRootDir struct {
	fs    *FuseFS
	mount RepoMount
}

func (d *repoRootDir) journalPath() string { return "/" + d.mount.Label }

func (d *repoRootDir) Attr(ctx context.Context, a *fuse.Attr) error {
	a.Inode = stableInode(d.mount.Label, "repo", "", "/")
	a.Mode = os.ModeDir | 0o555
	a.Uid = uint32(os.Getuid())
	a.Gid = uint32(os.Getgid())
	a.Mtime = d.fs.startTime
	a.Valid = time.Second
	return nil
}

func (d *repoRootDir) ReadDirAll(ctx context.Context) ([]fuse.Dirent, error) {
	entries := []fuse.Dirent{
		{Inode: stableInode(d.mount.Label, "snapshots", "", "/"), Name: "snapshots", Type: fuse.DT_Dir},
	}
	if d.mount.ExposeLatest && d.mount.Engine != nil {
		if _, ok, err := d.mount.Engine.LatestSnapshot(ctx); err == nil && ok {
			entries = append(entries, fuse.Dirent{
				Inode: stableInode(d.mount.Label, "latest", "", "/"),
				Name:  "latest",
				Type:  fuse.DT_Link,
			})
		}
	}
	return entries, nil
}

func (d *repoRootDir) Lookup(ctx context.Context, name string) (fusefs.Node, error) {
	switch name {
	case "snapshots":
		return &snapshotsDir{fs: d.fs, mount: d.mount}, nil
	case "latest":
		if !d.mount.ExposeLatest || d.mount.Engine == nil {
			return nil, syscall.ENOENT
		}
		if _, ok, err := d.mount.Engine.LatestSnapshot(ctx); err != nil {
			return nil, mapError(err)
		} else if !ok {
			return nil, syscall.ENOENT
		}
		return &latestSymlinkNode{fs: d.fs, mount: d.mount}, nil
	default:
		return nil, syscall.ENOENT
	}
}

func (d *repoRootDir) Mkdir(ctx context.Context, req *fuse.MkdirRequest) (fusefs.Node, error) {
	return nil, syscall.EROFS
}

func (d *repoRootDir) Create(ctx context.Context, req *fuse.CreateRequest, resp *fuse.CreateResponse) (fusefs.Node, fusefs.Handle, error) {
	return nil, nil, syscall.EROFS
}

func (d *repoRootDir) Remove(ctx context.Context, req *fuse.RemoveRequest) error {
	return syscall.EROFS
}

// --- /<repo>/latest symlink ---

type latestSymlinkNode struct {
	fs    *FuseFS
	mount RepoMount
}

func (n *latestSymlinkNode) journalPath() string { return "/" + n.mount.Label + "/latest" }

func (n *latestSymlinkNode) Attr(ctx context.Context, a *fuse.Attr) error {
	a.Inode = stableInode(n.mount.Label, "latest", "", "/")
	a.Mode = os.ModeSymlink | 0o555
	a.Uid = uint32(os.Getuid())
	a.Gid = uint32(os.Getgid())
	a.Valid = 5 * time.Second
	if n.mount.Engine != nil {
		if snap, ok, err := n.mount.Engine.LatestSnapshot(ctx); err == nil && ok {
			a.Size = uint64(len("snapshots/" + snap.ID))
			a.Mtime = snap.Time
		}
	}
	return nil
}

func (n *latestSymlinkNode) Readlink(ctx context.Context, req *fuse.ReadlinkRequest) (string, error) {
	if n.mount.Engine == nil {
		return "", syscall.EIO
	}
	snap, ok, err := n.mount.Engine.LatestSnapshot(ctx)
	if err != nil {
		return "", mapError(err)
	}
	if !ok {
		return "", syscall.ENOENT
	}
	return "snapshots/" + snap.ID, nil
}

// --- /<repo>/snapshots/ ---

type snapshotsDir struct {
	fs    *FuseFS
	mount RepoMount
}

func (d *snapshotsDir) journalPath() string { return "/" + d.mount.Label + "/snapshots" }

func (d *snapshotsDir) Attr(ctx context.Context, a *fuse.Attr) error {
	a.Inode = stableInode(d.mount.Label, "snapshots", "", "/")
	a.Mode = os.ModeDir | 0o555
	a.Uid = uint32(os.Getuid())
	a.Gid = uint32(os.Getgid())
	a.Mtime = d.fs.startTime
	a.Valid = 5 * time.Second
	return nil
}

func (d *snapshotsDir) ReadDirAll(ctx context.Context) ([]fuse.Dirent, error) {
	if d.mount.Engine == nil {
		return nil, syscall.EIO
	}
	snaps, err := d.mount.Engine.Snapshots(ctx)
	if err != nil {
		return nil, mapError(err)
	}
	out := make([]fuse.Dirent, 0, len(snaps))
	for _, s := range snaps {
		out = append(out, fuse.Dirent{
			Inode: stableInode(d.mount.Label, "snap", s.ID, "/"),
			Name:  s.ID,
			Type:  fuse.DT_Dir,
		})
	}
	return out, nil
}

func (d *snapshotsDir) Lookup(ctx context.Context, name string) (fusefs.Node, error) {
	if d.mount.Engine == nil {
		return nil, syscall.EIO
	}
	snaps, err := d.mount.Engine.Snapshots(ctx)
	if err != nil {
		return nil, mapError(err)
	}
	for _, s := range snaps {
		if s.ID == name {
			return &snapDirNode{
				fs:      d.fs,
				mount:   d.mount,
				snapID:  s.ID,
				relPath: "/",
				modTime: s.Time,
			}, nil
		}
	}
	return nil, syscall.ENOENT
}

func (d *snapshotsDir) Mkdir(ctx context.Context, req *fuse.MkdirRequest) (fusefs.Node, error) {
	return nil, syscall.EROFS
}

func (d *snapshotsDir) Create(ctx context.Context, req *fuse.CreateRequest, resp *fuse.CreateResponse) (fusefs.Node, fusefs.Handle, error) {
	return nil, nil, syscall.EROFS
}

func (d *snapshotsDir) Remove(ctx context.Context, req *fuse.RemoveRequest) error {
	return syscall.EROFS
}

// --- Nodes inside /<repo>/snapshots/<snapID>/ ---

func (f *FuseFS) nodeForEntry(rm RepoMount, snapID string, ent *TreeEntry) fusefs.Node {
	switch ent.Node.Type {
	case "dir":
		return &snapDirNode{
			fs:      f,
			mount:   rm,
			snapID:  snapID,
			relPath: ent.Node.Path,
			mode:    ent.Node.Mode,
			modTime: ent.Node.ModTime,
		}
	case "symlink":
		return &snapSymlinkNode{
			fs:         f,
			mount:      rm,
			snapID:     snapID,
			relPath:    ent.Node.Path,
			linkTarget: ent.Node.LinkTarget,
			modTime:    ent.Node.ModTime,
		}
	default:
		return &snapFileNode{
			fs:      f,
			mount:   rm,
			snapID:  snapID,
			relPath: ent.Node.Path,
			size:    ent.Node.Size,
			mode:    ent.Node.Mode,
			modTime: ent.Node.ModTime,
		}
	}
}

type snapDirNode struct {
	fs      *FuseFS
	mount   RepoMount
	snapID  string
	relPath string
	mode    os.FileMode
	modTime time.Time
}

func (d *snapDirNode) journalPath() string {
	if d.relPath == "/" {
		return "/" + d.mount.Label + "/snapshots/" + d.snapID
	}
	return "/" + d.mount.Label + "/snapshots/" + d.snapID + d.relPath
}

func (d *snapDirNode) Attr(ctx context.Context, a *fuse.Attr) error {
	a.Inode = stableInode(d.mount.Label, "snap", d.snapID, d.relPath)
	perm := d.mode & 0o555
	if perm == 0 {
		perm = 0o555
	}
	a.Mode = os.ModeDir | perm
	a.Uid = uint32(os.Getuid())
	a.Gid = uint32(os.Getgid())
	a.Mtime = d.modTime
	a.Ctime = d.modTime
	a.Valid = 5 * time.Minute
	return nil
}

func (d *snapDirNode) ReadDirAll(ctx context.Context) ([]fuse.Dirent, error) {
	children, err := d.mount.Engine.ReadDirInSnapshot(ctx, d.snapID, d.relPath)
	if err != nil {
		return nil, mapError(err)
	}
	out := make([]fuse.Dirent, 0, len(children))
	for _, c := range children {
		dt := fuse.DT_File
		switch c.Node.Type {
		case "dir":
			dt = fuse.DT_Dir
		case "symlink":
			dt = fuse.DT_Link
		}
		out = append(out, fuse.Dirent{
			Inode: stableInode(d.mount.Label, "snap", d.snapID, c.Node.Path),
			Name:  c.Node.Name,
			Type:  dt,
		})
	}
	return out, nil
}

func (d *snapDirNode) Lookup(ctx context.Context, name string) (fusefs.Node, error) {
	childPath := path.Join(d.relPath, name)
	ent, err := d.mount.Engine.LookupInSnapshot(ctx, d.snapID, childPath)
	if err != nil {
		return nil, mapError(err)
	}
	return d.fs.nodeForEntry(d.mount, d.snapID, ent), nil
}

func (d *snapDirNode) Mkdir(ctx context.Context, req *fuse.MkdirRequest) (fusefs.Node, error) {
	return nil, syscall.EROFS
}

func (d *snapDirNode) Create(ctx context.Context, req *fuse.CreateRequest, resp *fuse.CreateResponse) (fusefs.Node, fusefs.Handle, error) {
	return nil, nil, syscall.EROFS
}

func (d *snapDirNode) Remove(ctx context.Context, req *fuse.RemoveRequest) error {
	return syscall.EROFS
}

func (d *snapDirNode) Rename(ctx context.Context, req *fuse.RenameRequest, newDir fusefs.Node) error {
	return syscall.EROFS
}

type snapFileNode struct {
	fs      *FuseFS
	mount   RepoMount
	snapID  string
	relPath string
	size    int64
	mode    os.FileMode
	modTime time.Time
}

func (n *snapFileNode) journalPath() string {
	return "/" + n.mount.Label + "/snapshots/" + n.snapID + n.relPath
}

func (n *snapFileNode) Attr(ctx context.Context, a *fuse.Attr) error {
	a.Inode = stableInode(n.mount.Label, "snap", n.snapID, n.relPath)
	perm := n.mode & 0o555
	if perm == 0 {
		perm = 0o444
	}
	a.Mode = perm
	a.Size = uint64(n.size)
	a.Uid = uint32(os.Getuid())
	a.Gid = uint32(os.Getgid())
	a.Mtime = n.modTime
	a.Ctime = n.modTime
	a.Valid = 5 * time.Minute
	return nil
}

func (n *snapFileNode) Setattr(ctx context.Context, req *fuse.SetattrRequest, resp *fuse.SetattrResponse) error {
	return syscall.EROFS
}

func (n *snapFileNode) Open(ctx context.Context, req *fuse.OpenRequest, resp *fuse.OpenResponse) (fusefs.Handle, error) {
	if !req.Flags.IsReadOnly() {
		return nil, syscall.EROFS
	}
	resp.Flags |= fuse.OpenKeepCache
	return &snapFileHandle{node: n}, nil
}

type snapFileHandle struct {
	node *snapFileNode
}

func (h *snapFileHandle) Read(ctx context.Context, req *fuse.ReadRequest, resp *fuse.ReadResponse) error {
	data, err := h.node.mount.Engine.ReadFile(ctx, h.node.snapID, h.node.relPath, req.Offset, req.Size)
	if err != nil {
		return mapError(err)
	}
	resp.Data = data
	return nil
}

func (h *snapFileHandle) Write(ctx context.Context, req *fuse.WriteRequest, resp *fuse.WriteResponse) error {
	return syscall.EROFS
}

type snapSymlinkNode struct {
	fs         *FuseFS
	mount      RepoMount
	snapID     string
	relPath    string
	linkTarget string
	modTime    time.Time
}

func (n *snapSymlinkNode) journalPath() string {
	return "/" + n.mount.Label + "/snapshots/" + n.snapID + n.relPath
}

func (n *snapSymlinkNode) Attr(ctx context.Context, a *fuse.Attr) error {
	a.Inode = stableInode(n.mount.Label, "snap", n.snapID, n.relPath)
	a.Mode = os.ModeSymlink | 0o555
	a.Size = uint64(len(n.linkTarget))
	a.Uid = uint32(os.Getuid())
	a.Gid = uint32(os.Getgid())
	a.Mtime = n.modTime
	a.Valid = 5 * time.Minute
	return nil
}

func (n *snapSymlinkNode) Readlink(ctx context.Context, req *fuse.ReadlinkRequest) (string, error) {
	return n.linkTarget, nil
}

func stableInode(repoLabel, kind, snapID, p string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(repoLabel))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(kind))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(snapID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(p))
	v := h.Sum64()
	if v <= 1 {
		v += 2
	}
	return v
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, repo.ErrNotFound) {
		return syscall.ENOENT
	}
	return syscall.EIO
}
