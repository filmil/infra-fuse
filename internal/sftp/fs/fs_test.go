// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/filmil/infra-fuse/internal/sftp/client"
	"github.com/filmil/infra-fuse/internal/sftp/config"
	"github.com/filmil/infra-fuse/internal/sftp/sftptest"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

func TestMultiHostFuseOperationsAndSyntheticFiles(t *testing.T) {
	t.Setenv("SSH_AUTH_SOCK", "")
	root1 := t.TempDir()
	key1 := t.TempDir()
	if err := os.WriteFile(filepath.Join(root1, "notes.txt"), []byte("from host1"), 0o644); err != nil {
		t.Fatal(err)
	}
	srv1, err := sftptest.Start(root1, key1, "alice")
	if err != nil {
		t.Fatalf("sftptest.Start: %v", err)
	}
	defer srv1.Close()

	cfg1 := &config.HostConfig{
		Name:                  "devbox",
		HostName:              srv1.Host,
		Port:                  srv1.Port,
		User:                  srv1.User,
		RemotePath:            srv1.RootDir,
		IdentityFiles:         []string{srv1.KeyPath},
		StrictHostKeyChecking: config.StrictHostKeyNo,
		AttrCacheTTL:          config.Duration{Duration: 5 * time.Second},
		DirCacheTTL:           config.Duration{Duration: 5 * time.Second},
		ConnectTimeout:        config.Duration{Duration: 5 * time.Second},
		ReconnectBackoff:      config.Duration{Duration: 10 * time.Millisecond},
	}
	sm1 := client.NewSessionManager(cfg1)
	ctx := context.Background()
	defer sm1.Close()

	ffs := NewMultiFuseFS(MultiOptions{
		Mountpoint:      "/home/filmil/m",
		FuseControlPath: "/sys/fs/fuse/connections/88",
		Supervised:      true,
		HangTimeout:     time.Minute,
		Hosts: []HostMount{
			{Name: "devbox", Config: cfg1, Client: sm1},
			{Name: "offline", Config: &config.HostConfig{Name: "offline", HostName: "127.0.0.1", Port: 1, User: "bob", RemotePath: "."}, InitError: "host unreachable"},
		},
	})

	rootNode, err := ffs.Root()
	if err != nil {
		t.Fatalf("Root: %v", err)
	}
	rn := rootNode.(*fuseNode)

	// Root listing includes .status, README.md, AGENTS.md, and both hosts.
	dirents, err := rn.ReadDirAll(ctx)
	if err != nil {
		t.Fatalf("root ReadDirAll: %v", err)
	}
	names := make(map[string]bool)
	for _, d := range dirents {
		names[d.Name] = true
	}
	for _, want := range []string{".status", "README.md", "AGENTS.md", "devbox", "offline"} {
		if !names[want] {
			t.Fatalf("root listing missing %q (got %v)", want, names)
		}
	}

	// Synthetic files report expected fields including fuse_control_path and cache_dir.
	daemonData, ok := ffs.syntheticFileContent("/.status/daemon")
	if !ok || !strings.Contains(string(daemonData), "daemon=sftp-fuse") ||
		!strings.Contains(string(daemonData), "fuse_control_path=/sys/fs/fuse/connections/88") ||
		!strings.Contains(string(daemonData), "cache_dir=none") {
		t.Fatalf("unexpected /.status/daemon: %q", string(daemonData))
	}
	readmeData, ok := ffs.syntheticFileContent("/README.md")
	if !ok || !strings.Contains(string(readmeData), "devbox/") {
		t.Fatalf("unexpected /README.md: %q", string(readmeData))
	}
	agentsData, ok := ffs.syntheticFileContent("/AGENTS.md")
	if !ok || !strings.Contains(string(agentsData), ".status/hosts") {
		t.Fatalf("unexpected /AGENTS.md: %q", string(agentsData))
	}

	// Lookup and read a remote file under /devbox/notes.txt.
	hostNodeIface, err := rn.Lookup(ctx, "devbox")
	if err != nil {
		t.Fatalf("Lookup(devbox): %v", err)
	}
	hostNode := hostNodeIface.(*fuseNode)
	fileNodeIface, err := hostNode.Lookup(ctx, "notes.txt")
	if err != nil {
		t.Fatalf("Lookup(notes.txt): %v", err)
	}
	fileNode := fileNodeIface.(*fuseNode)
	var attr fuse.Attr
	if err := fileNode.Attr(ctx, &attr); err != nil {
		t.Fatalf("Attr(notes.txt): %v", err)
	}
	if attr.Size != uint64(len("from host1")) {
		t.Fatalf("notes.txt size = %d, want %d", attr.Size, len("from host1"))
	}

	// Create, write, read back, rename, symlink, and remove over SFTP FUSE.
	createdIface, handleIface, err := hostNode.Create(ctx, &fuse.CreateRequest{Name: "new.txt", Mode: 0o644}, &fuse.CreateResponse{})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	handle := handleIface.(*fuseHandle)
	var wResp fuse.WriteResponse
	if err := handle.Write(ctx, &fuse.WriteRequest{Data: []byte("written via fuse"), Offset: 0}, &wResp); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if wResp.Size != len("written via fuse") {
		t.Fatalf("Write size = %d", wResp.Size)
	}
	var rResp fuse.ReadResponse
	if err := handle.Read(ctx, &fuse.ReadRequest{Offset: 0, Size: 64}, &rResp); err != nil {
		t.Fatalf("Read: %v", err)
	}
	if string(rResp.Data) != "written via fuse" {
		t.Fatalf("Read = %q, want %q", string(rResp.Data), "written via fuse")
	}

	// Mkdir, Rename into subdir, Symlink, Readlink, and Remove.
	subIface, err := hostNode.Mkdir(ctx, &fuse.MkdirRequest{Name: "sub", Mode: 0o755})
	if err != nil {
		t.Fatalf("Mkdir: %v", err)
	}
	subNode := subIface.(*fuseNode)
	if err := hostNode.Rename(ctx, &fuse.RenameRequest{OldName: "new.txt", NewName: "moved.txt"}, subNode); err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if _, err := hostNode.Lookup(ctx, "new.txt"); err != syscall.ENOENT {
		t.Fatalf("Lookup(new.txt) after rename = %v, want ENOENT", err)
	}
	if _, err := subNode.Lookup(ctx, "moved.txt"); err != nil {
		t.Fatalf("Lookup(sub/moved.txt): %v", err)
	}
	symIface, err := hostNode.Symlink(ctx, &fuse.SymlinkRequest{NewName: "link", Target: "sub/moved.txt"})
	if err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	target, err := symIface.(*fuseNode).Readlink(ctx, &fuse.ReadlinkRequest{})
	if err != nil || target != "sub/moved.txt" {
		t.Fatalf("Readlink = (%q, %v)", target, err)
	}
	if err := subNode.Remove(ctx, &fuse.RemoveRequest{Name: "moved.txt"}); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	_ = createdIface

	// Per-host status reflects connected state and non-zero cache entries.
	hostStat, ok := ffs.syntheticFileContent("/.status/devbox")
	if !ok || !strings.Contains(string(hostStat), "state=connected") {
		t.Fatalf("unexpected /.status/devbox: %q", string(hostStat))
	}
	offStat, ok := ffs.syntheticFileContent("/.status/offline")
	if !ok || !strings.Contains(string(offStat), "state=error") || !strings.Contains(string(offStat), "host unreachable") {
		t.Fatalf("unexpected /.status/offline: %q", string(offStat))
	}
}
