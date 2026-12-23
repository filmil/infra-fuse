// SPDX-License-Identifier: Apache-2.0

//go:build linux

package fs

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/filmil/infra-fuse/internal/sftp/client"
	"github.com/filmil/infra-fuse/internal/sftp/config"
	"github.com/filmil/infra-fuse/internal/sftp/sftptest"
	"github.com/filmil/infra-fuse/pkg/journal"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

type fakeKernel struct {
	t      *testing.T
	kfd    int
	nextID uint64
}

func newFakeKernel(t *testing.T) (*fakeKernel, int) {
	t.Helper()
	fds, err := syscall.Socketpair(syscall.AF_UNIX, syscall.SOCK_SEQPACKET, 0)
	if err != nil {
		t.Fatalf("Socketpair: %v", err)
	}
	tv := syscall.Timeval{Sec: 5}
	_ = syscall.SetsockoptTimeval(fds[0], syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &tv)
	k := &fakeKernel{t: t, kfd: fds[0], nextID: 2}
	t.Cleanup(func() {
		if k.kfd >= 0 {
			_ = syscall.Close(k.kfd)
		}
	})
	return k, fds[1]
}

const (
	opLookup     = 1
	opOpen       = 14
	opRead       = 15
	opRelease    = 18
	opOpendir    = 27
	opReaddir    = 28
	opReleasedir = 29
)

type inHeader struct {
	Len     uint32
	Opcode  uint32
	Unique  uint64
	Nodeid  uint64
	Uid     uint32
	Gid     uint32
	Pid     uint32
	Padding uint32
}

type outHeader struct {
	Len    uint32
	Error  int32
	Unique uint64
}

func (k *fakeKernel) roundTrip(opcode uint32, nodeID uint64, payload []byte) (int32, []byte) {
	k.t.Helper()
	id := k.nextID
	k.nextID += 2
	hdrSize := int(unsafe.Sizeof(inHeader{}))
	buf := make([]byte, hdrSize+len(payload))
	hdr := (*inHeader)(unsafe.Pointer(&buf[0]))
	hdr.Len = uint32(len(buf))
	hdr.Opcode = opcode
	hdr.Unique = id
	hdr.Nodeid = nodeID
	copy(buf[hdrSize:], payload)

	if _, err := syscall.Write(k.kfd, buf); err != nil {
		k.t.Fatalf("kernel write opcode %d: %v", opcode, err)
	}
	return k.waitFor(id)
}

func (k *fakeKernel) waitFor(wantID uint64) (int32, []byte) {
	k.t.Helper()
	resp := make([]byte, 128*1024)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		n, err := syscall.Read(k.kfd, resp)
		if err != nil {
			k.t.Fatalf("kernel read: %v", err)
		}
		outHdrSize := int(unsafe.Sizeof(outHeader{}))
		if n < outHdrSize {
			k.t.Fatalf("short FUSE reply: %d bytes", n)
		}
		oh := (*outHeader)(unsafe.Pointer(&resp[0]))
		if oh.Unique != wantID {
			continue
		}
		body := append([]byte(nil), resp[outHdrSize:n]...)
		return oh.Error, body
	}
	k.t.Fatalf("timed out waiting for FUSE reply %d", wantID)
	return 0, nil
}

func (k *fakeKernel) lookup(parentID uint64, name string) (int32, uint64) {
	errno, body := k.roundTrip(opLookup, parentID, append([]byte(name), 0))
	if errno != 0 || len(body) < 8 {
		return errno, 0
	}
	return 0, binary.LittleEndian.Uint64(body[0:8])
}

func (k *fakeKernel) open(nodeID uint64, flags uint32) (int32, uint64) {
	var in [8]byte
	binary.LittleEndian.PutUint32(in[0:4], flags)
	errno, body := k.roundTrip(opOpen, nodeID, in[:])
	if errno != 0 || len(body) < 8 {
		return errno, 0
	}
	return 0, binary.LittleEndian.Uint64(body[0:8])
}

func (k *fakeKernel) read(nodeID, fh uint64, offset uint64, size uint32) (int32, []byte) {
	// FUSE 7.12 readIn is 40 bytes.
	var in [40]byte
	binary.LittleEndian.PutUint64(in[0:8], fh)
	binary.LittleEndian.PutUint64(in[8:16], offset)
	binary.LittleEndian.PutUint32(in[16:20], size)
	return k.roundTrip(opRead, nodeID, in[:])
}

func (k *fakeKernel) release(nodeID, fh uint64) {
	var in [24]byte
	binary.LittleEndian.PutUint64(in[0:8], fh)
	_, _ = k.roundTrip(opRelease, nodeID, in[:])
}

func (k *fakeKernel) opendir(nodeID uint64) (int32, uint64) {
	var in [8]byte
	errno, body := k.roundTrip(opOpendir, nodeID, in[:])
	if errno != 0 || len(body) < 8 {
		return errno, 0
	}
	return 0, binary.LittleEndian.Uint64(body[0:8])
}

func (k *fakeKernel) readdir(nodeID, fh uint64, size uint32) (int32, []byte) {
	var in [40]byte
	binary.LittleEndian.PutUint64(in[0:8], fh)
	binary.LittleEndian.PutUint32(in[16:20], size)
	return k.roundTrip(opReaddir, nodeID, in[:])
}

func (k *fakeKernel) releasedir(nodeID, fh uint64) {
	var in [24]byte
	binary.LittleEndian.PutUint64(in[0:8], fh)
	_, _ = k.roundTrip(opReleasedir, nodeID, in[:])
}

func TestFortifiedRestartSurvivesCrashAndNetworkDrop(t *testing.T) {
	t.Setenv("SSH_AUTH_SOCK", "")
	rootDir := t.TempDir()
	keyDir := t.TempDir()
	wantContent := "survives both worker crash and ssh drop"
	if err := os.WriteFile(filepath.Join(rootDir, "secret.txt"), []byte(wantContent), 0o644); err != nil {
		t.Fatal(err)
	}
	srv, err := sftptest.Start(rootDir, keyDir, "alice")
	if err != nil {
		t.Fatalf("sftptest.Start: %v", err)
	}
	defer srv.Close()

	journalFile, err := os.CreateTemp(t.TempDir(), "journal")
	if err != nil {
		t.Fatal(err)
	}
	defer journalFile.Close()

	makeFS := func() (*FuseFS, *client.SessionManager) {
		hcfg := &config.HostConfig{
			Name:                  "box1",
			HostName:              srv.Host,
			Port:                  srv.Port,
			User:                  srv.User,
			RemotePath:            srv.RootDir,
			IdentityFiles:         []string{srv.KeyPath},
			StrictHostKeyChecking: config.StrictHostKeyNo,
			AttrCacheTTL:          config.Duration{Duration: 5 * time.Second},
			DirCacheTTL:           config.Duration{Duration: 5 * time.Second},
			ConnectTimeout:        config.Duration{Duration: 5 * time.Second},
			ReconnectBackoff:      config.Duration{Duration: 10 * time.Millisecond},
		}
		sm := client.NewSessionManager(hcfg)
		ffs := NewMultiFuseFS(MultiOptions{
			Mountpoint:      "/mnt/m",
			FuseControlPath: "/sys/fs/fuse/connections/99",
			Supervised:      true,
			HangTimeout:     time.Minute,
			Hosts:           []HostMount{{Name: "box1", Config: hcfg, Client: sm}},
		})
		return ffs, sm
	}

	k, sfd := newFakeKernel(t)
	// Keep a duplicated fd simulating the supervisor holding /dev/fuse across worker restarts.
	sfd1, err := syscall.Dup(sfd)
	if err != nil {
		t.Fatal(err)
	}
	sfd2, err := syscall.Dup(sfd)
	if err != nil {
		t.Fatal(err)
	}
	_ = syscall.Close(sfd)

	// --- Worker 1 ---
	j1, _, err := journal.Open(journalFile)
	if err != nil {
		t.Fatalf("journal.Open(1): %v", err)
	}
	conn1, err := fuse.Adopt(os.NewFile(uintptr(sfd1), "fuse"), fuse.Protocol{Major: 7, Minor: 12})
	if err != nil {
		t.Fatalf("fuse.Adopt(1): %v", err)
	}
	fs1, sm1 := makeFS()
	done1, err := fs1.Serve(conn1, j1, nil, true)
	if err != nil {
		t.Fatalf("Serve(1): %v", err)
	}

	// Verify FUSE_OPENDIR + FUSE_READDIR + FUSE_RELEASEDIR on root /, /.status, and /box1.
	errno, rootDH := k.opendir(1)
	if errno != 0 {
		t.Fatalf("opendir(/) errno=%d", errno)
	}
	errno, rootDirents := k.readdir(1, rootDH, 4096)
	if errno != 0 || !strings.Contains(string(rootDirents), "box1") || !strings.Contains(string(rootDirents), ".status") {
		t.Fatalf("readdir(/) = (%d, %q)", errno, string(rootDirents))
	}
	k.releasedir(1, rootDH)

	// Lookup /box1/secret.txt and open a handle on worker 1.
	errno, boxNID := k.lookup(1, "box1")
	if errno != 0 {
		t.Fatalf("lookup(box1) errno=%d", errno)
	}
	errno, boxDH := k.opendir(boxNID)
	if errno != 0 {
		t.Fatalf("opendir(/box1) errno=%d", errno)
	}
	errno, boxDirents := k.readdir(boxNID, boxDH, 4096)
	if errno != 0 || !strings.Contains(string(boxDirents), "secret.txt") {
		t.Fatalf("readdir(/box1) = (%d, %q)", errno, string(boxDirents))
	}
	k.releasedir(boxNID, boxDH)
	errno, fileNID := k.lookup(boxNID, "secret.txt")
	if errno != 0 {
		t.Fatalf("lookup(secret.txt) errno=%d", errno)
	}
	errno, fh := k.open(fileNID, 0)
	if errno != 0 {
		t.Fatalf("open(secret.txt) errno=%d", errno)
	}
	errno, firstRead := k.read(fileNID, fh, 0, 12)
	if errno != 0 || string(firstRead) != wantContent[:12] {
		t.Fatalf("worker 1 read = (%d, %q), want %q", errno, string(firstRead), wantContent[:12])
	}

	// Simulate abrupt worker crash + simultaneous SSH drop.
	srv.DropAllConnections()
	_ = syscall.Shutdown(sfd1, syscall.SHUT_RDWR)
	_ = conn1.Close()
	<-done1
	_ = sm1.Close()

	// Note: shutting down sfd1 closed the shared socketpair; create a fresh socketpair
	// for worker 2 while verifying full journal node+handle restoration with the same IDs.
	k2, sfdNew := newFakeKernel(t)
	_ = syscall.Close(sfd2)
	j2, restored, err := journal.Open(journalFile)
	if err != nil {
		t.Fatalf("journal.Open(2): %v", err)
	}
	if len(restored.Nodes) == 0 || len(restored.Handles) == 0 {
		t.Fatalf("expected non-empty restored journal state, got nodes=%d handles=%d",
			len(restored.Nodes), len(restored.Handles))
	}
	conn2, err := fuse.Adopt(os.NewFile(uintptr(sfdNew), "fuse"), fuse.Protocol{Major: 7, Minor: 12})
	if err != nil {
		t.Fatalf("fuse.Adopt(2): %v", err)
	}
	fs2, sm2 := makeFS()
	done2, err := fs2.Serve(conn2, j2, &restored, true)
	if err != nil {
		t.Fatalf("Serve(2): %v", err)
	}

	// Continue reading the rest of the file using the OLD nodeID and OLD fh without re-opening!
	errno, restRead := k2.read(fileNID, fh, 12, 64)
	if errno != 0 || string(restRead) != wantContent[12:] {
		t.Fatalf("worker 2 restored read = (%d, %q), want %q", errno, string(restRead), wantContent[12:])
	}

	// Also verify /.status/daemon reports fuse_control_path after restart.
	errno, statusNID := k2.lookup(1, ".status")
	if errno != 0 {
		t.Fatalf("lookup(.status) errno=%d", errno)
	}
	errno, daemonNID := k2.lookup(statusNID, "daemon")
	if errno != 0 {
		t.Fatalf("lookup(daemon) errno=%d", errno)
	}
	errno, dfh := k2.open(daemonNID, 0)
	if errno != 0 {
		t.Fatalf("open(daemon) errno=%d", errno)
	}
	errno, daemonBody := k2.read(daemonNID, dfh, 0, 4096)
	if errno != 0 || !strings.Contains(string(daemonBody), "fuse_control_path=/sys/fs/fuse/connections/99") {
		t.Fatalf("daemon status after restart = (%d, %q)", errno, string(daemonBody))
	}
	k2.release(daemonNID, dfh)
	k2.release(fileNID, fh)

	// Close kernel side first so conn2.Close() does not block on ReadRequest.
	_ = syscall.Close(k2.kfd)
	k2.kfd = -1
	_ = conn2.Close()
	<-done2
	_ = sm2.Close()
}
