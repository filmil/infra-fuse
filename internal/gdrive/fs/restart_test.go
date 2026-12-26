// SPDX-License-Identifier: Apache-2.0

//go:build linux

package fs

import (
	"encoding/binary"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/filmil/infra-fuse/internal/gdrive/cache"
	"github.com/filmil/infra-fuse/internal/gdrive/config"
	"github.com/filmil/infra-fuse/internal/gdrive/driveapi"
	"github.com/filmil/infra-fuse/pkg/journal"
	"github.com/filmil/infra-fuse/third_party/fuse"
)

// fakeKernel speaks raw FUSE 7.12 binary wire frames over an AF_UNIX
// SOCK_SEQPACKET socketpair to verify full crash-restart recovery and
// multi-account root entries without requiring /dev/fuse or root privileges.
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
	opLookup  = 1
	opOpen    = 14
	opRead    = 15
	opWrite   = 16
	opRelease = 18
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
			// Skip synthetic EIO replies emitted by AbortLost for earlier IDs.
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

func (k *fakeKernel) readSmallFile(parentID uint64, name string) string {
	k.t.Helper()
	errno, nid := k.lookup(parentID, name)
	if errno != 0 {
		k.t.Fatalf("lookup(%d, %q) errno=%d", parentID, name, errno)
	}
	openReq := make([]byte, 8)
	binary.LittleEndian.PutUint32(openReq[0:4], syscall.O_RDONLY)
	errno, body := k.roundTrip(opOpen, nid, openReq)
	if errno != 0 || len(body) < 8 {
		k.t.Fatalf("open(%q) errno=%d", name, errno)
	}
	hid := binary.LittleEndian.Uint64(body[0:8])

	readReq := make([]byte, 40)
	binary.LittleEndian.PutUint64(readReq[0:8], hid)
	binary.LittleEndian.PutUint64(readReq[8:16], 0)
	binary.LittleEndian.PutUint32(readReq[16:20], 16384)
	errno, data := k.roundTrip(opRead, nid, readReq)
	if errno != 0 {
		k.t.Fatalf("read(%q) errno=%d", name, errno)
	}

	relReq := make([]byte, 24)
	binary.LittleEndian.PutUint64(relReq[0:8], hid)
	_, _ = k.roundTrip(opRelease, nid, relReq)
	return string(data)
}

func TestMultiAccountRootStatusAndCrashRestart(t *testing.T) {
	cacheDir1 := t.TempDir()
	cacheDir2 := t.TempDir()

	cfg1 := config.Default(false)
	cfg1.CacheDirectory = cacheDir1
	cfg1.MetadataCacheTime = 300

	cfg2 := config.Default(false)
	cfg2.CacheDirectory = cacheDir2
	cfg2.MetadataCacheTime = 300

	fake1 := driveapi.NewFakeClient()
	fake1.SeedFile(&driveapi.File{
		ID:       "drive-doc-1",
		Name:     "persist.txt",
		MimeType: "text/plain",
		Parents:  []string{"root"},
	}, []byte("initial-content"))

	fake2 := driveapi.NewFakeClient()
	fake2.SeedFile(&driveapi.File{
		ID:       "work-doc-1",
		Name:     "plan.txt",
		MimeType: "text/plain",
		Parents:  []string{"root"},
	}, []byte("work-data"))

	// Shared journal file simulating supervisor's memfd across child restarts.
	jfile, err := os.CreateTemp(t.TempDir(), "memfd-journal-*")
	if err != nil {
		t.Fatalf("CreateTemp journal: %v", err)
	}
	defer jfile.Close()

	nextReqID := uint64(2)

	startServer := func(adopted bool) (*fakeKernel, func()) {
		kernel, srvFD := newFakeKernel(t)
		kernel.nextID = nextReqID

		st1, err := cache.Open(cache.Options{CacheDir: cacheDir1, InMemory: true, BusyTimeoutMS: 5000})
		if err != nil {
			t.Fatalf("cache.Open 1: %v", err)
		}
		st2, err := cache.Open(cache.Options{CacheDir: cacheDir2, InMemory: true, BusyTimeoutMS: 5000})
		if err != nil {
			t.Fatalf("cache.Open 2: %v", err)
		}
		mb1 := cache.NewMemoryBuffers(cfg1.MemoryBufferSize, cfg1.MaxMemoryCacheSize, 0, false)
		mb2 := cache.NewMemoryBuffers(cfg2.MemoryBufferSize, cfg2.MaxMemoryCacheSize, 0, false)

		eng1 := NewEngine(EngineOptions{
			Label:      "filmil@gmail.com",
			ConfigPath: "/home/filmil/.gdfuse/filmil@gmail.com/config",
			Config:     cfg1,
			Store:      st1,
			MemBuf:     mb1,
			Client:     fake1,
			Mountpoint: "/mnt/g/filmil@gmail.com",
		})
		eng2 := NewEngine(EngineOptions{
			Label:      "work@example.com",
			ConfigPath: "/home/filmil/.gdfuse/work@example.com/config",
			Config:     cfg2,
			Store:      st2,
			MemBuf:     mb2,
			Client:     fake2,
			Mountpoint: "/mnt/g/work@example.com",
		})

		ffs := NewMultiFuseFS(MultiOptions{
			Mountpoint:      "/mnt/g",
			FuseControlPath: "/sys/fs/fuse/connections/42",
			CacheDir:        "/var/cache/gdfuse",
			Supervised:      adopted,
			HangTimeout:     time.Minute,
			Accounts: []AccountMount{
				{Label: "filmil@gmail.com", Engine: eng1, ConfigPath: "/home/filmil/.gdfuse/filmil@gmail.com/config", CacheDir: cacheDir1},
				{Label: "work@example.com", Engine: eng2, ConfigPath: "/home/filmil/.gdfuse/work@example.com/config", CacheDir: cacheDir2},
			},
		})

		conn, err := fuse.Adopt(os.NewFile(uintptr(srvFD), "/dev/fuse"), fuse.Protocol{Major: 7, Minor: 12})
		if err != nil {
			t.Fatalf("fuse.Adopt: %v", err)
		}
		j, st, err := journal.Open(jfile)
		if err != nil {
			t.Fatalf("journal.Open: %v", err)
		}
		var restored *journal.State
		if len(st.Nodes) > 0 {
			restored = &st
		}
		done, err := ffs.Serve(conn, j, restored, adopted)
		if err != nil {
			t.Fatalf("FuseFS.Serve: %v", err)
		}
		stop := func() {
			nextReqID = kernel.nextID
			_ = syscall.Close(kernel.kfd)
			kernel.kfd = -1
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Errorf("server did not stop after EOF")
			}
			_ = conn.Close()
			mb1.Close()
			mb2.Close()
			_ = st1.Close()
			_ = st2.Close()
		}
		return kernel, stop
	}

	// --- Child #1: verify root README.md, AGENTS.md, .status/*, and both accounts ---
	kernel1, stop1 := startServer(false)

	// 1. Supervisor probe at root returns ENOENT immediately from memory.
	if errno, _ := kernel1.lookup(1, "._gdrive-fuse-probe"); errno != -int32(syscall.ENOENT) {
		t.Fatalf("probe lookup errno = %d, want -ENOENT", errno)
	}

	// 2. Read synthetic README.md and AGENTS.md at root.
	readme := kernel1.readSmallFile(1, "README.md")
	for _, want := range []string{"gdrive-fuse", "filmil@gmail.com", "work@example.com", ".status/"} {
		if !strings.Contains(readme, want) {
			t.Errorf("root README.md missing %q:\n%s", want, readme)
		}
	}
	agents := kernel1.readSmallFile(1, "AGENTS.md")
	for _, want := range []string{"AI Agents", ".status/accounts", "filmil@gmail.com", "EXDEV"} {
		if !strings.Contains(agents, want) {
			t.Errorf("root AGENTS.md missing %q:\n%s", want, agents)
		}
	}

	// 3. Read synthetic .status/ files.
	errno, statusDirID := kernel1.lookup(1, ".status")
	if errno != 0 {
		t.Fatalf("lookup .status failed: errno=%d", errno)
	}
	daemonStatus := kernel1.readSmallFile(statusDirID, "daemon")
	if !strings.Contains(daemonStatus, "daemon=gdrive-fuse") ||
		!strings.Contains(daemonStatus, "accounts_count=2") ||
		!strings.Contains(daemonStatus, "fuse_control_path=/sys/fs/fuse/connections/42") ||
		!strings.Contains(daemonStatus, "cache_dir=/var/cache/gdfuse") {
		t.Errorf("unexpected .status/daemon:\n%s", daemonStatus)
	}
	accountsStatus := kernel1.readSmallFile(statusDirID, "accounts")
	if !strings.Contains(accountsStatus, "filmil@gmail.com\tready") || !strings.Contains(accountsStatus, "work@example.com\tready") {
		t.Errorf("unexpected .status/accounts:\n%s", accountsStatus)
	}
	acct1Status := kernel1.readSmallFile(statusDirID, "filmil@gmail.com")
	if !strings.Contains(acct1Status, "account=filmil@gmail.com") || !strings.Contains(acct1Status, "state=ready") {
		t.Errorf("unexpected .status/filmil@gmail.com:\n%s", acct1Status)
	}

	// 4. Verify second account serves its own isolated tree.
	errno, workRootID := kernel1.lookup(1, "work@example.com")
	if errno != 0 {
		t.Fatalf("lookup work@example.com failed: errno=%d", errno)
	}
	if got := kernel1.readSmallFile(workRootID, "plan.txt"); got != "work-data" {
		t.Fatalf("work@example.com/plan.txt = %q, want work-data", got)
	}

	// 5. Lookup /filmil@gmail.com/persist.txt, open RW, write without closing, then crash!
	errno, acct1RootID := kernel1.lookup(1, "filmil@gmail.com")
	if errno != 0 {
		t.Fatalf("lookup filmil@gmail.com failed: errno=%d", errno)
	}
	errno, fileNodeID := kernel1.lookup(acct1RootID, "persist.txt")
	if errno != 0 {
		t.Fatalf("lookup persist.txt failed: errno=%d", errno)
	}

	openReq := make([]byte, 8)
	binary.LittleEndian.PutUint32(openReq[0:4], syscall.O_RDWR)
	errno, body := kernel1.roundTrip(opOpen, fileNodeID, openReq)
	if errno != 0 || len(body) < 8 {
		t.Fatalf("open persist.txt failed: errno=%d", errno)
	}
	handleID := binary.LittleEndian.Uint64(body[0:8])

	writeData := []byte("SURVIVED-CRASH!")
	writeReq := make([]byte, 40+len(writeData))
	binary.LittleEndian.PutUint64(writeReq[0:8], handleID)
	binary.LittleEndian.PutUint64(writeReq[8:16], 0)
	binary.LittleEndian.PutUint32(writeReq[16:20], uint32(len(writeData)))
	copy(writeReq[40:], writeData)
	errno, _ = kernel1.roundTrip(opWrite, fileNodeID, writeReq)
	if errno != 0 {
		t.Fatalf("write failed: errno=%d", errno)
	}

	// Abruptly kill Child #1 without FUSE_RELEASE!
	stop1()

	// --- Child #2: adopt connection and replay multi-account journal ---
	kernel2, stop2 := startServer(true)
	defer stop2()

	// Supervisor probe triggers AbortLost on the new child.
	if errno, _ := kernel2.lookup(1, "._gdrive-fuse-probe"); errno != -int32(syscall.ENOENT) {
		t.Fatalf("post-restart probe errno = %d, want -ENOENT", errno)
	}

	// Verify FinishRestoredWrites uploaded the dirty write to account 1's Drive.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if b, ok := fake1.Content("drive-doc-1"); ok && string(b) == "SURVIVED-CRASH!" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if b, ok := fake1.Content("drive-doc-1"); !ok || string(b) != "SURVIVED-CRASH!" {
		t.Fatalf("FinishRestoredWrites did not upload dirty write: got (%q, %v)", string(b), ok)
	}

	// Continue reading through the EXACT SAME NodeID and HandleID from before the crash!
	readReq := make([]byte, 40)
	binary.LittleEndian.PutUint64(readReq[0:8], handleID)
	binary.LittleEndian.PutUint64(readReq[8:16], 0)
	binary.LittleEndian.PutUint32(readReq[16:20], 64)
	errno, body = kernel2.roundTrip(opRead, fileNodeID, readReq)
	if errno != 0 {
		t.Fatalf("post-restart read on old handleID failed: errno=%d", errno)
	}
	if string(body) != "SURVIVED-CRASH!" {
		t.Fatalf("post-restart read = %q, want %q", string(body), "SURVIVED-CRASH!")
	}

	relReq := make([]byte, 24)
	binary.LittleEndian.PutUint64(relReq[0:8], handleID)
	if errno, _ := kernel2.roundTrip(opRelease, fileNodeID, relReq); errno != 0 {
		t.Fatalf("post-restart release failed: errno=%d", errno)
	}
}
