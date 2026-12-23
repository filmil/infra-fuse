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

	"github.com/filmil/infra-fuse/internal/dropbox/config"
	"github.com/filmil/infra-fuse/internal/gdrive/cache"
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
	opWrite      = 16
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
	rbuf := make([]byte, 1<<16)
	for {
		n, err := syscall.Read(k.kfd, rbuf)
		if err != nil {
			k.t.Fatalf("kernel read opcode %d: %v", opcode, err)
		}
		if n < int(unsafe.Sizeof(outHeader{})) {
			k.t.Fatalf("short fuse reply: %d", n)
		}
		out := (*outHeader)(unsafe.Pointer(&rbuf[0]))
		if out.Unique == id {
			body := make([]byte, n-int(unsafe.Sizeof(outHeader{})))
			copy(body, rbuf[unsafe.Sizeof(outHeader{}):n])
			return out.Error, body
		}
	}
}

func (k *fakeKernel) lookup(parent uint64, name string) uint64 {
	errCode, body := k.roundTrip(opLookup, parent, append([]byte(name), 0))
	if errCode != 0 {
		k.t.Fatalf("LOOKUP(%d, %q) error = %d", parent, name, errCode)
	}
	return binary.LittleEndian.Uint64(body[:8])
}

func (k *fakeKernel) open(nodeID uint64, flags uint32) uint64 {
	var p [8]byte
	binary.LittleEndian.PutUint32(p[0:4], flags)
	errCode, body := k.roundTrip(opOpen, nodeID, p[:])
	if errCode != 0 {
		k.t.Fatalf("OPEN(%d) error = %d", nodeID, errCode)
	}
	return binary.LittleEndian.Uint64(body[:8])
}

func (k *fakeKernel) read(nodeID, fh uint64, offset uint64, size uint32) []byte {
	var p [40]byte
	binary.LittleEndian.PutUint64(p[0:8], fh)
	binary.LittleEndian.PutUint64(p[8:16], offset)
	binary.LittleEndian.PutUint32(p[16:20], size)
	errCode, body := k.roundTrip(opRead, nodeID, p[:])
	if errCode != 0 {
		k.t.Fatalf("READ(%d, fh=%d) error = %d", nodeID, fh, errCode)
	}
	return body
}

func (k *fakeKernel) write(nodeID, fh uint64, offset uint64, data []byte) uint32 {
	p := make([]byte, 40+len(data))
	binary.LittleEndian.PutUint64(p[0:8], fh)
	binary.LittleEndian.PutUint64(p[8:16], offset)
	binary.LittleEndian.PutUint32(p[16:20], uint32(len(data)))
	copy(p[40:], data)
	errCode, body := k.roundTrip(opWrite, nodeID, p)
	if errCode != 0 {
		k.t.Fatalf("WRITE(%d, fh=%d) error = %d", nodeID, fh, errCode)
	}
	return binary.LittleEndian.Uint32(body[:4])
}

func (k *fakeKernel) opendir(nodeID uint64) uint64 {
	var p [8]byte
	errCode, body := k.roundTrip(opOpendir, nodeID, p[:])
	if errCode != 0 {
		k.t.Fatalf("OPENDIR(%d) error = %d", nodeID, errCode)
	}
	return binary.LittleEndian.Uint64(body[:8])
}

func (k *fakeKernel) readdir(nodeID, fh uint64, size uint32) []byte {
	var p [40]byte
	binary.LittleEndian.PutUint64(p[0:8], fh)
	binary.LittleEndian.PutUint32(p[16:20], size)
	errCode, body := k.roundTrip(opReaddir, nodeID, p[:])
	if errCode != 0 {
		k.t.Fatalf("READDIR(%d, fh=%d) error = %d", nodeID, fh, errCode)
	}
	return body
}

func (k *fakeKernel) releasedir(nodeID, fh uint64) {
	var p [24]byte
	binary.LittleEndian.PutUint64(p[0:8], fh)
	_, _ = k.roundTrip(opReleasedir, nodeID, p[:])
}

func TestRestartPreservesOpenHandlesAndFlushesDirtyCache(t *testing.T) {
	fake := newFakeDropboxClient()
	cacheDir := t.TempDir()
	jFile, err := os.CreateTemp(t.TempDir(), "journal")
	if err != nil {
		t.Fatal(err)
	}
	defer jFile.Close()

	makeFS := func() (*FuseFS, *Engine) {
		store, err := cache.Open(cache.Options{CacheDir: cacheDir, Backend: cache.BackendSnapshot})
		if err != nil {
			t.Fatal(err)
		}
		acct := &config.AccountConfig{
			Name:                 "personal",
			CacheDir:             cacheDir,
			MetadataCacheTimeSec: 60,
			MetadataCacheBackend: cache.BackendSnapshot,
			MaxCacheSizeMB:       16,
		}
		eng := NewEngine(EngineOptions{Account: acct, Store: store, Client: fake})
		ffs := NewMultiFuseFS(MultiOptions{
			Mountpoint: "/tmp/dbx",
			Accounts:   []AccountMount{{Label: "personal", Engine: eng, CacheDir: cacheDir}},
			Supervised: true,
		})
		return ffs, eng
	}

	// Generation 1: open file, write without flushing, then simulate worker crash.
	k1, sfd1 := newFakeKernel(t)
	conn1, err := fuse.Adopt(os.NewFile(uintptr(sfd1), "fuse1"), fuse.Protocol{Major: 7, Minor: 12})
	if err != nil {
		t.Fatalf("Adopt 1: %v", err)
	}
	j1, _, err := journal.Open(jFile)
	if err != nil {
		t.Fatalf("journal.Open 1: %v", err)
	}
	ffs1, eng1 := makeFS()
	done1, err := ffs1.Serve(conn1, j1, nil, true)
	if err != nil {
		t.Fatalf("Serve 1: %v", err)
	}

	// Verify FUSE_OPENDIR + FUSE_READDIR on root / and /personal.
	rootDH := k1.opendir(1)
	if got := string(k1.readdir(1, rootDH, 4096)); !strings.Contains(got, "personal") || !strings.Contains(got, ".status") {
		t.Fatalf("readdir(/) = %q", got)
	}
	k1.releasedir(1, rootDH)

	acctNode := k1.lookup(1, "personal")
	acctDH := k1.opendir(acctNode)
	if got := string(k1.readdir(acctNode, acctDH, 4096)); !strings.Contains(got, "hello.txt") {
		t.Fatalf("readdir(/personal) = %q", got)
	}
	k1.releasedir(acctNode, acctDH)
	fileNode := k1.lookup(acctNode, "hello.txt")
	fh := k1.open(fileNode, uint32(fuse.OpenReadWrite))
	if got := string(k1.read(fileNode, fh, 0, 64)); got != "hello dropbox" {
		t.Fatalf("gen1 read = %q", got)
	}
	if n := k1.write(fileNode, fh, 0, []byte("CRASH-SAFE!!!")); n != 13 {
		t.Fatalf("gen1 write = %d, want 13", n)
	}

	// Simulate sudden crash before Flush/Release.
	_ = syscall.Close(k1.kfd)
	k1.kfd = -1
	_ = conn1.Close()
	<-done1
	eng1.Shutdown()

	// Generation 2: adopt new socketpair with replayed journal.
	k2, sfd2 := newFakeKernel(t)
	conn2, err := fuse.Adopt(os.NewFile(uintptr(sfd2), "fuse2"), fuse.Protocol{Major: 7, Minor: 12})
	if err != nil {
		t.Fatalf("Adopt 2: %v", err)
	}
	j2, restored, err := journal.Open(jFile)
	if err != nil {
		t.Fatalf("journal.Open 2: %v", err)
	}
	ffs2, eng2 := makeFS()
	defer eng2.Shutdown()
	done2, err := ffs2.Serve(conn2, j2, &restored, true)
	if err != nil {
		t.Fatalf("Serve 2: %v", err)
	}

	// Wait briefly for FinishRestoredWrites to upload the dirty cache file.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		fake.mu.Lock()
		remote := string(fake.files["/hello.txt"])
		fake.mu.Unlock()
		if remote == "CRASH-SAFE!!!" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	fake.mu.Lock()
	remote := string(fake.files["/hello.txt"])
	fake.mu.Unlock()
	if remote != "CRASH-SAFE!!!" {
		t.Fatalf("expected restored dirty write uploaded to remote, got %q", remote)
	}

	// Existing nodeID and handleID from gen1 continue reading seamlessly.
	gotAfter := string(k2.read(fileNode, fh, 0, 64))
	if !strings.HasPrefix(gotAfter, "CRASH-SAFE!!!") {
		t.Fatalf("gen2 read with preserved handle = %q", gotAfter)
	}

	_ = syscall.Close(k2.kfd)
	k2.kfd = -1
	_ = conn2.Close()
	<-done2
}
