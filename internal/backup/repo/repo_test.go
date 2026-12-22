// SPDX-License-Identifier: Apache-2.0

package repo

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/filmil/infra-fuse/internal/backup/config"
)

func writeFixtureScript(t *testing.T, name, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte("#!/bin/sh\nset -eu\n"+body+"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestResticBackendFixture(t *testing.T) {
	pwFile := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(pwFile, []byte("topsecret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fakeRestic := writeFixtureScript(t, "fake-restic", `
if [ "$RESTIC_PASSWORD_FILE" = "" ]; then echo "missing pw file" >&2; exit 1; fi
case "$1" in
  snapshots)
    echo '[{"id":"abcdef123456","short_id":"abcdef12","time":"2026-12-22T09:00:00Z","hostname":"eph4","paths":["/etc"]}]'
    ;;
  ls)
    echo '{"struct_type":"snapshot","id":"abcdef123456"}'
    echo '{"struct_type":"node","name":"etc","type":"dir","path":"/etc","mode":493,"mtime":"2026-12-22T09:00:00Z"}'
    echo '{"struct_type":"node","name":"hosts","type":"file","path":"/etc/hosts","size":15,"mode":420,"mtime":"2026-12-22T09:00:00Z"}'
    ;;
  dump)
    printf '127.0.0.1 local'
    ;;
  check)
    echo 'no errors were found'
    ;;
esac
`)

	be, err := NewBackend(&config.RepoConfig{
		Name:         "home",
		Format:       config.FormatRestic,
		Repository:   "/srv/restic",
		PasswordFile: pwFile,
		Binary:       fakeRestic,
	})
	if err != nil {
		t.Fatalf("NewBackend: %v", err)
	}
	ctx := context.Background()
	snaps, err := be.ListSnapshots(ctx)
	if err != nil || len(snaps) != 1 || snaps[0].ID != "abcdef12" {
		t.Fatalf("ListSnapshots = (%+v, %v)", snaps, err)
	}
	nodes, err := be.ListTree(ctx, "abcdef12")
	if err != nil || len(nodes) != 2 {
		t.Fatalf("ListTree = (%+v, %v)", nodes, err)
	}
	var buf bytes.Buffer
	if _, err := be.ReadFile(ctx, "abcdef12", "/etc/hosts", &buf); err != nil || buf.String() != "127.0.0.1 local" {
		t.Fatalf("ReadFile = (%q, %v)", buf.String(), err)
	}
	chk, err := be.Check(ctx)
	if err != nil || !chk.OK {
		t.Fatalf("Check = (%+v, %v)", chk, err)
	}
}

func TestBorgBackendFixture(t *testing.T) {
	pwFile := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(pwFile, []byte("borgsecret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fakeBorg := writeFixtureScript(t, "fake-borg", `
if [ "$BORG_PASSPHRASE" != "borgsecret" ]; then echo "bad passphrase" >&2; exit 1; fi
case "$1" in
  list)
    if [ "$2" = "--json" ]; then
      echo '{"archives":[{"name":"daily-2026-12-22","id":"1111","time":"2026-12-22T08:00:00.000000"}]}'
    else
      echo '{"type":"d","path":"srv","size":0,"mtime":"2026-12-22T08:00:00.000000"}'
      echo '{"type":"-","path":"srv/data.txt","size":11,"mtime":"2026-12-22T08:00:00.000000"}'
    fi
    ;;
  extract)
    printf 'borg-backup'
    ;;
  check)
    echo 'repository ok'
    ;;
esac
`)

	be, err := NewBackend(&config.RepoConfig{
		Name:         "work",
		Format:       config.FormatBorg,
		Repository:   "/srv/borg",
		PasswordFile: pwFile,
		Binary:       fakeBorg,
	})
	if err != nil {
		t.Fatalf("NewBackend: %v", err)
	}
	ctx := context.Background()
	snaps, err := be.ListSnapshots(ctx)
	if err != nil || len(snaps) != 1 || snaps[0].ID != "daily-2026-12-22" {
		t.Fatalf("ListSnapshots = (%+v, %v)", snaps, err)
	}
	nodes, err := be.ListTree(ctx, "daily-2026-12-22")
	if err != nil || len(nodes) != 2 {
		t.Fatalf("ListTree = (%+v, %v)", nodes, err)
	}
	var buf bytes.Buffer
	if _, err := be.ReadFile(ctx, "daily-2026-12-22", "/srv/data.txt", &buf); err != nil || buf.String() != "borg-backup" {
		t.Fatalf("ReadFile = (%q, %v)", buf.String(), err)
	}
	chk, err := be.Check(ctx)
	if err != nil || !chk.OK {
		t.Fatalf("Check = (%+v, %v)", chk, err)
	}
}

func TestDiskLRUCacheBoundedEviction(t *testing.T) {
	c, err := NewDiskLRUCache(t.TempDir(), 20)
	if err != nil {
		t.Fatal(err)
	}
	put := func(key, val string) {
		if _, err := c.Put(key, func(dst io.Writer) (int64, error) {
			return io.Copy(dst, strings.NewReader(val))
		}); err != nil {
			t.Fatalf("Put(%s): %v", key, err)
		}
	}
	put("k1", "1234567890") // 10 bytes
	put("k2", "abcdefghij") // 20 bytes total
	if _, ok := c.Get("k1"); !ok {
		t.Fatalf("expected k1 in cache")
	}
	// k1 is now MRU; k2 is LRU. Adding k3 (10 bytes) evicts k2.
	put("k3", "ABCDEFGHIJ")
	if _, ok := c.Get("k2"); ok {
		t.Fatalf("expected LRU entry k2 to be evicted")
	}
	if _, ok := c.Get("k1"); !ok {
		t.Fatalf("expected MRU entry k1 to stay cached")
	}
	if c.TotalBytes() > 20 {
		t.Fatalf("TotalBytes() = %d, want <= 20", c.TotalBytes())
	}
}
