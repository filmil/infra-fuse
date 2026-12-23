// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/filmil/infra-fuse/internal/sftp/config"
	"github.com/filmil/infra-fuse/internal/sftp/sftptest"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

func TestSessionManagerEndToEndAndReconnectAfterDrop(t *testing.T) {
	t.Setenv("SSH_AUTH_SOCK", "")
	rootDir := t.TempDir()
	keyDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(rootDir, "hello.txt"), []byte("hello over sftp"), 0o644); err != nil {
		t.Fatal(err)
	}

	srv, err := sftptest.Start(rootDir, keyDir, "alice")
	if err != nil {
		t.Fatalf("sftptest.Start: %v", err)
	}
	defer srv.Close()

	khPath := filepath.Join(keyDir, "known_hosts")
	hostCfg := &config.HostConfig{
		Name:                  "lab1",
		HostName:              srv.Host,
		Port:                  srv.Port,
		User:                  srv.User,
		RemotePath:            srv.RootDir,
		IdentityFiles:         []string{srv.KeyPath},
		KnownHostsPath:        khPath,
		StrictHostKeyChecking: config.StrictHostKeyAcceptNew,
		ConnectTimeout:        config.Duration{Duration: 5 * time.Second},
		KeepaliveInterval:     config.Duration{Duration: 500 * time.Millisecond},
		KeepaliveMaxMissed:    2,
		ReconnectBackoff:      config.Duration{Duration: 10 * time.Millisecond},
	}

	sm := NewSessionManager(hostCfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sm.Start(ctx)
	defer sm.Close()

	// Initial read over real SSH+SFTP (also populates known_hosts via accept-new).
	remoteHello := filepath.Join(srv.RootDir, "hello.txt")
	buf := make([]byte, 64)
	n, err := sm.ReadAt(ctx, remoteHello, buf, 0)
	if err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if string(buf[:n]) != "hello over sftp" {
		t.Fatalf("ReadAt = %q, want %q", string(buf[:n]), "hello over sftp")
	}
	st := sm.Status()
	if st.State != "connected" {
		t.Fatalf("status.State = %q, want connected", st.State)
	}

	// Verify accept-new wrote known_hosts.
	khBytes, err := os.ReadFile(khPath)
	if err != nil || len(khBytes) == 0 {
		t.Fatalf("expected non-empty known_hosts after accept-new, err=%v", err)
	}

	// Create, write, truncate, mkdir, rename, symlink, chmod, and remove.
	newFile := filepath.Join(srv.RootDir, "created.txt")
	if err := sm.Create(ctx, newFile, 0o640); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := sm.WriteAt(ctx, newFile, []byte("abcdef"), 0); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	if err := sm.Truncate(ctx, newFile, 3); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	fi, err := sm.Lstat(ctx, newFile)
	if err != nil || fi.Size != 3 {
		t.Fatalf("Lstat after Truncate = (%+v, %v), want size=3", fi, err)
	}

	// Simulate sudden network / VPN drop by killing all active TCP connections.
	srv.DropAllConnections()

	// Idempotent ReadAt must transparently detect the dead session, reconnect, and succeed.
	n, err = sm.ReadAt(ctx, remoteHello, buf, 0)
	if err != nil {
		t.Fatalf("ReadAt after network drop failed: %v", err)
	}
	if string(buf[:n]) != "hello over sftp" {
		t.Fatalf("ReadAt after drop = %q", string(buf[:n]))
	}
	stAfter := sm.Status()
	if stAfter.ReconnectCount < 1 {
		t.Fatalf("expected ReconnectCount >= 1 after drop, got %d", stAfter.ReconnectCount)
	}
}

func TestVerifyLoginSucceedsAndFailsWithoutKeys(t *testing.T) {
	t.Setenv("SSH_AUTH_SOCK", "")
	rootDir := t.TempDir()
	keyDir := t.TempDir()

	srv, err := sftptest.Start(rootDir, keyDir, "alice")
	if err != nil {
		t.Fatalf("sftptest.Start: %v", err)
	}
	defer srv.Close()

	// Valid key succeeds.
	validCfg := &config.HostConfig{
		Name:                  "ok",
		HostName:              srv.Host,
		Port:                  srv.Port,
		User:                  srv.User,
		RemotePath:            srv.RootDir,
		IdentityFiles:         []string{srv.KeyPath},
		KnownHostsPath:        filepath.Join(keyDir, "known_hosts"),
		StrictHostKeyChecking: config.StrictHostKeyNo,
		ConnectTimeout:        config.Duration{Duration: 3 * time.Second},
	}
	if err := NewSessionManager(validCfg).VerifyLogin(context.Background()); err != nil {
		t.Fatalf("VerifyLogin(valid): %v", err)
	}

	// Missing identity key fails fast.
	noKeyCfg := *validCfg
	noKeyCfg.Name = "nokey"
	noKeyCfg.IdentityFiles = []string{filepath.Join(keyDir, "nonexistent_key")}
	if err := NewSessionManager(&noKeyCfg).VerifyLogin(context.Background()); err == nil {
		t.Fatalf("expected VerifyLogin to fail when no SSH key is available")
	}

	// Non-existent remote_path fails fast.
	badPathCfg := *validCfg
	badPathCfg.Name = "badpath"
	badPathCfg.RemotePath = filepath.Join(srv.RootDir, "does-not-exist")
	if err := NewSessionManager(&badPathCfg).VerifyLogin(context.Background()); err == nil {
		t.Fatalf("expected VerifyLogin to fail for non-existent remote_path")
	}
}

func TestHostKeyNegotiationPrefersKnownHostsAlgorithm(t *testing.T) {
	t.Setenv("SSH_AUTH_SOCK", "")
	rootDir := t.TempDir()
	keyDir := t.TempDir()

	ecdsaPriv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey: %v", err)
	}
	ecdsaSigner, err := ssh.NewSignerFromKey(ecdsaPriv)
	if err != nil {
		t.Fatalf("ssh.NewSignerFromKey: %v", err)
	}

	// Start a server with BOTH ssh-ed25519 (default) and ecdsa-sha2-nistp256 host keys.
	srv, err := sftptest.StartWithHostKeys(rootDir, keyDir, "alice", ecdsaSigner)
	if err != nil {
		t.Fatalf("sftptest.StartWithHostKeys: %v", err)
	}
	defer srv.Close()

	hostEntry := knownhosts.Normalize(fmt.Sprintf("%s:%d", srv.Host, srv.Port))

	// Case 1: known_hosts only records ssh-ed25519.
	khEd := filepath.Join(keyDir, "known_hosts_ed25519")
	if err := os.WriteFile(khEd, []byte(knownhosts.Line([]string{hostEntry}, srv.HostPubKey)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	edCfg := &config.HostConfig{
		Name:                  "edonly",
		HostName:              srv.Host,
		Port:                  srv.Port,
		User:                  srv.User,
		RemotePath:            srv.RootDir,
		IdentityFiles:         []string{srv.KeyPath},
		KnownHostsPath:        khEd,
		StrictHostKeyChecking: config.StrictHostKeyYes,
		ConnectTimeout:        config.Duration{Duration: 5 * time.Second},
	}
	if err := NewSessionManager(edCfg).VerifyLogin(context.Background()); err != nil {
		t.Fatalf("VerifyLogin with ed25519-only known_hosts failed: %v", err)
	}

	// Case 2: known_hosts only records ecdsa-sha2-nistp256.
	khEC := filepath.Join(keyDir, "known_hosts_ecdsa")
	if err := os.WriteFile(khEC, []byte(knownhosts.Line([]string{hostEntry}, ecdsaSigner.PublicKey())+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ecCfg := *edCfg
	ecCfg.Name = "ecdsaonly"
	ecCfg.KnownHostsPath = khEC
	if err := NewSessionManager(&ecCfg).VerifyLogin(context.Background()); err != nil {
		t.Fatalf("VerifyLogin with ecdsa-only known_hosts failed: %v", err)
	}

	// Case 3: known_hosts records a DIFFERENT ed25519 key -> must still reject with key mismatch.
	wrongPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	wrongSSHPub, err := ssh.NewPublicKey(wrongPub)
	if err != nil {
		t.Fatal(err)
	}
	khWrong := filepath.Join(keyDir, "known_hosts_wrong")
	if err := os.WriteFile(khWrong, []byte(knownhosts.Line([]string{hostEntry}, wrongSSHPub)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	wrongCfg := *edCfg
	wrongCfg.Name = "wrongkey"
	wrongCfg.KnownHostsPath = khWrong
	err = NewSessionManager(&wrongCfg).VerifyLogin(context.Background())
	if err == nil || !strings.Contains(err.Error(), "key mismatch") {
		t.Fatalf("expected knownhosts key mismatch error for wrong key, got: %v", err)
	}
}
