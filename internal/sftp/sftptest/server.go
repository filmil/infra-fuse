// SPDX-License-Identifier: Apache-2.0

// Package sftptest provides an in-process real SSH+SFTP server backed by a
// local directory for testing sftp-fuse end-to-end without network access.
package sftptest

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
)

// Server is an in-process SSH+SFTP server listening on 127.0.0.1.
type Server struct {
	RootDir    string
	Host       string
	Port       int
	User       string
	KeyPath    string
	HostPubKey ssh.PublicKey

	ln       net.Listener
	sshCfg   *ssh.ServerConfig
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	closed   bool
	wg       sync.WaitGroup
}

// Start launches a new in-process SSH+SFTP server serving rootDir and writes
// an authorized client ed25519 private key into keyDir.
func Start(rootDir, keyDir, username string) (*Server, error) {
	return StartWithHostKeys(rootDir, keyDir, username)
}

// StartWithHostKeys behaves like Start and registers any additional host keys
// on the server before accepting connections.
func StartWithHostKeys(rootDir, keyDir, username string, extraHostKeys ...ssh.Signer) (*Server, error) {
	if username == "" {
		username = "testuser"
	}
	// Generate server host key.
	_, hostPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate host key: %w", err)
	}
	hostSigner, err := ssh.NewSignerFromKey(hostPriv)
	if err != nil {
		return nil, fmt.Errorf("host signer: %w", err)
	}

	// Generate client keypair and write OpenSSH private key for SessionManager.
	clientPub, clientPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate client key: %w", err)
	}
	clientSSHPub, err := ssh.NewPublicKey(clientPub)
	if err != nil {
		return nil, fmt.Errorf("client ssh pubkey: %w", err)
	}
	pemBlock, err := ssh.MarshalPrivateKey(clientPriv, "")
	if err != nil {
		return nil, fmt.Errorf("marshal client key: %w", err)
	}
	keyPath := filepath.Join(keyDir, "id_ed25519")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(pemBlock), 0o600); err != nil {
		return nil, fmt.Errorf("write client key: %w", err)
	}

	wantPub := clientSSHPub.Marshal()
	sshCfg := &ssh.ServerConfig{
		PublicKeyCallback: func(conn ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
			if conn.User() != username {
				return nil, fmt.Errorf("unexpected user %q", conn.User())
			}
			if bytes.Equal(key.Marshal(), wantPub) {
				return &ssh.Permissions{}, nil
			}
			return nil, fmt.Errorf("unauthorized key")
		},
	}
	sshCfg.AddHostKey(hostSigner)
	for _, k := range extraHostKeys {
		sshCfg.AddHostKey(k)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen: %w", err)
	}
	tcpAddr := ln.Addr().(*net.TCPAddr)

	s := &Server{
		RootDir:    rootDir,
		Host:       "127.0.0.1",
		Port:       tcpAddr.Port,
		User:       username,
		KeyPath:    keyPath,
		HostPubKey: hostSigner.PublicKey(),
		ln:         ln,
		sshCfg:     sshCfg,
		conns:      make(map[net.Conn]struct{}),
	}
	s.wg.Add(1)
	go s.acceptLoop()
	return s, nil
}

// DropAllConnections forcefully closes all active TCP connections to simulate
// a sudden Wi-Fi or VPN drop while keeping the listener alive for reconnects.
func (s *Server) DropAllConnections() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for c := range s.conns {
		_ = c.Close()
		delete(s.conns, c)
	}
}

// Close shuts down the listener and all active connections.
func (s *Server) Close() error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	err := s.ln.Close()
	s.DropAllConnections()
	s.wg.Wait()
	return err
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		s.wg.Add(1)
		go s.handleConn(conn)
	}
}

func (s *Server) handleConn(rawConn net.Conn) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.conns, rawConn)
		s.mu.Unlock()
		_ = rawConn.Close()
	}()

	sshConn, chans, reqs, err := ssh.NewServerConn(rawConn, s.sshCfg)
	if err != nil {
		return
	}
	defer sshConn.Close()

	// Answer keepalive@openssh.com global requests.
	go func() {
		for req := range reqs {
			if req.WantReply {
				_ = req.Reply(true, nil)
			}
		}
	}()

	for newChan := range chans {
		if newChan.ChannelType() != "session" {
			_ = newChan.Reject(ssh.UnknownChannelType, "unknown channel type")
			continue
		}
		ch, chanReqs, err := newChan.Accept()
		if err != nil {
			continue
		}
		go s.handleSession(ch, chanReqs)
	}
}

func (s *Server) handleSession(ch ssh.Channel, reqs <-chan *ssh.Request) {
	defer ch.Close()
	for req := range reqs {
		if req.Type == "subsystem" && len(req.Payload) >= 4 && string(req.Payload[4:]) == "sftp" {
			_ = req.Reply(true, nil)
			srv, err := sftp.NewServer(ch, sftp.WithServerWorkingDirectory(s.RootDir))
			if err != nil {
				return
			}
			if err := srv.Serve(); err != nil && err != io.EOF {
				_ = srv.Close()
			}
			return
		}
		if req.WantReply {
			_ = req.Reply(false, nil)
		}
	}
}
