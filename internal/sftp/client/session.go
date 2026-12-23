// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/filmil/infra-fuse/internal/sftp/config"
	"github.com/golang/glog"
	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/agent"
	"golang.org/x/crypto/ssh/knownhosts"
)

// SessionManager implements Client over a real SSH+SFTP connection with lazy
// dialing, keepalive heartbeats, bounded dial deadlines, and automatic
// reconnect when the network link drops.
type SessionManager struct {
	cfg *config.HostConfig

	dialMu sync.Mutex

	mu                sync.Mutex
	sshClient         *ssh.Client
	sftpClient        *sftp.Client
	agentConn         net.Conn
	state             string
	connectedSince    time.Time
	lastLatency       time.Duration
	reconnectCount    int64
	keepaliveFailures int64
	lastErr           string
	lastDialAttempt   time.Time
	closed            bool

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewSessionManager creates a disconnected SessionManager for hostCfg.
// Connections are established lazily on first access or asynchronously via Start.
func NewSessionManager(hostCfg *config.HostConfig) *SessionManager {
	return &SessionManager{
		cfg:    hostCfg,
		state:  "disconnected",
		stopCh: make(chan struct{}),
	}
}

// Start launches the background keepalive probe loop and performs a
// non-blocking initial connection probe.
func (m *SessionManager) Start(ctx context.Context) {
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		// Trigger a best-effort initial connect without blocking FUSE mount startup.
		initCtx, cancel := context.WithTimeout(ctx, m.connectTimeout())
		_, _ = m.ensureConnected(initCtx, false)
		cancel()

		interval := m.cfg.KeepaliveInterval.Duration
		if interval <= 0 {
			<-m.stopCh
			return
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		maxMissed := m.cfg.KeepaliveMaxMissed
		if maxMissed <= 0 {
			maxMissed = config.DefaultKeepaliveMaxMissed
		}
		missed := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-m.stopCh:
				return
			case <-ticker.C:
				if m.probeKeepalive(ctx) {
					missed = 0
					continue
				}
				missed++
				if missed >= maxMissed {
					m.dropConnection(fmt.Errorf("missed %d consecutive SSH keepalives", missed))
					missed = 0
				}
			}
		}
	}()
}

func (m *SessionManager) probeKeepalive(ctx context.Context) bool {
	m.mu.Lock()
	sc := m.sshClient
	m.mu.Unlock()
	if sc == nil {
		return true
	}

	start := time.Now()
	timeout := m.connectTimeout()
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	done := make(chan error, 1)
	go func() {
		_, _, err := sc.SendRequest("keepalive@openssh.com", true, nil)
		done <- err
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			m.mu.Lock()
			m.keepaliveFailures++
			m.lastErr = err.Error()
			m.mu.Unlock()
			return false
		}
		m.mu.Lock()
		m.lastLatency = time.Since(start)
		m.mu.Unlock()
		return true
	case <-timer.C:
		m.mu.Lock()
		m.keepaliveFailures++
		m.lastErr = "SSH keepalive timed out"
		m.mu.Unlock()
		return false
	case <-ctx.Done():
		return true
	case <-m.stopCh:
		return true
	}
}

// Close stops keepalive probing and closes any open SSH/SFTP sessions.
func (m *SessionManager) Close() error {
	m.stopOnce.Do(func() {
		close(m.stopCh)
	})
	m.wg.Wait()

	m.mu.Lock()
	m.closed = true
	sftpC := m.sftpClient
	sshC := m.sshClient
	agC := m.agentConn
	m.sftpClient = nil
	m.sshClient = nil
	m.agentConn = nil
	m.state = "disconnected"
	m.mu.Unlock()

	var firstErr error
	if sftpC != nil {
		if err := sftpC.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if sshC != nil {
		if err := sshC.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if agC != nil {
		_ = agC.Close()
	}
	return firstErr
}

// Status returns a thread-safe telemetry snapshot for this host.
func (m *SessionManager) Status() HostStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	return HostStatus{
		Name:              m.cfg.EffectiveMountDir(),
		Address:           m.cfg.Address(),
		RemotePath:        m.cfg.RemotePath,
		State:             m.state,
		ReadOnly:          m.cfg.ReadOnly,
		ConnectedSince:    m.connectedSince,
		LastLatency:       m.lastLatency,
		ReconnectCount:    m.reconnectCount,
		KeepaliveFailures: m.keepaliveFailures,
		LastError:         m.lastErr,
	}
}

func (m *SessionManager) connectTimeout() time.Duration {
	if m.cfg.ConnectTimeout.Duration > 0 {
		return m.cfg.ConnectTimeout.Duration
	}
	return config.DefaultConnectTimeout
}

func (m *SessionManager) dropConnection(cause error) {
	m.mu.Lock()
	sftpC := m.sftpClient
	sshC := m.sshClient
	agC := m.agentConn
	hadConn := sftpC != nil || sshC != nil
	m.sftpClient = nil
	m.sshClient = nil
	m.agentConn = nil
	if hadConn {
		m.reconnectCount++
	}
	if cause != nil {
		m.lastErr = cause.Error()
		m.state = "degraded"
	} else {
		m.state = "disconnected"
	}
	m.connectedSince = time.Time{}
	m.mu.Unlock()

	if sftpC != nil {
		_ = sftpC.Close()
	}
	if sshC != nil {
		_ = sshC.Close()
	}
	if agC != nil {
		_ = agC.Close()
	}
	if hadConn && cause != nil {
		glog.Warningf("sftp-fuse: dropped SSH connection for %s (%s): %v", m.cfg.Name, m.cfg.Address(), cause)
	}
}

func (m *SessionManager) ensureConnected(ctx context.Context, bypassBackoff bool) (*sftp.Client, error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errors.New("sftp session closed")
	}
	if m.sftpClient != nil {
		c := m.sftpClient
		m.mu.Unlock()
		return c, nil
	}
	m.mu.Unlock()

	// Serialize concurrent dials so a foreground FUSE request waits for an
	// in-flight background connect instead of falsely hitting reconnect backoff.
	m.dialMu.Lock()
	defer m.dialMu.Unlock()

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errors.New("sftp session closed")
	}
	if m.sftpClient != nil {
		c := m.sftpClient
		m.mu.Unlock()
		return c, nil
	}
	if !bypassBackoff && m.cfg.ReconnectBackoff.Duration > 0 && !m.lastDialAttempt.IsZero() {
		if since := time.Since(m.lastDialAttempt); since < m.cfg.ReconnectBackoff.Duration {
			lastErr := m.lastErr
			m.mu.Unlock()
			if lastErr != "" {
				return nil, fmt.Errorf("sftp %s backoff (%s): %s", m.cfg.Name, m.cfg.Address(), lastErr)
			}
			return nil, fmt.Errorf("sftp %s reconnect backoff active", m.cfg.Name)
		}
	}
	m.state = "connecting"
	m.mu.Unlock()

	start := time.Now()
	sshClient, sftpClient, agConn, err := m.dial(ctx)
	if err != nil {
		m.mu.Lock()
		m.lastDialAttempt = time.Now()
		m.state = "error"
		m.lastErr = err.Error()
		m.mu.Unlock()
		return nil, err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		_ = sftpClient.Close()
		_ = sshClient.Close()
		if agConn != nil {
			_ = agConn.Close()
		}
		return nil, errors.New("sftp session closed")
	}
	if m.sftpClient != nil {
		// Another goroutine won the dial race; keep the existing connection.
		existing := m.sftpClient
		m.mu.Unlock()
		_ = sftpClient.Close()
		_ = sshClient.Close()
		if agConn != nil {
			_ = agConn.Close()
		}
		return existing, nil
	}
	m.sshClient = sshClient
	m.sftpClient = sftpClient
	m.agentConn = agConn
	m.state = "connected"
	m.connectedSince = time.Now().UTC()
	m.lastLatency = time.Since(start)
	m.lastErr = ""
	m.mu.Unlock()

	glog.Infof("sftp-fuse: connected to %s (%s)", m.cfg.Name, m.cfg.Address())
	return sftpClient, nil
}

// VerifyLogin performs an initial SSH and SFTP login probe against the host,
// verifying that authentication succeeds and the configured remote_path is
// accessible, then closes the probe connection cleanly.
func (m *SessionManager) VerifyLogin(ctx context.Context) error {
	glog.V(1).Infof("sftp-fuse: verifying SSH login for %s (%s)", m.cfg.Name, m.cfg.Address())
	sshClient, sftpClient, agConn, err := m.dial(ctx)
	if err != nil {
		return err
	}
	defer func() {
		_ = sftpClient.Close()
		_ = sshClient.Close()
		if agConn != nil {
			_ = agConn.Close()
		}
	}()
	if m.cfg.RemotePath != "" && m.cfg.RemotePath != "." {
		if _, err := sftpClient.Stat(m.cfg.RemotePath); err != nil {
			return fmt.Errorf("sftp %s remote_path %q: %w", m.cfg.Name, m.cfg.RemotePath, err)
		}
	}
	glog.Infof("sftp-fuse: verified SSH login for %s (%s)", m.cfg.Name, m.cfg.Address())
	return nil
}

func (m *SessionManager) dial(ctx context.Context) (*ssh.Client, *sftp.Client, net.Conn, error) {
	authMethods, agConn, authDiag := m.buildAuthMethods()
	if len(authMethods) == 0 {
		if agConn != nil {
			_ = agConn.Close()
		}
		return nil, nil, nil, fmt.Errorf("sftp %s: no SSH authentication methods available (%s)", m.cfg.Name, authDiag)
	}
	glog.V(1).Infof("sftp-fuse: dialing %s (%s) with %s", m.cfg.Name, m.cfg.Address(), authDiag)

	hostKeyCB, err := m.buildHostKeyCallback()
	if err != nil {
		if agConn != nil {
			_ = agConn.Close()
		}
		return nil, nil, nil, fmt.Errorf("sftp %s: host key setup: %w", m.cfg.Name, err)
	}

	timeout := m.connectTimeout()
	addr := net.JoinHostPort(m.cfg.HostName, strconv.Itoa(m.cfg.Port))
	dialer := &net.Dialer{Timeout: timeout}
	rawConn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		if agConn != nil {
			_ = agConn.Close()
		}
		return nil, nil, nil, fmt.Errorf("sftp %s dial %s: %w", m.cfg.Name, addr, err)
	}

	sshCfg := &ssh.ClientConfig{
		User:            m.cfg.User,
		Auth:            authMethods,
		HostKeyCallback: hostKeyCB,
		Timeout:         timeout,
	}
	if m.cfg.StrictHostKeyChecking != config.StrictHostKeyNo && m.cfg.KnownHostsPath != "" {
		algos := knownHostKeyAlgorithms(m.cfg.KnownHostsPath, addr, rawConn.RemoteAddr())
		if len(algos) > 0 {
			sshCfg.HostKeyAlgorithms = algos
			glog.V(1).Infof("sftp-fuse: %s host key algorithms for %s: %v", m.cfg.Name, addr, algos)
		}
	}

	// Enforce a hard deadline across both SSH handshake and SFTP subsystem open
	// so dead links or stalled servers cannot hang login or reads.
	_ = rawConn.SetDeadline(time.Now().Add(timeout))
	c, chans, reqs, err := ssh.NewClientConn(rawConn, addr, sshCfg)
	if err != nil {
		_ = rawConn.Close()
		if agConn != nil {
			_ = agConn.Close()
		}
		return nil, nil, nil, fmt.Errorf("sftp %s ssh handshake %s: %w", m.cfg.Name, addr, err)
	}

	sshClient := ssh.NewClient(c, chans, reqs)
	sftpClient, err := sftp.NewClient(sshClient)
	if err != nil {
		_ = sshClient.Close()
		if agConn != nil {
			_ = agConn.Close()
		}
		return nil, nil, nil, fmt.Errorf("sftp %s subsystem %s: %w", m.cfg.Name, addr, err)
	}
	_ = rawConn.SetDeadline(time.Time{})
	return sshClient, sftpClient, agConn, nil
}

func (m *SessionManager) buildAuthMethods() ([]ssh.AuthMethod, net.Conn, string) {
	var methods []ssh.AuthMethod
	var agConn net.Conn
	var diag []string

	if sock := os.Getenv("SSH_AUTH_SOCK"); sock != "" {
		conn, err := net.DialTimeout("unix", sock, 2*time.Second)
		if err != nil {
			diag = append(diag, fmt.Sprintf("agent(%s): %v", sock, err))
		} else {
			ag := agent.NewClient(conn)
			signers, serr := ag.Signers()
			if serr != nil {
				_ = conn.Close()
				diag = append(diag, fmt.Sprintf("agent(%s): %v", sock, serr))
			} else if len(signers) == 0 {
				_ = conn.Close()
				diag = append(diag, fmt.Sprintf("agent(%s): 0 keys loaded", sock))
			} else {
				agConn = conn
				methods = append(methods, ssh.PublicKeysCallback(ag.Signers))
				diag = append(diag, fmt.Sprintf("agent(%d keys)", len(signers)))
			}
		}
	} else {
		diag = append(diag, "SSH_AUTH_SOCK unset")
	}

	var signers []ssh.Signer
	var keyErrors []string
	for _, keyPath := range m.cfg.IdentityFiles {
		data, err := os.ReadFile(keyPath)
		if err != nil {
			keyErrors = append(keyErrors, fmt.Sprintf("%s: %v", keyPath, err))
			continue
		}
		signer, err := ssh.ParsePrivateKey(data)
		if err != nil {
			glog.V(1).Infof("sftp-fuse: skipping key %s: %v", keyPath, err)
			keyErrors = append(keyErrors, fmt.Sprintf("%s: %v", keyPath, err))
			continue
		}
		signers = append(signers, signer)
	}
	if len(signers) > 0 {
		methods = append(methods, ssh.PublicKeys(signers...))
		diag = append(diag, fmt.Sprintf("%d identity file(s)", len(signers)))
	} else if len(keyErrors) > 0 {
		diag = append(diag, fmt.Sprintf("no usable identity_files (%s)", strings.Join(keyErrors, "; ")))
	} else {
		diag = append(diag, "no identity_files configured")
	}
	return methods, agConn, strings.Join(diag, ", ")
}

func (m *SessionManager) buildHostKeyCallback() (ssh.HostKeyCallback, error) {
	switch m.cfg.StrictHostKeyChecking {
	case config.StrictHostKeyNo:
		return ssh.InsecureIgnoreHostKey(), nil
	case config.StrictHostKeyAcceptNew:
		return m.acceptNewHostKeyCallback(), nil
	default:
		if m.cfg.KnownHostsPath == "" {
			return nil, errors.New("known_hosts_path is empty with strict_host_key_checking=yes")
		}
		return knownhosts.New(m.cfg.KnownHostsPath)
	}
}

var (
	probeKeyOnce sync.Once
	probePubKey  ssh.PublicKey
)

func dummyHostKey() ssh.PublicKey {
	probeKeyOnce.Do(func() {
		pub, _, err := ed25519.GenerateKey(rand.Reader)
		if err == nil {
			probePubKey, _ = ssh.NewPublicKey(pub)
		}
	})
	return probePubKey
}

// knownHostKeyAlgorithms inspects known_hosts for entries matching addr or
// remoteAddr and returns an ordered HostKeyAlgorithms preference list putting
// the host's already-known key algorithms first (matching OpenSSH's
// order_hostkeyalgs behavior). Without this, golang.org/x/crypto/ssh can
// negotiate an ECDSA or RSA key against a multi-key server when known_hosts
// only holds its ssh-ed25519 key, causing a spurious "knownhosts: key mismatch".
func knownHostKeyAlgorithms(khPath, addr string, remoteAddr net.Addr) []string {
	defaultOrder := []string{
		ssh.CertAlgoED25519v01,
		ssh.KeyAlgoED25519,
		ssh.CertAlgoECDSA256v01,
		ssh.KeyAlgoECDSA256,
		ssh.CertAlgoECDSA384v01,
		ssh.KeyAlgoECDSA384,
		ssh.CertAlgoECDSA521v01,
		ssh.KeyAlgoECDSA521,
		ssh.CertAlgoRSASHA512v01,
		ssh.KeyAlgoRSASHA512,
		ssh.CertAlgoRSASHA256v01,
		ssh.KeyAlgoRSASHA256,
		ssh.CertAlgoRSAv01,
		ssh.KeyAlgoRSA,
	}

	probe := dummyHostKey()
	if probe == nil {
		return defaultOrder
	}
	cb, err := knownhosts.New(khPath)
	if err != nil {
		return defaultOrder
	}
	err = cb(addr, remoteAddr, probe)
	var keyErr *knownhosts.KeyError
	if !errors.As(err, &keyErr) || len(keyErr.Want) == 0 {
		return defaultOrder
	}

	var out []string
	seen := make(map[string]bool)
	add := func(algos ...string) {
		for _, a := range algos {
			if a != "" && !seen[a] {
				seen[a] = true
				out = append(out, a)
			}
		}
	}

	for _, want := range keyErr.Want {
		if want.Key == nil {
			continue
		}
		switch kt := want.Key.Type(); kt {
		case ssh.KeyAlgoED25519:
			add(ssh.CertAlgoED25519v01, ssh.KeyAlgoED25519)
		case ssh.KeyAlgoECDSA256:
			add(ssh.CertAlgoECDSA256v01, ssh.KeyAlgoECDSA256)
		case ssh.KeyAlgoECDSA384:
			add(ssh.CertAlgoECDSA384v01, ssh.KeyAlgoECDSA384)
		case ssh.KeyAlgoECDSA521:
			add(ssh.CertAlgoECDSA521v01, ssh.KeyAlgoECDSA521)
		case ssh.KeyAlgoRSA:
			add(
				ssh.CertAlgoRSASHA512v01, ssh.KeyAlgoRSASHA512,
				ssh.CertAlgoRSASHA256v01, ssh.KeyAlgoRSASHA256,
				ssh.CertAlgoRSAv01, ssh.KeyAlgoRSA,
			)
		default:
			add(kt)
		}
	}
	// Keep standard algorithms as fallbacks so a genuinely changed/removed
	// host key still negotiates and triggers an explicit key mismatch error.
	add(defaultOrder...)
	return out
}

func (m *SessionManager) acceptNewHostKeyCallback() ssh.HostKeyCallback {
	var khMu sync.Mutex
	return func(hostname string, remote net.Addr, key ssh.PublicKey) error {
		khMu.Lock()
		defer khMu.Unlock()
		khPath := m.cfg.KnownHostsPath
		if khPath == "" {
			return nil
		}
		if err := os.MkdirAll(filepath.Dir(khPath), 0o700); err != nil {
			return err
		}
		if _, err := os.Stat(khPath); errors.Is(err, os.ErrNotExist) {
			f, createErr := os.OpenFile(khPath, os.O_CREATE|os.O_WRONLY, 0o600)
			if createErr != nil {
				return createErr
			}
			_ = f.Close()
		}
		cb, err := knownhosts.New(khPath)
		if err != nil {
			return err
		}
		err = cb(hostname, remote, key)
		if err == nil {
			return nil
		}
		var keyErr *knownhosts.KeyError
		if errors.As(err, &keyErr) && len(keyErr.Want) == 0 {
			// Unknown host: persist the host key on first connection.
			line := knownhosts.Line([]string{knownhosts.Normalize(hostname)}, key) + "\n"
			f, openErr := os.OpenFile(khPath, os.O_APPEND|os.O_WRONLY, 0o600)
			if openErr != nil {
				return openErr
			}
			_, writeErr := f.WriteString(line)
			_ = f.Close()
			return writeErr
		}
		return err
	}
}

func (m *SessionManager) withClient(ctx context.Context, idempotent bool, fn func(*sftp.Client) error) error {
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		c, err := m.ensureConnected(ctx, attempt > 0)
		if err != nil {
			return err
		}
		start := time.Now()
		err = fn(c)
		if err == nil {
			m.mu.Lock()
			m.lastLatency = time.Since(start)
			m.lastErr = ""
			m.mu.Unlock()
			return nil
		}
		if !isTransportError(err) {
			return err
		}
		m.dropConnection(err)
		if !idempotent || attempt > 0 {
			return err
		}
	}
	return errors.New("sftp: retry exhausted")
}

func isTransportError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, sftp.ErrSSHFxConnectionLost) || errors.Is(err, sftp.ErrSSHFxNoConnection) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection lost") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "closed network connection")
}

func toFileInfo(fi os.FileInfo) *FileInfo {
	out := &FileInfo{
		Name:      fi.Name(),
		Size:      fi.Size(),
		Mode:      fi.Mode(),
		ModTime:   fi.ModTime(),
		IsDir:     fi.IsDir(),
		IsSymlink: fi.Mode()&os.ModeSymlink != 0,
	}
	if stat, ok := fi.Sys().(*sftp.FileStat); ok && stat != nil {
		out.UID = stat.UID
		out.GID = stat.GID
	}
	return out
}

func (m *SessionManager) Stat(ctx context.Context, remotePath string) (*FileInfo, error) {
	var out *FileInfo
	err := m.withClient(ctx, true, func(c *sftp.Client) error {
		fi, err := c.Stat(remotePath)
		if err != nil {
			return err
		}
		out = toFileInfo(fi)
		return nil
	})
	return out, err
}

func (m *SessionManager) Lstat(ctx context.Context, remotePath string) (*FileInfo, error) {
	var out *FileInfo
	err := m.withClient(ctx, true, func(c *sftp.Client) error {
		fi, err := c.Lstat(remotePath)
		if err != nil {
			return err
		}
		out = toFileInfo(fi)
		return nil
	})
	return out, err
}

func (m *SessionManager) ReadDir(ctx context.Context, remotePath string) ([]*FileInfo, error) {
	var out []*FileInfo
	err := m.withClient(ctx, true, func(c *sftp.Client) error {
		entries, err := c.ReadDir(remotePath)
		if err != nil {
			return err
		}
		out = make([]*FileInfo, 0, len(entries))
		for _, fi := range entries {
			out = append(out, toFileInfo(fi))
		}
		return nil
	})
	return out, err
}

func (m *SessionManager) ReadLink(ctx context.Context, remotePath string) (string, error) {
	var target string
	err := m.withClient(ctx, true, func(c *sftp.Client) error {
		var err error
		target, err = c.ReadLink(remotePath)
		return err
	})
	return target, err
}

func (m *SessionManager) ReadAt(ctx context.Context, remotePath string, buf []byte, off int64) (int, error) {
	var n int
	err := m.withClient(ctx, true, func(c *sftp.Client) error {
		f, err := c.Open(remotePath)
		if err != nil {
			return err
		}
		defer f.Close()
		readN, readErr := f.ReadAt(buf, off)
		if errors.Is(readErr, io.EOF) {
			n = readN
			return nil
		}
		if readErr != nil {
			return readErr
		}
		n = readN
		return nil
	})
	return n, err
}

func (m *SessionManager) WriteAt(ctx context.Context, remotePath string, data []byte, off int64) (int, error) {
	var n int
	err := m.withClient(ctx, false, func(c *sftp.Client) error {
		f, err := c.OpenFile(remotePath, os.O_WRONLY)
		if err != nil {
			return err
		}
		defer f.Close()
		written, writeErr := f.WriteAt(data, off)
		if writeErr != nil {
			return writeErr
		}
		n = written
		return nil
	})
	return n, err
}

func (m *SessionManager) Create(ctx context.Context, remotePath string, perm os.FileMode) error {
	return m.withClient(ctx, false, func(c *sftp.Client) error {
		f, err := c.OpenFile(remotePath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		if perm != 0 {
			_ = c.Chmod(remotePath, perm.Perm())
		}
		return nil
	})
}

func (m *SessionManager) Truncate(ctx context.Context, remotePath string, size int64) error {
	return m.withClient(ctx, false, func(c *sftp.Client) error {
		return c.Truncate(remotePath, size)
	})
}

func (m *SessionManager) Mkdir(ctx context.Context, remotePath string, perm os.FileMode) error {
	return m.withClient(ctx, false, func(c *sftp.Client) error {
		if err := c.Mkdir(remotePath); err != nil {
			return err
		}
		if perm != 0 {
			_ = c.Chmod(remotePath, perm.Perm())
		}
		return nil
	})
}

func (m *SessionManager) Remove(ctx context.Context, remotePath string) error {
	return m.withClient(ctx, false, func(c *sftp.Client) error {
		return c.Remove(remotePath)
	})
}

func (m *SessionManager) RemoveDirectory(ctx context.Context, remotePath string) error {
	return m.withClient(ctx, false, func(c *sftp.Client) error {
		return c.RemoveDirectory(remotePath)
	})
}

func (m *SessionManager) Rename(ctx context.Context, oldPath, newPath string) error {
	return m.withClient(ctx, false, func(c *sftp.Client) error {
		return c.PosixRename(oldPath, newPath)
	})
}

func (m *SessionManager) Symlink(ctx context.Context, target, linkPath string) error {
	return m.withClient(ctx, false, func(c *sftp.Client) error {
		return c.Symlink(target, linkPath)
	})
}

func (m *SessionManager) Chmod(ctx context.Context, remotePath string, mode os.FileMode) error {
	return m.withClient(ctx, false, func(c *sftp.Client) error {
		return c.Chmod(remotePath, mode.Perm())
	})
}

func (m *SessionManager) Chtimes(ctx context.Context, remotePath string, atime, mtime time.Time) error {
	return m.withClient(ctx, false, func(c *sftp.Client) error {
		return c.Chtimes(remotePath, atime, mtime)
	})
}
