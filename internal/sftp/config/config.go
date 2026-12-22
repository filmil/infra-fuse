// SPDX-License-Identifier: Apache-2.0

// Package config loads and resolves XDG configuration and OpenSSH host
// settings for sftp-fuse.
package config

import (
	"errors"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
)

const (
	// StrictHostKeyYes enforces known_hosts verification and rejects unknown hosts.
	StrictHostKeyYes = "yes"
	// StrictHostKeyAcceptNew records unknown host keys in known_hosts on first
	// connect and rejects mismatched keys for known hosts.
	StrictHostKeyAcceptNew = "accept-new"
	// StrictHostKeyNo disables host key verification (for ephemeral hosts only).
	StrictHostKeyNo = "no"

	// DefaultAttrCacheTTL is the default metadata attribute cache TTL.
	DefaultAttrCacheTTL = 5 * time.Second
	// DefaultDirCacheTTL is the default directory listing cache TTL.
	DefaultDirCacheTTL = 5 * time.Second
	// DefaultConnectTimeout is the default TCP/SSH dial timeout.
	DefaultConnectTimeout = 15 * time.Second
	// DefaultKeepaliveInterval is the default SSH keepalive probe interval.
	DefaultKeepaliveInterval = 15 * time.Second
	// DefaultKeepaliveMaxMissed is the default consecutive missed keepalives
	// before tearing down a stalled connection.
	DefaultKeepaliveMaxMissed = 3
	// DefaultReconnectBackoff is the default minimum backoff between reconnect attempts.
	DefaultReconnectBackoff = 2 * time.Second
	// DefaultSSHPort is the default SSH TCP port.
	DefaultSSHPort = 22
	// DefaultRemotePath mounts the remote login directory by default.
	DefaultRemotePath = "."
)

// Duration wraps time.Duration for TOML string decoding (such as "5s" or "1m").
type Duration struct {
	time.Duration
}

// UnmarshalText parses a Go duration string.
func (d *Duration) UnmarshalText(text []byte) error {
	s := strings.TrimSpace(string(text))
	if s == "" {
		d.Duration = 0
		return nil
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	d.Duration = parsed
	return nil
}

// MarshalText formats the duration as a Go duration string.
func (d Duration) MarshalText() ([]byte, error) {
	return []byte(d.Duration.String()), nil
}

// SSHSection selects hosts directly from ~/.ssh/config without repeating host
// definitions in config.toml.
type SSHSection struct {
	// Allowlist lists ~/.ssh/config Host aliases to mount automatically.
	Allowlist []string `toml:"allowlist"`
}

// Config holds top-level sftp-fuse settings and per-host definitions.
type Config struct {
	// AttrCacheTTL sets the default attribute cache TTL across all hosts.
	AttrCacheTTL Duration `toml:"attr_cache_ttl"`
	// DirCacheTTL sets the default directory listing cache TTL across all hosts.
	DirCacheTTL Duration `toml:"dir_cache_ttl"`
	// ConnectTimeout sets the default TCP and SSH handshake timeout.
	ConnectTimeout Duration `toml:"connect_timeout"`
	// KeepaliveInterval sets how often SSH keepalive probes run (0 disables).
	KeepaliveInterval Duration `toml:"keepalive_interval"`
	// KeepaliveMaxMissed sets how many missed keepalives trigger disconnect.
	KeepaliveMaxMissed int `toml:"keepalive_max_missed"`
	// ReconnectBackoff sets the minimum delay before retrying a failed dial.
	ReconnectBackoff Duration `toml:"reconnect_backoff"`
	// KnownHostsPath sets the default OpenSSH known_hosts file path.
	KnownHostsPath string `toml:"known_hosts_path"`
	// StrictHostKeyChecking controls host key verification ("yes", "accept-new", "no").
	StrictHostKeyChecking string `toml:"strict_host_key_checking"`
	// SSHConfigPath overrides ~/.ssh/config for resolving host aliases.
	SSHConfigPath string `toml:"ssh_config_path"`
	// ReadOnly mounts all hosts read-only when true.
	ReadOnly bool `toml:"read_only"`
	// SSH configures automatic host allowlisting from ~/.ssh/config.
	SSH SSHSection `toml:"ssh"`
	// Hosts defines explicit host mounts keyed by mount directory name.
	Hosts map[string]*HostConfig `toml:"hosts"`
}

// HostConfig defines connection and mount parameters for one remote SSH host.
type HostConfig struct {
	// Name is the host key from config or ~/.ssh/config.
	Name string `toml:"-"`
	// MountSubdir overrides the subdirectory name exposed under the mount root
	// for this host (defaults to Name).
	MountSubdir string `toml:"mount_subdir"`
	// HostName is the DNS hostname or IP address to dial.
	HostName string `toml:"hostname"`
	// Port is the SSH TCP port (defaults to 22).
	Port int `toml:"port"`
	// User is the SSH login username.
	User string `toml:"user"`
	// RemotePath is the remote directory exposed at <mountpoint>/<name>/.
	RemotePath string `toml:"remote_path"`
	// IdentityFiles lists private key paths tried after the SSH agent.
	IdentityFiles []string `toml:"identity_files"`
	// KnownHostsPath overrides the global known_hosts file path for this host.
	KnownHostsPath string `toml:"known_hosts_path"`
	// StrictHostKeyChecking overrides the global host key policy for this host.
	StrictHostKeyChecking string `toml:"strict_host_key_checking"`
	// ReadOnly mounts this host read-only when true.
	ReadOnly bool `toml:"read_only"`
	// AttrCacheTTL overrides the global attribute cache TTL when > 0.
	AttrCacheTTL Duration `toml:"attr_cache_ttl"`
	// DirCacheTTL overrides the global directory cache TTL when > 0.
	DirCacheTTL Duration `toml:"dir_cache_ttl"`
	// ConnectTimeout overrides the global dial timeout when > 0.
	ConnectTimeout Duration `toml:"connect_timeout"`
	// KeepaliveInterval overrides the global keepalive interval when > 0.
	KeepaliveInterval Duration `toml:"keepalive_interval"`
	// KeepaliveMaxMissed overrides the global keepalive miss threshold when > 0.
	KeepaliveMaxMissed int `toml:"keepalive_max_missed"`
	// ReconnectBackoff overrides the global reconnect backoff when > 0.
	ReconnectBackoff Duration `toml:"reconnect_backoff"`
}

// Default returns a Config populated with recommended defaults.
func Default() *Config {
	return &Config{
		AttrCacheTTL:          Duration{DefaultAttrCacheTTL},
		DirCacheTTL:           Duration{DefaultDirCacheTTL},
		ConnectTimeout:        Duration{DefaultConnectTimeout},
		KeepaliveInterval:     Duration{DefaultKeepaliveInterval},
		KeepaliveMaxMissed:    DefaultKeepaliveMaxMissed,
		ReconnectBackoff:      Duration{DefaultReconnectBackoff},
		KnownHostsPath:        "~/.ssh/known_hosts",
		StrictHostKeyChecking: StrictHostKeyYes,
		SSHConfigPath:         "~/.ssh/config",
		Hosts:                 make(map[string]*HostConfig),
	}
}

// DefaultConfigDir returns the XDG configuration directory for sftp-fuse.
func DefaultConfigDir() string {
	if xdg := os.Getenv("XDG_CONFIG_HOME"); xdg != "" {
		return filepath.Join(xdg, "infra-fuse", "sftp")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return filepath.Join(".config", "infra-fuse", "sftp")
	}
	return filepath.Join(home, ".config", "infra-fuse", "sftp")
}

// DefaultConfigPath returns the primary XDG configuration file path for sftp-fuse.
func DefaultConfigPath() string {
	return filepath.Join(DefaultConfigDir(), "config.toml")
}

// ExpandPath expands a leading "~" or "~/" against the current user's home directory.
func ExpandPath(p string) string {
	if p == "" {
		return ""
	}
	if p == "~" {
		if home, err := os.UserHomeDir(); err == nil {
			return home
		}
		return p
	}
	if strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

// DiscoverConfigPaths returns all .toml configuration files in dir.
// When config.toml exists, it is listed first so global defaults apply before
// additional host configuration files, which follow in alphabetical order.
// Returns nil, nil when dir does not exist.
func DiscoverConfigPaths(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading sftp-fuse config directory %s: %w", dir, err)
	}
	var primary string
	var others []string
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".toml") {
			continue
		}
		full := filepath.Join(dir, name)
		info, err := os.Stat(full)
		if err != nil || info.IsDir() {
			continue
		}
		if name == "config.toml" {
			primary = full
		} else {
			others = append(others, full)
		}
	}
	sort.Strings(others)
	var out []string
	if primary != "" {
		out = append(out, primary)
	}
	out = append(out, others...)
	return out, nil
}

// Load reads and validates a single TOML configuration file at path.
func Load(path string) (*Config, error) {
	return LoadMultiple([]string{path})
}

// LoadMultiple loads and merges one or more TOML configuration files (or
// directories of .toml files) into a single validated Config. Top-level fields
// defined in later files override earlier ones without resetting omitted
// fields. SSH allowlists are combined in order without duplicates. Host
// definitions across files are merged and duplicate host keys are rejected.
func LoadMultiple(paths []string) (*Config, error) {
	expanded, err := expandConfigPaths(paths)
	if err != nil {
		return nil, err
	}
	if len(expanded) == 0 {
		return Default(), nil
	}

	merged := Default()
	seenAllow := make(map[string]bool)
	hostSource := make(map[string]string)

	for _, path := range expanded {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		part := Default()
		md, err := toml.Decode(string(data), part)
		if err != nil {
			return nil, fmt.Errorf("parsing sftp-fuse config %s: %w", path, err)
		}
		if undecoded := md.Undecoded(); len(undecoded) > 0 {
			return nil, fmt.Errorf("unknown keys in sftp-fuse config %s: %v", path, undecoded)
		}

		if md.IsDefined("attr_cache_ttl") {
			merged.AttrCacheTTL = part.AttrCacheTTL
		}
		if md.IsDefined("dir_cache_ttl") {
			merged.DirCacheTTL = part.DirCacheTTL
		}
		if md.IsDefined("connect_timeout") {
			merged.ConnectTimeout = part.ConnectTimeout
		}
		if md.IsDefined("keepalive_interval") {
			merged.KeepaliveInterval = part.KeepaliveInterval
		}
		if md.IsDefined("keepalive_max_missed") {
			merged.KeepaliveMaxMissed = part.KeepaliveMaxMissed
		}
		if md.IsDefined("reconnect_backoff") {
			merged.ReconnectBackoff = part.ReconnectBackoff
		}
		if md.IsDefined("known_hosts_path") {
			merged.KnownHostsPath = part.KnownHostsPath
		}
		if md.IsDefined("strict_host_key_checking") {
			merged.StrictHostKeyChecking = part.StrictHostKeyChecking
		}
		if md.IsDefined("ssh_config_path") {
			merged.SSHConfigPath = part.SSHConfigPath
		}
		if md.IsDefined("read_only") {
			merged.ReadOnly = part.ReadOnly
		}

		for _, name := range part.SSH.Allowlist {
			if !seenAllow[name] {
				seenAllow[name] = true
				merged.SSH.Allowlist = append(merged.SSH.Allowlist, name)
			}
		}

		var partNames []string
		for name := range part.Hosts {
			partNames = append(partNames, name)
		}
		sort.Strings(partNames)
		for _, name := range partNames {
			if prev, exists := hostSource[name]; exists {
				return nil, fmt.Errorf("duplicate host %q defined in both %s and %s", name, prev, path)
			}
			hostSource[name] = path
			merged.Hosts[name] = part.Hosts[name]
		}
	}

	if err := merged.Validate(); err != nil {
		return nil, fmt.Errorf("invalid sftp-fuse config %s: %w", strings.Join(expanded, ", "), err)
	}
	return merged, nil
}

func expandConfigPaths(paths []string) ([]string, error) {
	var out []string
	seen := make(map[string]bool)
	add := func(p string) {
		if p == "" || seen[p] {
			return
		}
		seen[p] = true
		out = append(out, p)
	}
	for _, raw := range paths {
		p := ExpandPath(strings.TrimSpace(raw))
		if p == "" {
			continue
		}
		info, err := os.Stat(p)
		if err != nil {
			return nil, err
		}
		if info.IsDir() {
			found, err := DiscoverConfigPaths(p)
			if err != nil {
				return nil, err
			}
			for _, f := range found {
				add(f)
			}
			continue
		}
		add(p)
	}
	return out, nil
}

// LoadOrDefault loads path if it exists, or returns Default() when missing.
func LoadOrDefault(path string) (*Config, bool, error) {
	cfg, err := Load(path)
	if errors.Is(err, os.ErrNotExist) {
		return Default(), false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return cfg, true, nil
}

// Validate checks configuration invariants across global and per-host settings.
func (c *Config) Validate() error {
	if err := validateStrictHostKey(c.StrictHostKeyChecking); err != nil {
		return err
	}
	if c.AttrCacheTTL.Duration < 0 {
		return errors.New("attr_cache_ttl must be >= 0")
	}
	if c.DirCacheTTL.Duration < 0 {
		return errors.New("dir_cache_ttl must be >= 0")
	}
	if c.ConnectTimeout.Duration < 0 {
		return errors.New("connect_timeout must be >= 0")
	}
	if c.KeepaliveInterval.Duration < 0 {
		return errors.New("keepalive_interval must be >= 0")
	}
	if c.KeepaliveMaxMissed < 0 {
		return errors.New("keepalive_max_missed must be >= 0")
	}
	if c.ReconnectBackoff.Duration < 0 {
		return errors.New("reconnect_backoff must be >= 0")
	}
	for name, h := range c.Hosts {
		if err := validateHostName(name); err != nil {
			return err
		}
		if h == nil {
			continue
		}
		if h.MountSubdir != "" {
			if err := validateHostName(h.MountSubdir); err != nil {
				return fmt.Errorf("host %q mount_subdir: %w", name, err)
			}
		}
		if h.Port < 0 || h.Port > 65535 {
			return fmt.Errorf("host %q: invalid port %d", name, h.Port)
		}
		if h.StrictHostKeyChecking != "" {
			if err := validateStrictHostKey(h.StrictHostKeyChecking); err != nil {
				return fmt.Errorf("host %q: %w", name, err)
			}
		}
	}
	for _, name := range c.SSH.Allowlist {
		if err := validateHostName(name); err != nil {
			return fmt.Errorf("ssh.allowlist: %w", err)
		}
	}
	return nil
}

func validateStrictHostKey(policy string) error {
	switch policy {
	case "", StrictHostKeyYes, StrictHostKeyAcceptNew, StrictHostKeyNo:
		return nil
	default:
		return fmt.Errorf("strict_host_key_checking must be yes, accept-new, or no (got %q)", policy)
	}
}

func validateHostName(name string) error {
	if name == "" {
		return errors.New("host name cannot be empty")
	}
	if strings.Contains(name, "/") || name == "." || name == ".." {
		return fmt.Errorf("invalid host mount name %q", name)
	}
	switch name {
	case ".status", "README.md", "AGENTS.md":
		return fmt.Errorf("host name %q conflicts with reserved mount root entry", name)
	}
	return nil
}

// ResolveHosts resolves the final list of HostConfig entries to mount by
// layering explicit TOML definitions, ~/.ssh/config entries, and global defaults.
// When cliHosts is non-empty, only those host names are mounted.
func ResolveHosts(cfg *Config, cliHosts []string, sshCfg *SSHConfig) ([]*HostConfig, error) {
	if cfg == nil {
		cfg = Default()
	}
	var names []string
	seen := make(map[string]bool)
	addName := func(n string) error {
		n = strings.TrimSpace(n)
		if n == "" || seen[n] {
			return nil
		}
		if err := validateHostName(n); err != nil {
			return err
		}
		seen[n] = true
		names = append(names, n)
		return nil
	}

	if len(cliHosts) > 0 {
		for _, n := range cliHosts {
			if err := addName(n); err != nil {
				return nil, err
			}
		}
	} else {
		for _, n := range cfg.SSH.Allowlist {
			if err := addName(n); err != nil {
				return nil, err
			}
		}
		var cfgNames []string
		for n := range cfg.Hosts {
			cfgNames = append(cfgNames, n)
		}
		sort.Strings(cfgNames)
		for _, n := range cfgNames {
			if err := addName(n); err != nil {
				return nil, err
			}
		}
	}

	curUser := currentUsername()
	out := make([]*HostConfig, 0, len(names))
	seenDirs := make(map[string]string, len(names))
	for _, name := range names {
		h := resolveSingleHost(name, cfg, sshCfg, curUser)
		dir := h.EffectiveMountDir()
		if err := validateHostName(dir); err != nil {
			return nil, fmt.Errorf("host %q mount_subdir: %w", name, err)
		}
		if prev, dup := seenDirs[dir]; dup {
			return nil, fmt.Errorf("duplicate mount_subdir %q for hosts %q and %q", dir, prev, name)
		}
		seenDirs[dir] = name
		out = append(out, h)
	}
	return out, nil
}

func resolveSingleHost(name string, cfg *Config, sshCfg *SSHConfig, curUser string) *HostConfig {
	res := &HostConfig{
		Name:                  name,
		HostName:              name,
		Port:                  DefaultSSHPort,
		User:                  curUser,
		RemotePath:            DefaultRemotePath,
		KnownHostsPath:        ExpandPath(cfg.KnownHostsPath),
		StrictHostKeyChecking: cfg.StrictHostKeyChecking,
		ReadOnly:              cfg.ReadOnly,
		AttrCacheTTL:          cfg.AttrCacheTTL,
		DirCacheTTL:           cfg.DirCacheTTL,
		ConnectTimeout:        cfg.ConnectTimeout,
		KeepaliveInterval:     cfg.KeepaliveInterval,
		KeepaliveMaxMissed:    cfg.KeepaliveMaxMissed,
		ReconnectBackoff:      cfg.ReconnectBackoff,
	}
	if res.StrictHostKeyChecking == "" {
		res.StrictHostKeyChecking = StrictHostKeyYes
	}

	// Layer 1: ~/.ssh/config entry.
	var sshIDs []string
	if sshCfg != nil {
		entry := sshCfg.Resolve(name)
		if entry.HostName != "" {
			res.HostName = entry.HostName
		}
		if entry.Port > 0 {
			res.Port = entry.Port
		}
		if entry.User != "" {
			res.User = entry.User
		}
		if entry.KnownHostsFile != "" {
			res.KnownHostsPath = ExpandPath(entry.KnownHostsFile)
		}
		if entry.StrictHostKeyChecking != "" {
			res.StrictHostKeyChecking = entry.StrictHostKeyChecking
		}
		for _, id := range entry.IdentityFiles {
			sshIDs = append(sshIDs, ExpandPath(id))
		}
	}

	// Layer 2: Explicit [hosts.<name>] overrides from config.toml.
	var cfgIDs []string
	if h := cfg.Hosts[name]; h != nil {
		if s := strings.TrimSpace(h.MountSubdir); s != "" {
			res.MountSubdir = s
		}
		if h.HostName != "" {
			res.HostName = h.HostName
		}
		if h.Port > 0 {
			res.Port = h.Port
		}
		if h.User != "" {
			res.User = h.User
		}
		if h.RemotePath != "" {
			res.RemotePath = h.RemotePath
		}
		if h.KnownHostsPath != "" {
			res.KnownHostsPath = ExpandPath(h.KnownHostsPath)
		}
		if h.StrictHostKeyChecking != "" {
			res.StrictHostKeyChecking = h.StrictHostKeyChecking
		}
		if h.ReadOnly {
			res.ReadOnly = true
		}
		if h.AttrCacheTTL.Duration > 0 {
			res.AttrCacheTTL = h.AttrCacheTTL
		}
		if h.DirCacheTTL.Duration > 0 {
			res.DirCacheTTL = h.DirCacheTTL
		}
		if h.ConnectTimeout.Duration > 0 {
			res.ConnectTimeout = h.ConnectTimeout
		}
		if h.KeepaliveInterval.Duration > 0 {
			res.KeepaliveInterval = h.KeepaliveInterval
		}
		if h.KeepaliveMaxMissed > 0 {
			res.KeepaliveMaxMissed = h.KeepaliveMaxMissed
		}
		if h.ReconnectBackoff.Duration > 0 {
			res.ReconnectBackoff = h.ReconnectBackoff
		}
		for _, id := range h.IdentityFiles {
			cfgIDs = append(cfgIDs, ExpandPath(id))
		}
	}

	// Combine identity files: explicit config first, then ssh config, then standard defaults.
	seenID := make(map[string]bool)
	addID := func(p string) {
		p = strings.TrimSpace(p)
		if p == "" || seenID[p] {
			return
		}
		seenID[p] = true
		res.IdentityFiles = append(res.IdentityFiles, p)
	}
	for _, p := range cfgIDs {
		addID(p)
	}
	for _, p := range sshIDs {
		addID(p)
	}
	for _, def := range []string{"~/.ssh/id_ed25519", "~/.ssh/id_ecdsa", "~/.ssh/id_rsa"} {
		addID(ExpandPath(def))
	}
	return res
}

// EffectiveMountDir returns MountSubdir when configured, or Name otherwise.
func (h *HostConfig) EffectiveMountDir() string {
	if s := strings.TrimSpace(h.MountSubdir); s != "" {
		return s
	}
	return h.Name
}

// Address formats the host's user@hostname:port connection string.
func (h *HostConfig) Address() string {
	return fmt.Sprintf("%s@%s:%d", h.User, h.HostName, h.Port)
}

func currentUsername() string {
	if u, err := user.Current(); err == nil && u.Username != "" {
		return u.Username
	}
	if env := os.Getenv("USER"); env != "" {
		return env
	}
	return "root"
}
