// SPDX-License-Identifier: Apache-2.0

// Package config loads, merges, and validates XDG configuration files for
// webdav-fuse.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
)

const (
	// DefaultMetadataCacheTimeSec is the default TTL in seconds for cached WebDAV metadata.
	DefaultMetadataCacheTimeSec = 30
	// DefaultMaxCacheSizeMB is the default disk content cache limit in MiB.
	DefaultMaxCacheSizeMB = 512
	// DefaultLargeFileThresholdMB is the default streaming threshold in MiB.
	DefaultLargeFileThresholdMB = 16
	// DefaultMemoryBufferSize is the default streaming block size (1 MiB).
	DefaultMemoryBufferSize = 1048576
	// DefaultMaxMemoryCacheSize is the default streaming memory pool cap (10 MiB).
	DefaultMaxMemoryCacheSize = 10485760
	// DefaultReadAheadBuffers is the default sequential prefetch block count.
	DefaultReadAheadBuffers = 3
	// DefaultCacheLRUEntries is the default sqlite-lru entry cap.
	DefaultCacheLRUEntries = 10000
	// DefaultConnectTimeoutSec is the default HTTP dial timeout in seconds.
	DefaultConnectTimeoutSec = 15
	// DefaultMaxRetries is the default retry count on transient HTTP errors.
	DefaultMaxRetries = 4
	// DefaultTokenHelperTimeoutSec is the default timeout for token/password helpers.
	DefaultTokenHelperTimeoutSec = 30
	// DefaultTokenHelperTTLSec is the default cache TTL for plain-text helper tokens.
	DefaultTokenHelperTTLSec = 3000
)

// Config holds top-level defaults and per-endpoint WebDAV mount definitions.
type Config struct {
	// MetadataCacheTimeSec sets the default metadata TTL in seconds.
	MetadataCacheTimeSec int `toml:"metadata_cache_time_sec"`
	// MetadataCacheBackend selects the shared metadata cache backend
	// ("sqlite", "snapshot", or "sqlite-lru").
	MetadataCacheBackend string `toml:"metadata_cache_backend"`
	// MetadataCacheLRUEntries caps in-memory rows for sqlite-lru.
	MetadataCacheLRUEntries int `toml:"metadata_cache_lru_entries"`
	// MaxCacheSizeMB caps the local disk content cache per endpoint in MiB.
	MaxCacheSizeMB int `toml:"max_cache_size_mb"`
	// StreamLargeFiles streams files larger than LargeFileThresholdMB via Range reads.
	StreamLargeFiles bool `toml:"stream_large_files"`
	// LargeFileThresholdMB sets the size threshold in MiB for streaming reads.
	LargeFileThresholdMB int `toml:"large_file_threshold_mb"`
	// MemoryBufferSize sets the streaming buffer block size in bytes (>= 131072).
	MemoryBufferSize int `toml:"memory_buffer_size"`
	// MaxMemoryCacheSize sets total streaming memory pool bytes (>= MemoryBufferSize).
	MaxMemoryCacheSize int `toml:"max_memory_cache_size"`
	// ReadAheadBuffers sets the number of sequential blocks prefetched during streaming.
	ReadAheadBuffers int `toml:"read_ahead_buffers"`
	// ConnectTimeoutSec sets HTTP connect timeout in seconds.
	ConnectTimeoutSec int `toml:"connect_timeout_sec"`
	// MaxRetries caps retries on transient HTTP 429/5xx errors.
	MaxRetries int `toml:"max_retries"`
	// ReadOnly mounts all WebDAV endpoints read-only when true.
	ReadOnly bool `toml:"read_only"`
	// Mounts maps logical mount keys to WebDAV endpoint configurations.
	Mounts map[string]*MountConfig `toml:"mounts"`
}

// MountConfig defines connection, auth, caching, and mount parameters for one
// WebDAV endpoint.
type MountConfig struct {
	// Name is the logical key from [mounts.<name>].
	Name string `toml:"-"`
	// MountSubdir overrides the subdirectory name exposed under the mount root.
	MountSubdir string `toml:"mount_subdir"`
	// URL is the base WebDAV endpoint URL (for example "https://dav.example.com/files/").
	URL string `toml:"url"`
	// Username is the HTTP Basic auth username.
	Username string `toml:"username"`
	// PasswordFile reads the HTTP Basic auth password from a file (trimmed of trailing newline).
	PasswordFile string `toml:"password_file"`
	// PasswordCommand executes an external command that prints the HTTP Basic auth password.
	PasswordCommand string `toml:"password_command"`
	// TokenHelper executes an external command that prints a Bearer token or JSON token object.
	TokenHelper string `toml:"token_helper"`
	// TokenHelperTimeoutSec bounds execution time in seconds for helper commands.
	TokenHelperTimeoutSec int `toml:"token_helper_timeout_sec"`
	// TokenHelperTTLSec sets cache TTL in seconds for plain-text TokenHelper output.
	TokenHelperTTLSec int `toml:"token_helper_ttl_sec"`
	// InsecureSkipVerify disables TLS certificate verification (for self-signed local servers).
	InsecureSkipVerify bool `toml:"insecure_skip_verify"`
	// CacheDir overrides $XDG_CACHE_HOME/infra-fuse/webdav/<subdir>.
	CacheDir string `toml:"cache_dir"`
	// ReadOnly mounts this endpoint read-only when true.
	ReadOnly bool `toml:"read_only"`
	// MetadataCacheTimeSec overrides global metadata_cache_time_sec when > 0.
	MetadataCacheTimeSec int `toml:"metadata_cache_time_sec"`
	// MetadataCacheBackend overrides global metadata_cache_backend when non-empty.
	MetadataCacheBackend string `toml:"metadata_cache_backend"`
	// MetadataCacheLRUEntries overrides global metadata_cache_lru_entries when > 0.
	MetadataCacheLRUEntries int `toml:"metadata_cache_lru_entries"`
	// MaxCacheSizeMB overrides global max_cache_size_mb when > 0.
	MaxCacheSizeMB int `toml:"max_cache_size_mb"`
	// StreamLargeFiles overrides global stream_large_files when true.
	StreamLargeFiles bool `toml:"stream_large_files"`
	// LargeFileThresholdMB overrides global large_file_threshold_mb when > 0.
	LargeFileThresholdMB int `toml:"large_file_threshold_mb"`
	// MemoryBufferSize overrides global memory_buffer_size when > 0.
	MemoryBufferSize int `toml:"memory_buffer_size"`
	// MaxMemoryCacheSize overrides global max_memory_cache_size when > 0.
	MaxMemoryCacheSize int `toml:"max_memory_cache_size"`
	// ReadAheadBuffers overrides global read_ahead_buffers when > 0.
	ReadAheadBuffers int `toml:"read_ahead_buffers"`
	// ConnectTimeoutSec overrides global connect_timeout_sec when > 0.
	ConnectTimeoutSec int `toml:"connect_timeout_sec"`
	// MaxRetries overrides global max_retries when > 0.
	MaxRetries int `toml:"max_retries"`
	// ConfigPath records the source file that defined this mount.
	ConfigPath string `toml:"-"`
}

// Default returns a Config populated with recommended defaults.
func Default() *Config {
	return &Config{
		MetadataCacheTimeSec:    DefaultMetadataCacheTimeSec,
		MetadataCacheBackend:    "sqlite",
		MetadataCacheLRUEntries: DefaultCacheLRUEntries,
		MaxCacheSizeMB:          DefaultMaxCacheSizeMB,
		LargeFileThresholdMB:    DefaultLargeFileThresholdMB,
		MemoryBufferSize:        DefaultMemoryBufferSize,
		MaxMemoryCacheSize:      DefaultMaxMemoryCacheSize,
		ReadAheadBuffers:        DefaultReadAheadBuffers,
		ConnectTimeoutSec:       DefaultConnectTimeoutSec,
		MaxRetries:              DefaultMaxRetries,
		Mounts:                  make(map[string]*MountConfig),
	}
}

// DefaultConfigDir returns $XDG_CONFIG_HOME/infra-fuse/webdav.
func DefaultConfigDir() string {
	return filepath.Join(xdgBase("XDG_CONFIG_HOME", ".config"), "infra-fuse", "webdav")
}

// DefaultCacheDir returns $XDG_CACHE_HOME/infra-fuse/webdav.
func DefaultCacheDir() string {
	return filepath.Join(xdgBase("XDG_CACHE_HOME", ".cache"), "infra-fuse", "webdav")
}

func xdgBase(envVar, fallbackRel string) string {
	if v := os.Getenv(envVar); v != "" {
		return v
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return fallbackRel
	}
	return filepath.Join(home, fallbackRel)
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

// DiscoverConfigPaths returns all .toml files in dir, ordering config.toml
// first followed by remaining files in alphabetical order.
func DiscoverConfigPaths(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading webdav-fuse config directory %s: %w", dir, err)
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

// Load reads and validates a single TOML configuration file.
func Load(path string) (*Config, error) {
	return LoadMultiple([]string{path})
}

// LoadMultiple loads and merges one or more TOML files or directories into one
// validated Config, rejecting duplicate mount keys across files.
func LoadMultiple(paths []string) (*Config, error) {
	expanded, err := expandConfigPaths(paths)
	if err != nil {
		return nil, err
	}
	if len(expanded) == 0 {
		return Default(), nil
	}
	merged := Default()
	srcByMount := make(map[string]string)

	for _, path := range expanded {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		part := Default()
		md, err := toml.Decode(string(data), part)
		if err != nil {
			return nil, fmt.Errorf("parsing webdav-fuse config %s: %w", path, err)
		}
		if undecoded := md.Undecoded(); len(undecoded) > 0 {
			return nil, fmt.Errorf("unknown keys in webdav-fuse config %s: %v", path, undecoded)
		}
		if md.IsDefined("metadata_cache_time_sec") {
			merged.MetadataCacheTimeSec = part.MetadataCacheTimeSec
		}
		if md.IsDefined("metadata_cache_backend") {
			merged.MetadataCacheBackend = part.MetadataCacheBackend
		}
		if md.IsDefined("metadata_cache_lru_entries") {
			merged.MetadataCacheLRUEntries = part.MetadataCacheLRUEntries
		}
		if md.IsDefined("max_cache_size_mb") {
			merged.MaxCacheSizeMB = part.MaxCacheSizeMB
		}
		if md.IsDefined("stream_large_files") {
			merged.StreamLargeFiles = part.StreamLargeFiles
		}
		if md.IsDefined("large_file_threshold_mb") {
			merged.LargeFileThresholdMB = part.LargeFileThresholdMB
		}
		if md.IsDefined("memory_buffer_size") {
			merged.MemoryBufferSize = part.MemoryBufferSize
		}
		if md.IsDefined("max_memory_cache_size") {
			merged.MaxMemoryCacheSize = part.MaxMemoryCacheSize
		}
		if md.IsDefined("read_ahead_buffers") {
			merged.ReadAheadBuffers = part.ReadAheadBuffers
		}
		if md.IsDefined("connect_timeout_sec") {
			merged.ConnectTimeoutSec = part.ConnectTimeoutSec
		}
		if md.IsDefined("max_retries") {
			merged.MaxRetries = part.MaxRetries
		}
		if md.IsDefined("read_only") {
			merged.ReadOnly = part.ReadOnly
		}

		var names []string
		for name := range part.Mounts {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			if prev, dup := srcByMount[name]; dup {
				return nil, fmt.Errorf("duplicate mount %q defined in both %s and %s", name, prev, path)
			}
			srcByMount[name] = path
			m := part.Mounts[name]
			if m == nil {
				m = &MountConfig{}
			}
			m.ConfigPath = path
			merged.Mounts[name] = m
		}
	}

	if err := merged.Validate(); err != nil {
		return nil, fmt.Errorf("invalid webdav-fuse config %s: %w", strings.Join(expanded, ", "), err)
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

// Validate checks configuration invariants across global and per-mount fields.
func (c *Config) Validate() error {
	if err := validateBackend(c.MetadataCacheBackend); err != nil {
		return err
	}
	if c.MetadataCacheTimeSec < 0 {
		return errors.New("metadata_cache_time_sec must be >= 0")
	}
	if c.MetadataCacheLRUEntries < 0 {
		return errors.New("metadata_cache_lru_entries must be >= 0")
	}
	if c.MemoryBufferSize < 128*1024 {
		return errors.New("memory_buffer_size must be >= 131072")
	}
	if c.MaxMemoryCacheSize < c.MemoryBufferSize {
		return errors.New("max_memory_cache_size must be >= memory_buffer_size")
	}
	for name, m := range c.Mounts {
		if err := ValidateMountName(name); err != nil {
			return err
		}
		if m == nil {
			return fmt.Errorf("mount %q: empty configuration", name)
		}
		if m.MountSubdir != "" {
			if err := ValidateMountName(m.MountSubdir); err != nil {
				return fmt.Errorf("mount %q mount_subdir: %w", name, err)
			}
		}
		u, err := url.Parse(strings.TrimSpace(m.URL))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("mount %q: invalid WebDAV url %q", name, m.URL)
		}
		if m.MetadataCacheBackend != "" {
			if err := validateBackend(m.MetadataCacheBackend); err != nil {
				return fmt.Errorf("mount %q: %w", name, err)
			}
		}
	}
	return nil
}

func validateBackend(b string) error {
	switch b {
	case "", "sqlite", "snapshot", "sqlite-lru":
		return nil
	default:
		return fmt.Errorf("metadata_cache_backend must be sqlite, snapshot, or sqlite-lru (got %q)", b)
	}
}

// ValidateMountName ensures name is a valid single path component not colliding
// with reserved root entries.
func ValidateMountName(name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return errors.New("mount name cannot be empty")
	}
	if strings.Contains(name, "/") || name == "." || name == ".." {
		return fmt.Errorf("invalid mount name %q", name)
	}
	switch name {
	case ".status", "README.md", "AGENTS.md":
		return fmt.Errorf("mount name %q conflicts with reserved mount root entry", name)
	}
	return nil
}

// EffectiveMountDir returns MountSubdir when set, or Name otherwise.
func (m *MountConfig) EffectiveMountDir() string {
	if s := strings.TrimSpace(m.MountSubdir); s != "" {
		return s
	}
	return m.Name
}

// ResolveMounts resolves the ordered slice of MountConfig entries, applying
// top-level defaults, optional CLI mount filtering, XDG cache paths, and
// mount_subdir collision checks.
func ResolveMounts(cfg *Config, filter []string) ([]*MountConfig, error) {
	if cfg == nil {
		cfg = Default()
	}
	var names []string
	if len(filter) > 0 {
		for _, n := range filter {
			n = strings.TrimSpace(n)
			if n == "" {
				continue
			}
			if _, ok := cfg.Mounts[n]; !ok {
				return nil, fmt.Errorf("mount %q not found in configuration", n)
			}
			names = append(names, n)
		}
	} else {
		for n := range cfg.Mounts {
			names = append(names, n)
		}
		sort.Strings(names)
	}

	out := make([]*MountConfig, 0, len(names))
	seenDirs := make(map[string]string, len(names))
	for _, name := range names {
		raw := cfg.Mounts[name]
		res := &MountConfig{
			Name:                    name,
			MountSubdir:             strings.TrimSpace(raw.MountSubdir),
			URL:                     strings.TrimRight(strings.TrimSpace(raw.URL), "/"),
			Username:                strings.TrimSpace(raw.Username),
			PasswordFile:            ExpandPath(strings.TrimSpace(raw.PasswordFile)),
			PasswordCommand:         strings.TrimSpace(raw.PasswordCommand),
			TokenHelper:             strings.TrimSpace(raw.TokenHelper),
			TokenHelperTimeoutSec:   DefaultTokenHelperTimeoutSec,
			TokenHelperTTLSec:       DefaultTokenHelperTTLSec,
			InsecureSkipVerify:      raw.InsecureSkipVerify,
			ReadOnly:                cfg.ReadOnly || raw.ReadOnly,
			MetadataCacheTimeSec:    cfg.MetadataCacheTimeSec,
			MetadataCacheBackend:    cfg.MetadataCacheBackend,
			MetadataCacheLRUEntries: cfg.MetadataCacheLRUEntries,
			MaxCacheSizeMB:          cfg.MaxCacheSizeMB,
			StreamLargeFiles:        cfg.StreamLargeFiles || raw.StreamLargeFiles,
			LargeFileThresholdMB:    cfg.LargeFileThresholdMB,
			MemoryBufferSize:        cfg.MemoryBufferSize,
			MaxMemoryCacheSize:      cfg.MaxMemoryCacheSize,
			ReadAheadBuffers:        cfg.ReadAheadBuffers,
			ConnectTimeoutSec:       cfg.ConnectTimeoutSec,
			MaxRetries:              cfg.MaxRetries,
			ConfigPath:              raw.ConfigPath,
		}
		if raw.TokenHelperTimeoutSec > 0 {
			res.TokenHelperTimeoutSec = raw.TokenHelperTimeoutSec
		}
		if raw.TokenHelperTTLSec > 0 {
			res.TokenHelperTTLSec = raw.TokenHelperTTLSec
		}
		if raw.MetadataCacheTimeSec > 0 {
			res.MetadataCacheTimeSec = raw.MetadataCacheTimeSec
		}
		if raw.MetadataCacheBackend != "" {
			res.MetadataCacheBackend = raw.MetadataCacheBackend
		}
		if raw.MetadataCacheLRUEntries > 0 {
			res.MetadataCacheLRUEntries = raw.MetadataCacheLRUEntries
		}
		if raw.MaxCacheSizeMB > 0 {
			res.MaxCacheSizeMB = raw.MaxCacheSizeMB
		}
		if raw.LargeFileThresholdMB > 0 {
			res.LargeFileThresholdMB = raw.LargeFileThresholdMB
		}
		if raw.MemoryBufferSize > 0 {
			res.MemoryBufferSize = raw.MemoryBufferSize
		}
		if raw.MaxMemoryCacheSize > 0 {
			res.MaxMemoryCacheSize = raw.MaxMemoryCacheSize
		}
		if raw.ReadAheadBuffers > 0 {
			res.ReadAheadBuffers = raw.ReadAheadBuffers
		}
		if raw.ConnectTimeoutSec > 0 {
			res.ConnectTimeoutSec = raw.ConnectTimeoutSec
		}
		if raw.MaxRetries > 0 {
			res.MaxRetries = raw.MaxRetries
		}

		subdir := res.EffectiveMountDir()
		if err := ValidateMountName(subdir); err != nil {
			return nil, fmt.Errorf("mount %q mount_subdir: %w", name, err)
		}
		if prev, dup := seenDirs[subdir]; dup {
			return nil, fmt.Errorf("duplicate mount_subdir %q for mounts %q and %q", subdir, prev, name)
		}
		seenDirs[subdir] = name

		if raw.CacheDir != "" {
			res.CacheDir = ExpandPath(raw.CacheDir)
		} else {
			res.CacheDir = filepath.Join(DefaultCacheDir(), subdir)
		}
		out = append(out, res)
	}
	return out, nil
}
