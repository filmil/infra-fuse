// SPDX-License-Identifier: Apache-2.0

// Package config loads, merges, and validates XDG configuration files for
// dropbox-fuse.
package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/BurntSushi/toml"
)

const (
	// DefaultMetadataCacheTimeSec is the default interval between Dropbox
	// cursor sync polls in seconds.
	DefaultMetadataCacheTimeSec = 60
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
	// DefaultMaxRetries is the default transient HTTP retry count.
	DefaultMaxRetries = 8
	// DefaultTokenHelperTimeoutSec is the default timeout for token_helper commands.
	DefaultTokenHelperTimeoutSec = 30
	// DefaultTokenHelperTTLSec is the default TTL for plain-text token_helper output.
	DefaultTokenHelperTTLSec = 3000
)

// Config holds top-level defaults and per-account Dropbox mount definitions.
type Config struct {
	// MetadataCacheTimeSec sets the default cursor poll interval in seconds.
	MetadataCacheTimeSec int `toml:"metadata_cache_time_sec"`
	// MetadataCacheBackend selects the shared metadata cache backend
	// ("sqlite", "snapshot", or "sqlite-lru").
	MetadataCacheBackend string `toml:"metadata_cache_backend"`
	// MetadataCacheLRUEntries caps in-memory rows for the sqlite-lru backend.
	MetadataCacheLRUEntries int `toml:"metadata_cache_lru_entries"`
	// MaxCacheSizeMB caps the local disk content cache per account in MiB.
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
	// MaxRetries caps retry attempts on transient Dropbox API errors.
	MaxRetries int `toml:"max_retries"`
	// ReadOnly mounts all accounts read-only when true.
	ReadOnly bool `toml:"read_only"`
	// Accounts maps logical account keys to Dropbox mount definitions.
	Accounts map[string]*AccountConfig `toml:"accounts"`
}

// AccountConfig defines authentication, caching, and mount settings for one
// Dropbox account.
type AccountConfig struct {
	// Name is the logical key from [accounts.<name>].
	Name string `toml:"-"`
	// MountSubdir overrides the subdirectory exposed under the mount root
	// (defaults to Name).
	MountSubdir string `toml:"mount_subdir"`
	// RootPath restricts the mount to a Dropbox folder path (for example "/Work").
	// Empty or "/" mounts the entire Dropbox root.
	RootPath string `toml:"root_path"`
	// AccessToken supplies a static or short-lived Dropbox bearer token.
	AccessToken string `toml:"access_token"`
	// RefreshToken supplies an OAuth2 refresh token exchanged via AppKey/AppSecret.
	RefreshToken string `toml:"refresh_token"`
	// AppKey is the Dropbox OAuth2 app key used to refresh RefreshToken.
	AppKey string `toml:"app_key"`
	// AppSecret is the Dropbox OAuth2 app secret used to refresh RefreshToken.
	AppSecret string `toml:"app_secret"`
	// TokenHelper is an external command that prints a bearer token or JSON token object.
	TokenHelper string `toml:"token_helper"`
	// TokenHelperTimeoutSec bounds execution time in seconds for TokenHelper.
	TokenHelperTimeoutSec int `toml:"token_helper_timeout_sec"`
	// TokenHelperTTLSec sets cache TTL in seconds for plain-text TokenHelper output.
	TokenHelperTTLSec int `toml:"token_helper_ttl_sec"`
	// APIBaseURL overrides https://api.dropboxapi.com (for tests or proxies).
	APIBaseURL string `toml:"api_base_url"`
	// ContentBaseURL overrides https://content.dropboxapi.com (for tests or proxies).
	ContentBaseURL string `toml:"content_base_url"`
	// CacheDir overrides $XDG_CACHE_HOME/infra-fuse/dropbox/<subdir>.
	CacheDir string `toml:"cache_dir"`
	// DataDir overrides $XDG_DATA_HOME/infra-fuse/dropbox/<name>.
	DataDir string `toml:"data_dir"`
	// ReadOnly mounts this account read-only when true.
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
	// MaxRetries overrides global max_retries when > 0.
	MaxRetries int `toml:"max_retries"`
	// ConfigPath records the source file that defined this account.
	ConfigPath string `toml:"-"`
}

// Default returns a Config initialized with recommended defaults.
func Default() *Config {
	return &Config{
		MetadataCacheTimeSec:    DefaultMetadataCacheTimeSec,
		MetadataCacheBackend:    "sqlite",
		MetadataCacheLRUEntries: DefaultCacheLRUEntries,
		MaxCacheSizeMB:          DefaultMaxCacheSizeMB,
		StreamLargeFiles:        false,
		LargeFileThresholdMB:    DefaultLargeFileThresholdMB,
		MemoryBufferSize:        DefaultMemoryBufferSize,
		MaxMemoryCacheSize:      DefaultMaxMemoryCacheSize,
		ReadAheadBuffers:        DefaultReadAheadBuffers,
		MaxRetries:              DefaultMaxRetries,
		Accounts:                make(map[string]*AccountConfig),
	}
}

// DefaultConfigDir returns the XDG configuration directory for dropbox-fuse
// ($XDG_CONFIG_HOME/infra-fuse/dropbox).
func DefaultConfigDir() string {
	return filepath.Join(xdgBase("XDG_CONFIG_HOME", ".config"), "infra-fuse", "dropbox")
}

// DefaultDataDir returns the XDG data directory for dropbox-fuse
// ($XDG_DATA_HOME/infra-fuse/dropbox).
func DefaultDataDir() string {
	return filepath.Join(xdgBase("XDG_DATA_HOME", filepath.Join(".local", "share")), "infra-fuse", "dropbox")
}

// DefaultCacheDir returns the XDG cache directory for dropbox-fuse
// ($XDG_CACHE_HOME/infra-fuse/dropbox).
func DefaultCacheDir() string {
	return filepath.Join(xdgBase("XDG_CACHE_HOME", ".cache"), "infra-fuse", "dropbox")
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

// DiscoverConfigPaths returns all .toml configuration files in dir, ordering
// config.toml first when present, followed by remaining *.toml files sorted
// alphabetically. Returns nil, nil when dir does not exist.
func DiscoverConfigPaths(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading dropbox-fuse config directory %s: %w", dir, err)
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

// LoadMultiple loads and merges one or more TOML files or directories into one
// validated Config. Duplicate account keys across files are rejected.
func LoadMultiple(paths []string) (*Config, error) {
	expanded, err := expandConfigPaths(paths)
	if err != nil {
		return nil, err
	}
	if len(expanded) == 0 {
		return Default(), nil
	}

	merged := Default()
	acctSource := make(map[string]string)

	for _, path := range expanded {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		part := Default()
		md, err := toml.Decode(string(data), part)
		if err != nil {
			return nil, fmt.Errorf("parsing dropbox-fuse config %s: %w", path, err)
		}
		if undecoded := md.Undecoded(); len(undecoded) > 0 {
			return nil, fmt.Errorf("unknown keys in dropbox-fuse config %s: %v", path, undecoded)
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
		if md.IsDefined("max_retries") {
			merged.MaxRetries = part.MaxRetries
		}
		if md.IsDefined("read_only") {
			merged.ReadOnly = part.ReadOnly
		}

		var names []string
		for name := range part.Accounts {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			if prev, dup := acctSource[name]; dup {
				return nil, fmt.Errorf("duplicate account %q defined in both %s and %s", name, prev, path)
			}
			acctSource[name] = path
			a := part.Accounts[name]
			if a == nil {
				a = &AccountConfig{}
			}
			a.ConfigPath = path
			merged.Accounts[name] = a
		}
	}

	if err := merged.Validate(); err != nil {
		return nil, fmt.Errorf("invalid dropbox-fuse config %s: %w", strings.Join(expanded, ", "), err)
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

// Validate checks global and per-account configuration invariants.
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
	if c.MaxCacheSizeMB < 0 {
		return errors.New("max_cache_size_mb must be >= 0")
	}
	if c.MemoryBufferSize < 128*1024 {
		return errors.New("memory_buffer_size must be >= 131072")
	}
	if c.MaxMemoryCacheSize < c.MemoryBufferSize {
		return errors.New("max_memory_cache_size must be >= memory_buffer_size")
	}
	for name, a := range c.Accounts {
		if err := ValidateMountName(name); err != nil {
			return err
		}
		if a == nil {
			continue
		}
		if a.MountSubdir != "" {
			if err := ValidateMountName(a.MountSubdir); err != nil {
				return fmt.Errorf("account %q mount_subdir: %w", name, err)
			}
		}
		if a.MetadataCacheBackend != "" {
			if err := validateBackend(a.MetadataCacheBackend); err != nil {
				return fmt.Errorf("account %q: %w", name, err)
			}
		}
		if a.TokenHelperTimeoutSec < 0 || a.TokenHelperTTLSec < 0 {
			return fmt.Errorf("account %q: token_helper durations must be >= 0", name)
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

// ValidateMountName ensures name is a valid single directory entry that does
// not collide with reserved mount root files.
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

// EffectiveMountDir returns MountSubdir when configured, or Name otherwise.
func (a *AccountConfig) EffectiveMountDir() string {
	if s := strings.TrimSpace(a.MountSubdir); s != "" {
		return s
	}
	return a.Name
}

// NormalizedRootPath returns RootPath normalized to "" (Dropbox root) or
// "/sub/path" without a trailing slash.
func (a *AccountConfig) NormalizedRootPath() string {
	p := strings.TrimSpace(a.RootPath)
	p = strings.TrimRight(p, "/")
	if p == "" || p == "/" {
		return ""
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return p
}

// ResolveAccounts resolves the final ordered slice of AccountConfig entries,
// applying top-level defaults, optional CLI account filter, XDG cache/data
// paths, and mount_subdir uniqueness validation.
func ResolveAccounts(cfg *Config, filter []string) ([]*AccountConfig, error) {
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
			if _, ok := cfg.Accounts[n]; !ok {
				return nil, fmt.Errorf("account %q not found in configuration", n)
			}
			names = append(names, n)
		}
	} else {
		for n := range cfg.Accounts {
			names = append(names, n)
		}
		sort.Strings(names)
	}

	out := make([]*AccountConfig, 0, len(names))
	seenDirs := make(map[string]string, len(names))
	for _, name := range names {
		raw := cfg.Accounts[name]
		res := &AccountConfig{
			Name:                    name,
			MountSubdir:             strings.TrimSpace(raw.MountSubdir),
			RootPath:                raw.RootPath,
			AccessToken:             strings.TrimSpace(raw.AccessToken),
			RefreshToken:            strings.TrimSpace(raw.RefreshToken),
			AppKey:                  strings.TrimSpace(raw.AppKey),
			AppSecret:               strings.TrimSpace(raw.AppSecret),
			TokenHelper:             strings.TrimSpace(raw.TokenHelper),
			TokenHelperTimeoutSec:   DefaultTokenHelperTimeoutSec,
			TokenHelperTTLSec:       DefaultTokenHelperTTLSec,
			APIBaseURL:              strings.TrimSpace(raw.APIBaseURL),
			ContentBaseURL:          strings.TrimSpace(raw.ContentBaseURL),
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
		if raw.MaxRetries > 0 {
			res.MaxRetries = raw.MaxRetries
		}
		if res.MemoryBufferSize < 128*1024 {
			return nil, fmt.Errorf("account %q: memory_buffer_size must be >= 131072", name)
		}
		if res.MaxMemoryCacheSize < res.MemoryBufferSize {
			return nil, fmt.Errorf("account %q: max_memory_cache_size must be >= memory_buffer_size", name)
		}

		subdir := res.EffectiveMountDir()
		if err := ValidateMountName(subdir); err != nil {
			return nil, fmt.Errorf("account %q mount_subdir: %w", name, err)
		}
		if prev, dup := seenDirs[subdir]; dup {
			return nil, fmt.Errorf("duplicate mount_subdir %q for accounts %q and %q", subdir, prev, name)
		}
		seenDirs[subdir] = name

		if raw.DataDir != "" {
			res.DataDir = ExpandPath(raw.DataDir)
		} else {
			res.DataDir = filepath.Join(DefaultDataDir(), name)
		}
		if raw.CacheDir != "" {
			res.CacheDir = ExpandPath(raw.CacheDir)
		} else {
			res.CacheDir = filepath.Join(DefaultCacheDir(), subdir)
		}
		out = append(out, res)
	}
	return out, nil
}
