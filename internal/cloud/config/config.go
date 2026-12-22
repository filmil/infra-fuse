// SPDX-License-Identifier: Apache-2.0

// Package config loads, merges, and validates XDG configuration files for
// cloud-fuse (S3, Cloudflare R2, MinIO, and Google Cloud Storage).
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
	// ProviderS3 selects AWS S3 or S3-compatible object storage (such as MinIO).
	ProviderS3 = "s3"
	// ProviderR2 selects Cloudflare R2 (S3-compatible with default region "auto").
	ProviderR2 = "r2"
	// ProviderGCS selects Google Cloud Storage JSON API v1.
	ProviderGCS = "gcs"

	// DefaultMetadataCacheTimeSec is the default metadata TTL in seconds.
	DefaultMetadataCacheTimeSec = 60
	// DefaultMaxCacheSizeMB is the default disk content cache limit in MiB.
	DefaultMaxCacheSizeMB = 512
	// DefaultMaxWritebackCacheMB is the default pending dirty write-back limit in MiB.
	DefaultMaxWritebackCacheMB = 256
	// DefaultMultipartThresholdMB is the default upload size threshold for S3 multipart uploads.
	DefaultMultipartThresholdMB = 16
	// DefaultMultipartPartSizeMB is the default part size for S3 multipart uploads (minimum 5 MiB).
	DefaultMultipartPartSizeMB = 8
	// DefaultLargeFileThresholdMB is the default Range-streaming file size threshold in MiB.
	DefaultLargeFileThresholdMB = 16
	// DefaultMemoryBufferSize is the default streaming block size (1 MiB).
	DefaultMemoryBufferSize = 1048576
	// DefaultMaxMemoryCacheSize is the default streaming memory pool cap (10 MiB).
	DefaultMaxMemoryCacheSize = 10485760
	// DefaultReadAheadBuffers is the default sequential prefetch block count.
	DefaultReadAheadBuffers = 3
	// DefaultCacheLRUEntries is the default sqlite-lru entry cap.
	DefaultCacheLRUEntries = 10000
	// DefaultMaxRetries is the default retry count on transient errors.
	DefaultMaxRetries = 5
	// DefaultTokenHelperTimeoutSec is the default helper execution timeout in seconds.
	DefaultTokenHelperTimeoutSec = 30
	// DefaultTokenHelperTTLSec is the default plain-text token helper TTL in seconds.
	DefaultTokenHelperTTLSec = 3000
)

// Config holds top-level defaults and named cloud storage profiles.
type Config struct {
	// MetadataCacheTimeSec sets the default metadata cache TTL in seconds.
	MetadataCacheTimeSec int `toml:"metadata_cache_time_sec"`
	// MetadataCacheBackend selects the shared metadata cache backend
	// ("sqlite", "snapshot", or "sqlite-lru").
	MetadataCacheBackend string `toml:"metadata_cache_backend"`
	// MetadataCacheLRUEntries caps in-memory rows for sqlite-lru.
	MetadataCacheLRUEntries int `toml:"metadata_cache_lru_entries"`
	// MaxCacheSizeMB caps the local read content cache per profile in MiB.
	MaxCacheSizeMB int `toml:"max_cache_size_mb"`
	// MaxWritebackCacheMB caps total unuploaded local dirty bytes per profile in MiB.
	MaxWritebackCacheMB int `toml:"max_writeback_cache_mb"`
	// MultipartThresholdMB sets the size threshold in MiB for S3 multipart uploads.
	MultipartThresholdMB int `toml:"multipart_threshold_mb"`
	// MultipartPartSizeMB sets each part size in MiB for S3 multipart uploads (>= 5).
	MultipartPartSizeMB int `toml:"multipart_part_size_mb"`
	// StreamLargeFiles streams files larger than LargeFileThresholdMB via Range reads.
	StreamLargeFiles bool `toml:"stream_large_files"`
	// LargeFileThresholdMB sets the streaming threshold in MiB.
	LargeFileThresholdMB int `toml:"large_file_threshold_mb"`
	// MemoryBufferSize sets the streaming buffer block size in bytes (>= 131072).
	MemoryBufferSize int `toml:"memory_buffer_size"`
	// MaxMemoryCacheSize sets total streaming memory pool bytes (>= MemoryBufferSize).
	MaxMemoryCacheSize int `toml:"max_memory_cache_size"`
	// ReadAheadBuffers sets sequential prefetch block count during streaming.
	ReadAheadBuffers int `toml:"read_ahead_buffers"`
	// MaxRetries caps retries on transient HTTP 429/5xx errors.
	MaxRetries int `toml:"max_retries"`
	// ReadOnly mounts all profiles read-only when true.
	ReadOnly bool `toml:"read_only"`
	// Profiles maps logical profile names to object-storage configurations.
	Profiles map[string]*ProfileConfig `toml:"profiles"`
}

// ProfileConfig defines provider, authentication, bucket selection, and cache
// parameters for one object-storage profile.
type ProfileConfig struct {
	// Name is the logical key from [profiles.<name>].
	Name string `toml:"-"`
	// MountSubdir overrides the subdirectory name under the mount root (defaults to Name).
	MountSubdir string `toml:"mount_subdir"`
	// Provider selects the storage backend: "s3", "r2", or "gcs".
	Provider string `toml:"provider"`
	// Endpoint sets a custom endpoint URL (required for R2/MinIO, optional for S3/GCS).
	Endpoint string `toml:"endpoint"`
	// Region sets the AWS/S3 region (defaults to "us-east-1" for s3 and "auto" for r2).
	Region string `toml:"region"`
	// PathStyle forces path-style S3 URLs (https://endpoint/bucket/key) when true.
	PathStyle bool `toml:"path_style"`
	// Buckets restricts visible buckets under <mountpoint>/<profile>/<bucket>/.
	// When empty, buckets are discovered via the provider's ListBuckets API.
	Buckets []string `toml:"buckets"`
	// ProjectID specifies the GCP project ID used for GCS ListBuckets when Buckets is empty.
	ProjectID string `toml:"project_id"`
	// AccessKeyID sets the S3/R2 access key ID (falls back to AWS_ACCESS_KEY_ID).
	AccessKeyID string `toml:"access_key_id"`
	// SecretAccessKeyFile reads the S3/R2 secret access key from a file.
	SecretAccessKeyFile string `toml:"secret_access_key_file"`
	// SecretAccessKeyCommand runs an external command printing the S3/R2 secret access key.
	SecretAccessKeyCommand string `toml:"secret_access_key_command"`
	// SessionToken sets an optional temporary AWS STS session token.
	SessionToken string `toml:"session_token"`
	// ServiceAccountPath points to a GCP service account JSON key file for GCS.
	ServiceAccountPath string `toml:"service_account_path"`
	// TokenHelper executes an external command printing a GCS Bearer token or JSON token object.
	TokenHelper string `toml:"token_helper"`
	// TokenHelperTimeoutSec bounds execution time in seconds for helper commands.
	TokenHelperTimeoutSec int `toml:"token_helper_timeout_sec"`
	// TokenHelperTTLSec sets cache TTL in seconds for plain-text TokenHelper output.
	TokenHelperTTLSec int `toml:"token_helper_ttl_sec"`
	// CacheDir overrides $XDG_CACHE_HOME/infra-fuse/cloud/<subdir>.
	CacheDir string `toml:"cache_dir"`
	// ReadOnly mounts this profile read-only when true.
	ReadOnly bool `toml:"read_only"`
	// MetadataCacheTimeSec overrides global metadata_cache_time_sec when > 0.
	MetadataCacheTimeSec int `toml:"metadata_cache_time_sec"`
	// MetadataCacheBackend overrides global metadata_cache_backend when non-empty.
	MetadataCacheBackend string `toml:"metadata_cache_backend"`
	// MetadataCacheLRUEntries overrides global metadata_cache_lru_entries when > 0.
	MetadataCacheLRUEntries int `toml:"metadata_cache_lru_entries"`
	// MaxCacheSizeMB overrides global max_cache_size_mb when > 0.
	MaxCacheSizeMB int `toml:"max_cache_size_mb"`
	// MaxWritebackCacheMB overrides global max_writeback_cache_mb when > 0.
	MaxWritebackCacheMB int `toml:"max_writeback_cache_mb"`
	// MultipartThresholdMB overrides global multipart_threshold_mb when > 0.
	MultipartThresholdMB int `toml:"multipart_threshold_mb"`
	// MultipartPartSizeMB overrides global multipart_part_size_mb when > 0.
	MultipartPartSizeMB int `toml:"multipart_part_size_mb"`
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
	// ConfigPath records the source file that defined this profile.
	ConfigPath string `toml:"-"`
}

// Default returns a Config initialized with recommended defaults.
func Default() *Config {
	return &Config{
		MetadataCacheTimeSec:    DefaultMetadataCacheTimeSec,
		MetadataCacheBackend:    "sqlite",
		MetadataCacheLRUEntries: DefaultCacheLRUEntries,
		MaxCacheSizeMB:          DefaultMaxCacheSizeMB,
		MaxWritebackCacheMB:     DefaultMaxWritebackCacheMB,
		MultipartThresholdMB:    DefaultMultipartThresholdMB,
		MultipartPartSizeMB:     DefaultMultipartPartSizeMB,
		StreamLargeFiles:        true,
		LargeFileThresholdMB:    DefaultLargeFileThresholdMB,
		MemoryBufferSize:        DefaultMemoryBufferSize,
		MaxMemoryCacheSize:      DefaultMaxMemoryCacheSize,
		ReadAheadBuffers:        DefaultReadAheadBuffers,
		MaxRetries:              DefaultMaxRetries,
		Profiles:                make(map[string]*ProfileConfig),
	}
}

// DefaultConfigDir returns $XDG_CONFIG_HOME/infra-fuse/cloud.
func DefaultConfigDir() string {
	return filepath.Join(xdgBase("XDG_CONFIG_HOME", ".config"), "infra-fuse", "cloud")
}

// DefaultCacheDir returns $XDG_CACHE_HOME/infra-fuse/cloud.
func DefaultCacheDir() string {
	return filepath.Join(xdgBase("XDG_CACHE_HOME", ".cache"), "infra-fuse", "cloud")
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

// ExpandPath expands leading "~" or "~/" against the current user's home directory.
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
// first followed by remaining files alphabetically.
func DiscoverConfigPaths(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading cloud-fuse config directory %s: %w", dir, err)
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
// validated Config, rejecting duplicate profile keys across files.
func LoadMultiple(paths []string) (*Config, error) {
	expanded, err := expandConfigPaths(paths)
	if err != nil {
		return nil, err
	}
	if len(expanded) == 0 {
		return Default(), nil
	}
	merged := Default()
	srcByProfile := make(map[string]string)

	for _, path := range expanded {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		part := Default()
		md, err := toml.Decode(string(data), part)
		if err != nil {
			return nil, fmt.Errorf("parsing cloud-fuse config %s: %w", path, err)
		}
		if undecoded := md.Undecoded(); len(undecoded) > 0 {
			return nil, fmt.Errorf("unknown keys in cloud-fuse config %s: %v", path, undecoded)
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
		if md.IsDefined("max_writeback_cache_mb") {
			merged.MaxWritebackCacheMB = part.MaxWritebackCacheMB
		}
		if md.IsDefined("multipart_threshold_mb") {
			merged.MultipartThresholdMB = part.MultipartThresholdMB
		}
		if md.IsDefined("multipart_part_size_mb") {
			merged.MultipartPartSizeMB = part.MultipartPartSizeMB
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
		for name := range part.Profiles {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			if prev, dup := srcByProfile[name]; dup {
				return nil, fmt.Errorf("duplicate profile %q defined in both %s and %s", name, prev, path)
			}
			srcByProfile[name] = path
			p := part.Profiles[name]
			if p == nil {
				p = &ProfileConfig{}
			}
			p.ConfigPath = path
			merged.Profiles[name] = p
		}
	}
	if err := merged.Validate(); err != nil {
		return nil, fmt.Errorf("invalid cloud-fuse config %s: %w", strings.Join(expanded, ", "), err)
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

// Validate checks configuration invariants across global and per-profile fields.
func (c *Config) Validate() error {
	if err := validateBackend(c.MetadataCacheBackend); err != nil {
		return err
	}
	if c.MemoryBufferSize < 128*1024 {
		return errors.New("memory_buffer_size must be >= 131072")
	}
	if c.MaxMemoryCacheSize < c.MemoryBufferSize {
		return errors.New("max_memory_cache_size must be >= memory_buffer_size")
	}
	if c.MultipartPartSizeMB > 0 && c.MultipartPartSizeMB < 5 {
		return errors.New("multipart_part_size_mb must be >= 5")
	}
	for name, p := range c.Profiles {
		if err := ValidateMountName(name); err != nil {
			return err
		}
		if p == nil {
			return fmt.Errorf("profile %q: empty configuration", name)
		}
		if p.MountSubdir != "" {
			if err := ValidateMountName(p.MountSubdir); err != nil {
				return fmt.Errorf("profile %q mount_subdir: %w", name, err)
			}
		}
		switch strings.ToLower(strings.TrimSpace(p.Provider)) {
		case ProviderS3, ProviderR2, ProviderGCS:
		default:
			return fmt.Errorf("profile %q: provider must be s3, r2, or gcs (got %q)", name, p.Provider)
		}
		if strings.ToLower(strings.TrimSpace(p.Provider)) == ProviderR2 && strings.TrimSpace(p.Endpoint) == "" {
			return fmt.Errorf("profile %q: r2 provider requires endpoint URL", name)
		}
		if p.MetadataCacheBackend != "" {
			if err := validateBackend(p.MetadataCacheBackend); err != nil {
				return fmt.Errorf("profile %q: %w", name, err)
			}
		}
		if p.MultipartPartSizeMB > 0 && p.MultipartPartSizeMB < 5 {
			return fmt.Errorf("profile %q: multipart_part_size_mb must be >= 5", name)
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

// ValidateMountName ensures name is a valid single directory entry not
// colliding with reserved mount root files.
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
func (p *ProfileConfig) EffectiveMountDir() string {
	if s := strings.TrimSpace(p.MountSubdir); s != "" {
		return s
	}
	return p.Name
}

// ResolveProfiles resolves the ordered slice of ProfileConfig entries,
// applying top-level defaults, optional CLI filter, XDG cache paths, and
// mount_subdir collision checks.
func ResolveProfiles(cfg *Config, filter []string) ([]*ProfileConfig, error) {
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
			if _, ok := cfg.Profiles[n]; !ok {
				return nil, fmt.Errorf("profile %q not found in configuration", n)
			}
			names = append(names, n)
		}
	} else {
		for n := range cfg.Profiles {
			names = append(names, n)
		}
		sort.Strings(names)
	}

	out := make([]*ProfileConfig, 0, len(names))
	seenDirs := make(map[string]string, len(names))
	for _, name := range names {
		raw := cfg.Profiles[name]
		provider := strings.ToLower(strings.TrimSpace(raw.Provider))
		region := strings.TrimSpace(raw.Region)
		if region == "" {
			if provider == ProviderR2 {
				region = "auto"
			} else if provider == ProviderS3 {
				region = "us-east-1"
			}
		}
		res := &ProfileConfig{
			Name:                    name,
			MountSubdir:             strings.TrimSpace(raw.MountSubdir),
			Provider:                provider,
			Endpoint:                strings.TrimRight(strings.TrimSpace(raw.Endpoint), "/"),
			Region:                  region,
			PathStyle:               raw.PathStyle || provider == ProviderR2,
			Buckets:                 append([]string(nil), raw.Buckets...),
			ProjectID:               strings.TrimSpace(raw.ProjectID),
			AccessKeyID:             strings.TrimSpace(raw.AccessKeyID),
			SecretAccessKeyFile:     ExpandPath(strings.TrimSpace(raw.SecretAccessKeyFile)),
			SecretAccessKeyCommand:  strings.TrimSpace(raw.SecretAccessKeyCommand),
			SessionToken:            strings.TrimSpace(raw.SessionToken),
			ServiceAccountPath:      ExpandPath(strings.TrimSpace(raw.ServiceAccountPath)),
			TokenHelper:             strings.TrimSpace(raw.TokenHelper),
			TokenHelperTimeoutSec:   DefaultTokenHelperTimeoutSec,
			TokenHelperTTLSec:       DefaultTokenHelperTTLSec,
			ReadOnly:                cfg.ReadOnly || raw.ReadOnly,
			MetadataCacheTimeSec:    cfg.MetadataCacheTimeSec,
			MetadataCacheBackend:    cfg.MetadataCacheBackend,
			MetadataCacheLRUEntries: cfg.MetadataCacheLRUEntries,
			MaxCacheSizeMB:          cfg.MaxCacheSizeMB,
			MaxWritebackCacheMB:     cfg.MaxWritebackCacheMB,
			MultipartThresholdMB:    cfg.MultipartThresholdMB,
			MultipartPartSizeMB:     cfg.MultipartPartSizeMB,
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
		if raw.MaxWritebackCacheMB > 0 {
			res.MaxWritebackCacheMB = raw.MaxWritebackCacheMB
		}
		if raw.MultipartThresholdMB > 0 {
			res.MultipartThresholdMB = raw.MultipartThresholdMB
		}
		if raw.MultipartPartSizeMB > 0 {
			res.MultipartPartSizeMB = raw.MultipartPartSizeMB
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

		subdir := res.EffectiveMountDir()
		if err := ValidateMountName(subdir); err != nil {
			return nil, fmt.Errorf("profile %q mount_subdir: %w", name, err)
		}
		if prev, dup := seenDirs[subdir]; dup {
			return nil, fmt.Errorf("duplicate mount_subdir %q for profiles %q and %q", subdir, prev, name)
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
