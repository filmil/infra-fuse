// SPDX-License-Identifier: Apache-2.0

// Package config loads, merges, and validates XDG configuration files for
// backup-fuse (restic and borg read-only backup repository mounts).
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
	// FormatRestic selects a restic backup repository.
	FormatRestic = "restic"
	// FormatBorg selects a BorgBackup repository.
	FormatBorg = "borg"

	// DefaultMaxCacheSizeMB is the default bounded LRU disk cache limit per repo in MiB.
	DefaultMaxCacheSizeMB = 512
	// DefaultRefreshIntervalSec is the default snapshot list cache TTL in seconds.
	DefaultRefreshIntervalSec = 300
	// DefaultCommandTimeoutSec is the default subprocess execution timeout in seconds.
	DefaultCommandTimeoutSec = 120
)

// Config holds top-level defaults and named backup repository definitions.
type Config struct {
	// MaxCacheSizeMB caps the local LRU disk cache per repository in MiB.
	MaxCacheSizeMB int `toml:"max_cache_size_mb"`
	// RefreshIntervalSec sets how often snapshot listings refresh in seconds.
	RefreshIntervalSec int `toml:"refresh_interval_sec"`
	// CheckIntervalSec sets periodic repository integrity check interval in seconds (0 disables).
	CheckIntervalSec int `toml:"check_interval_sec"`
	// CommandTimeoutSec sets subprocess execution timeout in seconds.
	CommandTimeoutSec int `toml:"command_timeout_sec"`
	// ExposeLatest controls whether <repo>/latest symlink is exposed by default.
	ExposeLatest bool `toml:"expose_latest"`
	// Repos maps logical repository keys to repository configurations.
	Repos map[string]*RepoConfig `toml:"repos"`
}

// RepoConfig defines one restic or borg backup repository mount.
// Plaintext passphrases are intentionally unsupported; use PasswordFile or
// PasswordCommand instead.
type RepoConfig struct {
	// Name is the logical key from [repos.<name>].
	Name string `toml:"-"`
	// MountSubdir overrides the subdirectory name under the mount root (defaults to Name).
	MountSubdir string `toml:"mount_subdir"`
	// Format selects the backup repository format ("restic" or "borg").
	Format string `toml:"format"`
	// Repository is the repository path or URI (for example "/srv/backups/restic" or "sftp:...").
	Repository string `toml:"repository"`
	// PasswordFile reads the repository passphrase from a protected file.
	PasswordFile string `toml:"password_file"`
	// PasswordCommand executes an external command printing the repository passphrase.
	PasswordCommand string `toml:"password_command"`
	// Binary overrides the restic or borg executable path.
	Binary string `toml:"binary"`
	// ExposeLatest controls whether <repo>/latest symlink is exposed.
	ExposeLatest *bool `toml:"expose_latest"`
	// CheckOnStart runs an integrity check at daemon startup when true.
	CheckOnStart bool `toml:"check_on_start"`
	// CheckIntervalSec overrides global check_interval_sec when > 0.
	CheckIntervalSec int `toml:"check_interval_sec"`
	// RefreshIntervalSec overrides global refresh_interval_sec when > 0.
	RefreshIntervalSec int `toml:"refresh_interval_sec"`
	// MaxCacheSizeMB overrides global max_cache_size_mb when > 0.
	MaxCacheSizeMB int `toml:"max_cache_size_mb"`
	// CommandTimeoutSec overrides global command_timeout_sec when > 0.
	CommandTimeoutSec int `toml:"command_timeout_sec"`
	// CacheDir overrides $XDG_CACHE_HOME/infra-fuse/backup/<subdir>.
	CacheDir string `toml:"cache_dir"`
	// ExtraEnv appends additional environment variables when running restic/borg.
	ExtraEnv map[string]string `toml:"extra_env"`
	// ConfigPath records the source file that defined this repository.
	ConfigPath string `toml:"-"`
}

// Default returns a Config initialized with recommended defaults.
func Default() *Config {
	return &Config{
		MaxCacheSizeMB:     DefaultMaxCacheSizeMB,
		RefreshIntervalSec: DefaultRefreshIntervalSec,
		CommandTimeoutSec:  DefaultCommandTimeoutSec,
		ExposeLatest:       true,
		Repos:              make(map[string]*RepoConfig),
	}
}

// DefaultConfigDir returns $XDG_CONFIG_HOME/infra-fuse/backup.
func DefaultConfigDir() string {
	return filepath.Join(xdgBase("XDG_CONFIG_HOME", ".config"), "infra-fuse", "backup")
}

// DefaultCacheDir returns $XDG_CACHE_HOME/infra-fuse/backup.
func DefaultCacheDir() string {
	return filepath.Join(xdgBase("XDG_CACHE_HOME", ".cache"), "infra-fuse", "backup")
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
		return nil, fmt.Errorf("reading backup-fuse config directory %s: %w", dir, err)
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
// validated Config, rejecting plaintext password keys and duplicate repo keys.
func LoadMultiple(paths []string) (*Config, error) {
	expanded, err := expandConfigPaths(paths)
	if err != nil {
		return nil, err
	}
	if len(expanded) == 0 {
		return Default(), nil
	}
	merged := Default()
	srcByRepo := make(map[string]string)

	for _, path := range expanded {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		part := Default()
		md, err := toml.Decode(string(data), part)
		if err != nil {
			return nil, fmt.Errorf("parsing backup-fuse config %s: %w", path, err)
		}
		if undecoded := md.Undecoded(); len(undecoded) > 0 {
			for _, k := range undecoded {
				ks := k.String()
				if strings.HasSuffix(ks, ".password") || strings.HasSuffix(ks, ".passphrase") {
					return nil, fmt.Errorf("backup-fuse config %s: plaintext %s is forbidden; use password_file or password_command", path, ks)
				}
			}
			return nil, fmt.Errorf("unknown keys in backup-fuse config %s: %v", path, undecoded)
		}
		if md.IsDefined("max_cache_size_mb") {
			merged.MaxCacheSizeMB = part.MaxCacheSizeMB
		}
		if md.IsDefined("refresh_interval_sec") {
			merged.RefreshIntervalSec = part.RefreshIntervalSec
		}
		if md.IsDefined("check_interval_sec") {
			merged.CheckIntervalSec = part.CheckIntervalSec
		}
		if md.IsDefined("command_timeout_sec") {
			merged.CommandTimeoutSec = part.CommandTimeoutSec
		}
		if md.IsDefined("expose_latest") {
			merged.ExposeLatest = part.ExposeLatest
		}

		var names []string
		for name := range part.Repos {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			if prev, dup := srcByRepo[name]; dup {
				return nil, fmt.Errorf("duplicate repository %q defined in both %s and %s", name, prev, path)
			}
			srcByRepo[name] = path
			r := part.Repos[name]
			if r == nil {
				r = &RepoConfig{}
			}
			r.ConfigPath = path
			merged.Repos[name] = r
		}
	}
	if err := merged.Validate(); err != nil {
		return nil, fmt.Errorf("invalid backup-fuse config %s: %w", strings.Join(expanded, ", "), err)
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

// Validate checks configuration invariants across global and per-repo settings.
func (c *Config) Validate() error {
	if c.MaxCacheSizeMB < 0 {
		return errors.New("max_cache_size_mb must be >= 0")
	}
	if c.RefreshIntervalSec < 0 {
		return errors.New("refresh_interval_sec must be >= 0")
	}
	if c.CheckIntervalSec < 0 {
		return errors.New("check_interval_sec must be >= 0")
	}
	if c.CommandTimeoutSec < 0 {
		return errors.New("command_timeout_sec must be >= 0")
	}
	for name, r := range c.Repos {
		if err := ValidateMountName(name); err != nil {
			return err
		}
		if r == nil {
			return fmt.Errorf("repo %q: empty configuration", name)
		}
		if r.MountSubdir != "" {
			if err := ValidateMountName(r.MountSubdir); err != nil {
				return fmt.Errorf("repo %q mount_subdir: %w", name, err)
			}
		}
		switch strings.ToLower(strings.TrimSpace(r.Format)) {
		case FormatRestic, FormatBorg:
		default:
			return fmt.Errorf("repo %q: format must be restic or borg (got %q)", name, r.Format)
		}
		if strings.TrimSpace(r.Repository) == "" {
			return fmt.Errorf("repo %q: repository path or URI is required", name)
		}
		if r.PasswordFile != "" && r.PasswordCommand != "" {
			return fmt.Errorf("repo %q: set only one of password_file or password_command", name)
		}
	}
	return nil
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
func (r *RepoConfig) EffectiveMountDir() string {
	if s := strings.TrimSpace(r.MountSubdir); s != "" {
		return s
	}
	return r.Name
}

// ShouldExposeLatest returns whether <repo>/latest symlink should be exposed.
func (r *RepoConfig) ShouldExposeLatest() bool {
	if r.ExposeLatest == nil {
		return true
	}
	return *r.ExposeLatest
}

// ResolveRepos resolves the ordered slice of RepoConfig entries, applying
// top-level defaults, optional CLI filter, XDG cache paths, and mount_subdir
// collision checks.
func ResolveRepos(cfg *Config, filter []string) ([]*RepoConfig, error) {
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
			if _, ok := cfg.Repos[n]; !ok {
				return nil, fmt.Errorf("repository %q not found in configuration", n)
			}
			names = append(names, n)
		}
	} else {
		for n := range cfg.Repos {
			names = append(names, n)
		}
		sort.Strings(names)
	}

	out := make([]*RepoConfig, 0, len(names))
	seenDirs := make(map[string]string, len(names))
	for _, name := range names {
		raw := cfg.Repos[name]
		format := strings.ToLower(strings.TrimSpace(raw.Format))
		exposeLatest := cfg.ExposeLatest
		if raw.ExposeLatest != nil {
			exposeLatest = *raw.ExposeLatest
		}
		bin := strings.TrimSpace(raw.Binary)
		if bin == "" {
			bin = format
		}
		res := &RepoConfig{
			Name:               name,
			MountSubdir:        strings.TrimSpace(raw.MountSubdir),
			Format:             format,
			Repository:         ExpandPath(strings.TrimSpace(raw.Repository)),
			PasswordFile:       ExpandPath(strings.TrimSpace(raw.PasswordFile)),
			PasswordCommand:    strings.TrimSpace(raw.PasswordCommand),
			Binary:             bin,
			ExposeLatest:       &exposeLatest,
			CheckOnStart:       raw.CheckOnStart,
			CheckIntervalSec:   cfg.CheckIntervalSec,
			RefreshIntervalSec: cfg.RefreshIntervalSec,
			MaxCacheSizeMB:     cfg.MaxCacheSizeMB,
			CommandTimeoutSec:  cfg.CommandTimeoutSec,
			ConfigPath:         raw.ConfigPath,
		}
		if raw.CheckIntervalSec > 0 {
			res.CheckIntervalSec = raw.CheckIntervalSec
		}
		if raw.RefreshIntervalSec > 0 {
			res.RefreshIntervalSec = raw.RefreshIntervalSec
		}
		if raw.MaxCacheSizeMB > 0 {
			res.MaxCacheSizeMB = raw.MaxCacheSizeMB
		}
		if raw.CommandTimeoutSec > 0 {
			res.CommandTimeoutSec = raw.CommandTimeoutSec
		}
		if len(raw.ExtraEnv) > 0 {
			res.ExtraEnv = make(map[string]string, len(raw.ExtraEnv))
			for k, v := range raw.ExtraEnv {
				res.ExtraEnv[k] = v
			}
		}

		subdir := res.EffectiveMountDir()
		if err := ValidateMountName(subdir); err != nil {
			return nil, fmt.Errorf("repo %q mount_subdir: %w", name, err)
		}
		if prev, dup := seenDirs[subdir]; dup {
			return nil, fmt.Errorf("duplicate mount_subdir %q for repos %q and %q", subdir, prev, name)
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
