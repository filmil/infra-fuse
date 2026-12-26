// SPDX-License-Identifier: Apache-2.0

// Package xdg provides shared XDG Base Directory path resolution, tilde
// expansion, TOML config directory discovery, and mount_subdir validation
// for all infra-fuse configuration packages.
package xdg

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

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

// ConfigDir returns $XDG_CONFIG_HOME joined with sub (defaulting to ~/.config).
func ConfigDir(sub ...string) string {
	parts := append([]string{xdgBase("XDG_CONFIG_HOME", ".config")}, sub...)
	return filepath.Join(parts...)
}

// DataDir returns $XDG_DATA_HOME joined with sub (defaulting to ~/.local/share).
func DataDir(sub ...string) string {
	parts := append([]string{xdgBase("XDG_DATA_HOME", filepath.Join(".local", "share"))}, sub...)
	return filepath.Join(parts...)
}

// CacheDir returns $XDG_CACHE_HOME joined with sub (defaulting to ~/.cache).
func CacheDir(sub ...string) string {
	parts := append([]string{xdgBase("XDG_CACHE_HOME", ".cache")}, sub...)
	return filepath.Join(parts...)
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

// DiscoverTOML returns all regular .toml files in dir, ordering config.toml
// first when present followed by remaining files alphabetically. It returns
// nil, nil when dir does not exist.
func DiscoverTOML(dir, daemonName string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading %s config directory %s: %w", daemonName, dir, err)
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
