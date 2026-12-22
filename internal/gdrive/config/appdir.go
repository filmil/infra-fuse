// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"sort"
)

// DefaultLabel is the default google-drive-ocamlfuse account label.
const DefaultLabel = "default"

// AppDir stores resolved paths for configuration, state, cache, and logs.
type AppDir struct {
	// ConfigPath is the path to the config file.
	ConfigPath string
	// DataDir is the directory storing persistent state.
	DataDir string
	// CacheDir is the directory storing cache.db and cached content files.
	CacheDir string
	// LogDir is the directory storing application log files.
	LogDir string
	// StatePath is the path to the OAuth state file.
	StatePath string
	// AppLogPath is the path to gdfuse.log.
	AppLogPath string
	// CacheDBPath is the path to cache.db inside CacheDir.
	CacheDBPath string
}

// XDGConfigRoot returns the XDG configuration root for gdfuse profiles
// ($XDG_CONFIG_HOME/gdfuse, defaulting to ~/.config/gdfuse).
func XDGConfigRoot() string {
	home := userHome()
	return filepath.Join(envOr("XDG_CONFIG_HOME", filepath.Join(home, ".config")), "gdfuse")
}

// XDGDataRoot returns the XDG data root for gdfuse profiles
// ($XDG_DATA_HOME/gdfuse, defaulting to ~/.local/share/gdfuse).
func XDGDataRoot() string {
	home := userHome()
	return filepath.Join(envOr("XDG_DATA_HOME", filepath.Join(home, ".local", "share")), "gdfuse")
}

// XDGCacheRoot returns the XDG cache root for gdfuse profiles
// ($XDG_CACHE_HOME/gdfuse, defaulting to ~/.cache/gdfuse).
func XDGCacheRoot() string {
	home := userHome()
	return filepath.Join(envOr("XDG_CACHE_HOME", filepath.Join(home, ".cache")), "gdfuse")
}

// ResolveConfigPath resolves the configuration file path for label.
//
// Precedence:
//  1. Explicit configPath (-config).
//  2. Explicit baseDir (-o gdfroot=<dir>).
//  3. XDG Base Directory ($XDG_CONFIG_HOME/gdfuse/<label>/config) when
//     xdgBaseDir is true (the default) or when that file already exists.
//  4. Legacy ~/.gdfuse/<label>/config if it already exists and the XDG file
//     does not yet exist (allowing seamless reuse of existing profiles).
//  5. XDG path (when xdgBaseDir is true) or ~/.gdfuse/<label>/config.
//
// It returns the resolved config path and whether XDG layout is active.
func ResolveConfigPath(configPath, baseDir, label string, xdgBaseDir bool) (string, bool) {
	if label == "" {
		label = DefaultLabel
	}
	if configPath != "" {
		return configPath, xdgBaseDir
	}
	if baseDir != "" {
		return filepath.Join(baseDir, label, "config"), false
	}

	xdgConfigPath := filepath.Join(XDGConfigRoot(), label, "config")
	if _, err := os.Stat(xdgConfigPath); err == nil {
		return xdgConfigPath, true
	}

	legacyConfigPath := filepath.Join(userHome(), ".gdfuse", label, "config")
	if _, err := os.Stat(legacyConfigPath); err == nil {
		return legacyConfigPath, false
	}

	if xdgBaseDir {
		return xdgConfigPath, true
	}
	return legacyConfigPath, false
}

// ResolveAppDir computes all runtime directories from cfg and CLI path inputs.
func ResolveAppDir(cfg *Config, configPath, baseDir, label string, xdgActive bool) AppDir {
	if label == "" {
		label = DefaultLabel
	}
	home := userHome()

	var dataDir string
	switch {
	case cfg.DataDirectory != "":
		dataDir = cfg.DataDirectory
	case xdgActive:
		dataDir = filepath.Join(XDGDataRoot(), label)
	default:
		bd := baseDir
		if bd == "" {
			bd = filepath.Join(home, ".gdfuse")
		}
		dataDir = filepath.Join(bd, label)
	}

	var cacheDir string
	switch {
	case cfg.CacheDirectory != "":
		cacheDir = cfg.CacheDirectory
	case xdgActive:
		cacheDir = filepath.Join(XDGCacheRoot(), label)
	default:
		cacheDir = filepath.Join(dataDir, "cache")
	}

	var logDir string
	switch {
	case cfg.LogDirectory != "":
		logDir = cfg.LogDirectory
	case xdgActive:
		logDir = filepath.Join(cacheDir, "log")
	default:
		logDir = dataDir
	}

	statePath := filepath.Join(dataDir, "state")
	// Compatibility fallback: if state does not exist in dataDir yet, check
	// next to the config file or in legacy ~/.gdfuse/<label>/state.
	if _, err := os.Stat(statePath); os.IsNotExist(err) {
		for _, alt := range []string{
			filepath.Join(filepath.Dir(configPath), "state"),
			filepath.Join(home, ".gdfuse", label, "state"),
		} {
			if _, altErr := os.Stat(alt); altErr == nil {
				statePath = alt
				break
			}
		}
	}

	return AppDir{
		ConfigPath:  configPath,
		DataDir:     dataDir,
		CacheDir:    cacheDir,
		LogDir:      logDir,
		StatePath:   statePath,
		AppLogPath:  filepath.Join(logDir, "gdfuse.log"),
		CacheDBPath: filepath.Join(cacheDir, "cache.db"),
	}
}

// EnsureDirectories creates ConfigPath's parent, DataDir, CacheDir, and LogDir
// with mode 0700.
func (d AppDir) EnsureDirectories() error {
	for _, dir := range []string{filepath.Dir(d.ConfigPath), d.DataDir, d.CacheDir, d.LogDir} {
		if dir == "" || dir == "." {
			continue
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	return nil
}

// DiscoverLabels scans profile roots (baseDir if set, otherwise XDG
// $XDG_CONFIG_HOME/gdfuse followed by legacy ~/.gdfuse) for subdirectories
// containing a config file and returns their deduplicated sorted names.
// Hidden directories (starting with "." or "_") are skipped.
func DiscoverLabels(baseDir string, xdgBaseDir bool) []string {
	var roots []string
	if baseDir != "" {
		roots = []string{baseDir}
	} else if xdgBaseDir {
		roots = []string{XDGConfigRoot(), filepath.Join(userHome(), ".gdfuse")}
	} else {
		roots = []string{filepath.Join(userHome(), ".gdfuse"), XDGConfigRoot()}
	}

	seen := make(map[string]bool)
	var labels []string
	for _, root := range roots {
		entries, err := os.ReadDir(root)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if !e.IsDir() {
				continue
			}
			name := e.Name()
			if name == "" || name[0] == '.' || name[0] == '_' || seen[name] {
				continue
			}
			if _, err := os.Stat(filepath.Join(root, name, "config")); err == nil {
				seen[name] = true
				labels = append(labels, name)
			}
		}
	}
	sort.Strings(labels)
	return labels
}

func userHome() string {
	if h, err := os.UserHomeDir(); err == nil && h != "" {
		return h
	}
	return os.Getenv("HOME")
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
