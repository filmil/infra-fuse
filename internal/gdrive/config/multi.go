// SPDX-License-Identifier: Apache-2.0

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

// MultiAccountEntry holds one resolved account definition from a multi-account
// mount configuration file.
type MultiAccountEntry struct {
	// Label is the account identifier (for example "filmil@gmail.com").
	Label string
	// Config is the resolved per-account Config inheriting shared defaults.
	Config *Config
	// ConfigPath is the source configuration file path used for this account.
	ConfigPath string
}

// MultiAccountConfig holds shared defaults and per-account entries loaded from
// a single multi-account TOML configuration file.
type MultiAccountConfig struct {
	// Defaults holds shared top-level defaults applied to every account.
	Defaults *Config
	// Accounts holds resolved per-account entries ordered deterministically by label.
	Accounts []MultiAccountEntry
}

// DefaultMultiConfigPath returns the default XDG multi-account mount
// configuration path ($XDG_CONFIG_HOME/gdfuse/config.toml).
func DefaultMultiConfigPath() string {
	return filepath.Join(XDGConfigRoot(), "config.toml")
}

// IsMultiAccountFile reports whether path exists and is a TOML configuration
// file defining an [accounts] table.
func IsMultiAccountFile(path string) (bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	if classifyContent(string(data)) == formatLegacy {
		return false, nil
	}
	var raw map[string]any
	if _, err := toml.Decode(string(data), &raw); err != nil {
		return false, nil
	}
	_, hasAccounts := raw["accounts"]
	return hasAccounts, nil
}

// LoadMultiAccount reads a multi-account TOML configuration file containing an
// [accounts.<label>] table alongside optional shared top-level settings.
//
// Each account inherits the top-level shared settings (or loads a referenced
// per-account config_path) and overlays any per-account keys or nested section
// tables such as [accounts."user@example.com".mount].
func LoadMultiAccount(path string) (*MultiAccountConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var raw map[string]any
	if _, err := toml.Decode(string(data), &raw); err != nil {
		return nil, fmt.Errorf("cannot parse multi-account config %s: %w", path, err)
	}
	if rawVer, ok := raw["config_version"]; ok {
		v, ok := rawVer.(int64)
		if !ok || v < 0 || int(v) > ConfigVersion {
			return nil, fmt.Errorf("cannot parse multi-account config %s: unsupported config_version %v", path, rawVer)
		}
	}

	rawAccounts, ok := raw["accounts"]
	if !ok {
		return nil, fmt.Errorf("multi-account config %s missing [accounts] table", path)
	}
	acctMap, ok := rawAccounts.(map[string]any)
	if !ok || len(acctMap) == 0 {
		return nil, fmt.Errorf("multi-account config %s has empty [accounts] table", path)
	}

	// Collect shared top-level settings (everything except config_version and accounts).
	baseTable := make(map[string]string)
	for k, v := range raw {
		if k == "config_version" || k == "accounts" {
			continue
		}
		if err := flattenConfigEntries(baseTable, k, v); err != nil {
			return nil, fmt.Errorf("cannot parse multi-account config %s: %w", path, err)
		}
	}
	defaultsCfg, err := fromStringMap(baseTable)
	if err != nil {
		return nil, fmt.Errorf("cannot parse multi-account config %s: %w", path, err)
	}
	if err := defaultsCfg.Validate(); err != nil {
		return nil, fmt.Errorf("cannot parse multi-account config %s: %w", path, err)
	}

	var keys []string
	for k := range acctMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	seenSubdirs := make(map[string]string)
	entries := make([]MultiAccountEntry, 0, len(keys))
	for _, key := range keys {
		rawEntry := acctMap[key]
		entryMap, ok := rawEntry.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("multi-account config %s: accounts.%q must be a table", path, key)
		}

		label := key
		if rawLabel, hasLabel := entryMap["label"]; hasLabel {
			s, ok := rawLabel.(string)
			if !ok || strings.TrimSpace(s) == "" {
				return nil, fmt.Errorf("multi-account config %s: accounts.%q label must be a non-empty string", path, key)
			}
			label = strings.TrimSpace(s)
		}
		if err := validateAccountLabel(label); err != nil {
			return nil, fmt.Errorf("multi-account config %s: %w", path, err)
		}

		// Start from shared defaults, or from an explicit per-account config_path.
		mergedTable := make(map[string]string, len(baseTable))
		for k, v := range baseTable {
			mergedTable[k] = v
		}
		cfgSourcePath := path
		if rawCfgPath, hasCfgPath := entryMap["config_path"]; hasCfgPath {
			cp, ok := rawCfgPath.(string)
			if !ok || strings.TrimSpace(cp) == "" {
				return nil, fmt.Errorf("multi-account config %s: accounts.%q config_path must be a non-empty string", path, key)
			}
			resolvedCP := expandHome(strings.TrimSpace(cp))
			if !filepath.IsAbs(resolvedCP) {
				resolvedCP = filepath.Join(filepath.Dir(path), resolvedCP)
			}
			refCfg, _, err := Load(resolvedCP)
			if err != nil {
				return nil, fmt.Errorf("multi-account config %s: accounts.%q loading config_path %s: %w", path, key, resolvedCP, err)
			}
			// Overlay non-default values from referenced config onto shared defaults.
			refMap := toStringMap(refCfg)
			defMap := toStringMap(Default(false))
			for rk, rv := range refMap {
				if rv != defMap[rk] {
					mergedTable[rk] = rv
				}
			}
			cfgSourcePath = resolvedCP
		}

		// Collect per-account overrides (rejecting duplicates within one account).
		acctOverrides := make(map[string]string)
		for ek, ev := range entryMap {
			if ek == "label" || ek == "config_path" {
				continue
			}
			if err := flattenConfigEntries(acctOverrides, ek, ev); err != nil {
				return nil, fmt.Errorf("multi-account config %s: accounts.%q: %w", path, key, err)
			}
		}
		for ek, ev := range acctOverrides {
			mergedTable[ek] = ev
		}

		acctCfg, err := fromStringMap(mergedTable)
		if err != nil {
			return nil, fmt.Errorf("multi-account config %s: accounts.%q: %w", path, key, err)
		}
		if err := acctCfg.Validate(); err != nil {
			return nil, fmt.Errorf("multi-account config %s: accounts.%q: %w", path, key, err)
		}
		subdir := acctCfg.EffectiveMountSubdir(label)
		if prevKey, dup := seenSubdirs[subdir]; dup {
			return nil, fmt.Errorf("multi-account config %s: duplicate mount_subdir %q for accounts.%q and accounts.%q", path, subdir, prevKey, key)
		}
		seenSubdirs[subdir] = key
		entries = append(entries, MultiAccountEntry{
			Label:      label,
			Config:     acctCfg,
			ConfigPath: cfgSourcePath,
		})
	}

	return &MultiAccountConfig{
		Defaults: defaultsCfg,
		Accounts: entries,
	}, nil
}

func flattenConfigEntries(dst map[string]string, k string, v any) error {
	if sub, isTable := v.(map[string]any); isTable {
		for nk, nv := range sub {
			if err := flattenConfigEntries(dst, nk, nv); err != nil {
				return err
			}
		}
		return nil
	}
	if !knownKeys[k] {
		return fmt.Errorf("unknown key %q", k)
	}
	if _, dup := dst[k]; dup {
		return fmt.Errorf("duplicate key %q", k)
	}
	s, err := stringifyTOMLValue(k, v)
	if err != nil {
		return err
	}
	dst[k] = s
	return nil
}

func validateAccountLabel(label string) error {
	if label == "" {
		return errors.New("account label cannot be empty")
	}
	if strings.Contains(label, "/") || label == "." || label == ".." {
		return fmt.Errorf("invalid account label %q", label)
	}
	switch label {
	case ".status", "README.md", "AGENTS.md":
		return fmt.Errorf("account label %q conflicts with reserved mount root entry", label)
	}
	return nil
}

func expandHome(p string) string {
	if p == "~" {
		return userHome()
	}
	if strings.HasPrefix(p, "~/") {
		return filepath.Join(userHome(), p[2:])
	}
	return p
}
