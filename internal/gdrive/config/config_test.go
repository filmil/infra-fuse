// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestTOMLRoundTripAndGroupedSections(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "config")

	cfg := Default(false)
	cfg.ClientID = "test-client.apps.googleusercontent.com"
	cfg.ClientSecret = "test-secret"
	cfg.MaxCacheSizeMB = 2048
	cfg.StreamLargeFiles = true
	cfg.LargeFileThresholdMB = 32
	cfg.DataDirectory = "/data/filmil/gdfuse/test/data"
	cfg.CacheDirectory = "/data/filmil/gdfuse/test/cache"
	cfg.Umask = 0o027
	cfg.AsyncUploadQueue = true

	if err := Save(p, cfg); err != nil {
		t.Fatalf("Save: %v", err)
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	text := string(raw)
	for _, want := range []string{
		"config_version = 1",
		"[auth]",
		"[cache]",
		"[io]",
		`data_directory = "/data/filmil/gdfuse/test/data"`,
		`umask = "0o027"`,
		"max_cache_size_mb = 2048",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("saved TOML missing %q:\n%s", want, text)
		}
	}

	loaded, st, err := Load(p)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if st != LoadStateLoaded {
		t.Fatalf("LoadState = %v, want LoadStateLoaded", st)
	}
	if *loaded != *cfg {
		t.Fatalf("loaded mismatch:\ngot:  %+v\nwant: %+v", loaded, cfg)
	}
}

func TestLegacyKeyValueLoadAndMigration(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "config")
	legacy := strings.Join([]string{
		"client_id=legacy-id",
		"client_secret=legacy-secret",
		"max_cache_size_mb=1024",
		"metadata_cache_time=120",
		"read_only=true",
		"umask=0o022",
		"stream_large_files=true",
	}, "\n") + "\n"
	if err := os.WriteFile(p, []byte(legacy), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	cfg, st, err := Load(p)
	if err != nil {
		t.Fatalf("Load legacy: %v", err)
	}
	if st != LoadStateMigrated {
		t.Fatalf("LoadState = %v, want LoadStateMigrated", st)
	}
	if cfg.ClientID != "legacy-id" || cfg.MaxCacheSizeMB != 1024 || !cfg.ReadOnly || cfg.Umask != 0o022 {
		t.Fatalf("unexpected legacy parsed config: %+v", cfg)
	}
}

func TestRejectUnknownAndDuplicateKeys(t *testing.T) {
	dir := t.TempDir()
	unknownPath := filepath.Join(dir, "unknown")
	if err := os.WriteFile(unknownPath, []byte("config_version = 1\n[mount]\nno_such_key = true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Load(unknownPath); err == nil {
		t.Fatalf("expected error for unknown TOML key")
	}

	dupPath := filepath.Join(dir, "dup")
	if err := os.WriteFile(dupPath, []byte("read_only=true\nread_only=false\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Load(dupPath); err == nil {
		t.Fatalf("expected error for duplicate legacy key")
	}
}

func TestValidationBounds(t *testing.T) {
	c := Default(false)
	c.MemoryBufferSize = 64 * 1024
	if err := c.Validate(); err == nil {
		t.Fatalf("expected validation error for memory_buffer_size < 128 KiB")
	}
	c = Default(false)
	c.MaxMemoryCacheSize = c.MemoryBufferSize - 1
	if err := c.Validate(); err == nil {
		t.Fatalf("expected validation error for max_memory_cache_size < memory_buffer_size")
	}
}

func TestStateRoundTrip(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "state")
	now := time.Date(2026, 12, 22, 8, 30, 0, 0, time.UTC)
	st := &State{
		AuthRequestID:   "req-1",
		AuthRequestDate: now,
		RefreshToken:    "1//refresh-token",
		LastAccessToken: "ya29.access",
		AccessTokenDate: now,
		SavedVersion:    ApplicationVersion,
	}
	if err := SaveStateFile(p, st); err != nil {
		t.Fatalf("SaveStateFile: %v", err)
	}
	got, err := LoadStateFile(p)
	if err != nil {
		t.Fatalf("LoadStateFile: %v", err)
	}
	if got.RefreshToken != st.RefreshToken || got.LastAccessToken != st.LastAccessToken || !got.AccessTokenDate.Equal(now) {
		t.Fatalf("state mismatch:\ngot:  %+v\nwant: %+v", got, st)
	}
}

func TestApplyDocsMode(t *testing.T) {
	c := Default(false)
	changed, err := ApplyDocsMode(c, "msoffice")
	if err != nil || !changed {
		t.Fatalf("ApplyDocsMode(msoffice) = (%v, %v), want (true, nil)", changed, err)
	}
	if c.DocumentFormat != "docx" || c.SpreadsheetFormat != "xlsx" || c.PresentationFormat != "pptx" {
		t.Fatalf("unexpected msoffice formats: %+v", c)
	}
	if _, err := ApplyDocsMode(c, "bogus"); err == nil {
		t.Fatalf("expected error for bogus docs mode")
	}
}

func TestXDGDefaultAndLegacyFallback(t *testing.T) {
	tmp := t.TempDir()
	homeDir := filepath.Join(tmp, "home")
	xdgCfg := filepath.Join(tmp, "xdg-config")
	xdgData := filepath.Join(tmp, "xdg-data")
	xdgCache := filepath.Join(tmp, "xdg-cache")

	t.Setenv("HOME", homeDir)
	t.Setenv("XDG_CONFIG_HOME", xdgCfg)
	t.Setenv("XDG_DATA_HOME", xdgData)
	t.Setenv("XDG_CACHE_HOME", xdgCache)

	// New profile defaults to XDG locations.
	cfgPath, xdg := ResolveConfigPath("", "", "user@example.com", true)
	if !xdg {
		t.Fatalf("expected xdg=true for new profile")
	}
	wantCfg := filepath.Join(xdgCfg, "gdfuse", "user@example.com", "config")
	if cfgPath != wantCfg {
		t.Fatalf("cfgPath = %q, want %q", cfgPath, wantCfg)
	}
	appDir := ResolveAppDir(Default(false), cfgPath, "", "user@example.com", xdg)
	if appDir.DataDir != filepath.Join(xdgData, "gdfuse", "user@example.com") {
		t.Errorf("DataDir = %q", appDir.DataDir)
	}
	if appDir.CacheDir != filepath.Join(xdgCache, "gdfuse", "user@example.com") {
		t.Errorf("CacheDir = %q", appDir.CacheDir)
	}

	// Existing legacy ~/.gdfuse/<label>/config is automatically reused when XDG config is absent.
	legacyDir := filepath.Join(homeDir, ".gdfuse", "legacy@example.com")
	if err := os.MkdirAll(legacyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyDir, "config"), []byte("config_version = 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Hidden/probe directories like _cfgprobe must be skipped by DiscoverLabels.
	if err := os.MkdirAll(filepath.Join(homeDir, ".gdfuse", "_cfgprobe"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(homeDir, ".gdfuse", "_cfgprobe", "config"), []byte("config_version = 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	legacyPath, legacyXDG := ResolveConfigPath("", "", "legacy@example.com", true)
	if legacyXDG || legacyPath != filepath.Join(legacyDir, "config") {
		t.Fatalf("legacy fallback = (%q, %v), want (%q, false)", legacyPath, legacyXDG, filepath.Join(legacyDir, "config"))
	}

	// DiscoverLabels merges XDG and legacy profiles and skips _cfgprobe.
	if err := os.MkdirAll(filepath.Join(xdgCfg, "gdfuse", "user@example.com"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(xdgCfg, "gdfuse", "user@example.com", "config"), []byte("config_version = 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	labels := DiscoverLabels("", true)
	if len(labels) != 2 || labels[0] != "legacy@example.com" || labels[1] != "user@example.com" {
		t.Fatalf("DiscoverLabels = %v, want [legacy@example.com user@example.com]", labels)
	}
}

func TestMetadataCacheBackendConfigRoundTripAndValidation(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config")
	cfg := Default(false)
	cfg.MetadataCacheBackend = "sqlite-lru"
	cfg.MetadataCacheLRUEntries = 2048

	if err := Save(cfgPath, cfg); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, state, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if state != LoadStateLoaded {
		t.Fatalf("LoadState = %v, want LoadStateLoaded", state)
	}
	if loaded.MetadataCacheBackend != "sqlite-lru" || loaded.MetadataCacheLRUEntries != 2048 {
		t.Fatalf("loaded cache backend = (%q, %d), want (sqlite-lru, 2048)",
			loaded.MetadataCacheBackend, loaded.MetadataCacheLRUEntries)
	}

	bad := Default(false)
	bad.MetadataCacheBackend = "invalid"
	if err := bad.Validate(); err == nil {
		t.Fatalf("expected Validate error for invalid metadata_cache_backend")
	}
	badLRU := Default(false)
	badLRU.MetadataCacheLRUEntries = -1
	if err := badLRU.Validate(); err == nil {
		t.Fatalf("expected Validate error for negative metadata_cache_lru_entries")
	}
}

func TestTokenHelperConfigRoundTripAndValidation(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config")
	cfg := Default(false)
	cfg.TokenHelper = "gcloud auth print-access-token"
	cfg.TokenHelperTimeoutSec = 15
	cfg.TokenHelperTTLSec = 1800

	if err := Save(cfgPath, cfg); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, state, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if state != LoadStateLoaded {
		t.Fatalf("LoadState = %v, want LoadStateLoaded", state)
	}
	if loaded.TokenHelper != cfg.TokenHelper || loaded.TokenHelperTimeoutSec != 15 || loaded.TokenHelperTTLSec != 1800 {
		t.Fatalf("loaded token helper = (%q, %d, %d)", loaded.TokenHelper, loaded.TokenHelperTimeoutSec, loaded.TokenHelperTTLSec)
	}

	bad := Default(false)
	bad.TokenHelperTimeoutSec = -1
	if err := bad.Validate(); err == nil {
		t.Fatalf("expected validation error for negative token_helper_timeout_sec")
	}
}

func TestMountSubdirRoundTripAndValidation(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config")
	cfg := Default(false)
	cfg.RootFolder = "/Work"
	cfg.MountSubdir = "work-drive"

	if err := Save(cfgPath, cfg); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, _, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if loaded.MountSubdir != "work-drive" {
		t.Fatalf("MountSubdir = %q, want work-drive", loaded.MountSubdir)
	}
	if got := loaded.EffectiveMountSubdir("filmil@gmail.com"); got != "work-drive" {
		t.Fatalf("EffectiveMountSubdir = %q, want work-drive", got)
	}
	if got := Default(false).EffectiveMountSubdir("filmil@gmail.com"); got != "filmil@gmail.com" {
		t.Fatalf("EffectiveMountSubdir(default) = %q, want filmil@gmail.com", got)
	}

	for _, bad := range []string{"a/b", ".", "..", ".status", "README.md", "AGENTS.md"} {
		c := Default(false)
		c.MountSubdir = bad
		if err := c.Validate(); err == nil {
			t.Errorf("expected Validate error for mount_subdir %q", bad)
		}
	}
}
