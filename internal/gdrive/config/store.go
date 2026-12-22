// SPDX-License-Identifier: Apache-2.0

package config

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/BurntSushi/toml"
)

// LoadState describes how a configuration file was obtained by LoadOrCreate.
type LoadState int

const (
	// LoadStateLoaded indicates an up-to-date TOML configuration was read.
	LoadStateLoaded LoadState = iota
	// LoadStateCreated indicates no configuration existed and defaults were used.
	LoadStateCreated
	// LoadStateMigrated indicates a legacy key=value configuration was read.
	LoadStateMigrated
	// LoadStateUpgraded indicates an older TOML config_version was upgraded.
	LoadStateUpgraded
)

// ErrNotFound is returned by Load when the configuration file does not exist.
var ErrNotFound = os.ErrNotExist

type groupDef struct {
	name string
	keys []string
}

var groupedTables = []groupDef{
	{"auth", []string{
		"client_id", "client_secret", "verification_code", "scope",
		"redirect_uri", "oauth2_loopback", "oauth2_loopback_port",
		"service_account_credentials_path", "service_account_user_to_impersonate",
		"token_helper", "token_helper_timeout_sec", "token_helper_ttl_sec",
	}},
	{"mount", []string{
		"metadata_cache_time", "read_only", "umask", "root_folder",
		"mount_subdir", "team_drive_id", "lost_and_found", "disable_trash",
		"delete_forever_in_trash_folder", "keep_duplicates", "mv_keep_target",
	}},
	{"docs", []string{
		"download_docs", "docs_file_extension",
		"document_format", "drawing_format", "form_format",
		"presentation_format", "spreadsheet_format", "map_format",
		"fusion_table_format", "apps_script_format",
		"document_icon", "drawing_icon", "form_icon",
		"presentation_icon", "spreadsheet_icon", "map_icon",
		"fusion_table_icon", "apps_script_icon",
		"desktop_entry_exec", "desktop_entry_as_html", "editable_docs",
	}},
	{"cache", []string{
		"max_cache_size_mb", "metadata_memory_cache",
		"metadata_memory_cache_saving_interval", "metadata_cache_backend",
		"metadata_cache_lru_entries", "sqlite3_busy_timeout",
		"data_directory", "cache_directory", "log_directory",
	}},
	{"io", []string{
		"stream_large_files", "large_file_threshold_mb", "large_file_read_only",
		"memory_buffer_size", "max_memory_cache_size", "read_ahead_buffers",
		"write_buffers", "max_upload_chunk_size", "autodetect_mime",
		"acknowledge_abuse",
	}},
	{"network", []string{
		"connect_timeout_ms", "max_download_speed", "max_upload_speed",
		"low_speed_limit", "low_speed_time", "max_retries", "curl_debug_off",
	}},
	{"async", []string{
		"async_upload_queue", "async_upload_threads",
		"async_upload_queue_max_length", "background_folder_fetching",
	}},
	{"logging", []string{
		"log_to", "debug_buffers",
	}},
}

var (
	knownKeys     map[string]bool
	boolKeys      map[string]bool
	intKeys       map[string]bool
	legacyLineRe  = regexp.MustCompile(`^[A-Za-z0-9_]+=[A-Za-z0-9_./:@+-]*(0o[0-7]+)?$`)
)

func init() {
	knownKeys = make(map[string]bool, 80)
	for _, g := range groupedTables {
		for _, k := range g.keys {
			knownKeys[k] = true
		}
	}
	boolKeys = map[string]bool{
		"read_only": true, "download_docs": true, "keep_duplicates": true,
		"docs_file_extension": true, "curl_debug_off": true,
		"delete_forever_in_trash_folder": true, "stream_large_files": true,
		"large_file_read_only": true, "lost_and_found": true,
		"metadata_memory_cache": true, "acknowledge_abuse": true,
		"write_buffers": true, "disable_trash": true, "autodetect_mime": true,
		"mv_keep_target": true, "async_upload_queue": true,
		"debug_buffers": true, "desktop_entry_as_html": true,
		"editable_docs": true, "background_folder_fetching": true,
		"oauth2_loopback": true,
	}
	intKeys = map[string]bool{
		"metadata_cache_time": true, "sqlite3_busy_timeout": true,
		"max_cache_size_mb": true, "large_file_threshold_mb": true,
		"connect_timeout_ms": true, "low_speed_limit": true,
		"low_speed_time": true, "max_retries": true,
		"max_upload_chunk_size": true, "memory_buffer_size": true,
		"max_memory_cache_size": true, "read_ahead_buffers": true,
		"metadata_memory_cache_saving_interval": true,
		"metadata_cache_lru_entries":            true,
		"async_upload_threads": true, "async_upload_queue_max_length": true,
		"oauth2_loopback_port": true,
		"token_helper_timeout_sec": true, "token_helper_ttl_sec": true,
	}
}

// Load reads and validates a configuration file in either TOML v1 or legacy
// key=value format.
func Load(path string) (*Config, LoadState, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, LoadStateLoaded, err
	}
	if classifyContent(string(data)) == formatLegacy {
		cfg, err := parseLegacy(path, string(data))
		if err != nil {
			return nil, LoadStateLoaded, err
		}
		return cfg, LoadStateMigrated, nil
	}
	cfg, upgraded, err := parseTOML(path, string(data))
	if err != nil {
		return nil, LoadStateLoaded, err
	}
	if upgraded {
		return cfg, LoadStateUpgraded, nil
	}
	return cfg, LoadStateLoaded, nil
}

// LoadOrCreate loads path if it exists or returns Default(debug) with
// LoadStateCreated when path does not exist.
func LoadOrCreate(path string, debug bool) (*Config, LoadState, error) {
	cfg, state, err := Load(path)
	if errors.Is(err, os.ErrNotExist) {
		return Default(debug), LoadStateCreated, nil
	}
	return cfg, state, err
}

// Save atomically writes cfg as minimal TOML v1 (emitting only non-default
// values grouped by section), keeping a .bak backup of the previous file.
func Save(path string, cfg *Config) error {
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("config validate: %w", err)
	}
	rendered, err := MarshalTOML(cfg)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, rendered, 0o600); err != nil {
		return err
	}
	if _, err := os.Stat(path); err == nil {
		bakPath := path + ".bak"
		_ = os.Remove(bakPath)
		if err := os.Rename(path, bakPath); err != nil {
			_ = os.Remove(tmpPath)
			return err
		}
	}
	return os.Rename(tmpPath, path)
}

// MarshalTOML encodes cfg into google-drive-ocamlfuse TOML v1 format,
// omitting keys equal to Default(false).
func MarshalTOML(cfg *Config) ([]byte, error) {
	cur := toStringMap(cfg)
	def := toStringMap(Default(false))

	var b bytes.Buffer
	fmt.Fprintf(&b, "config_version = %d\n", ConfigVersion)

	for _, g := range groupedTables {
		var lines []string
		for _, k := range g.keys {
			v := cur[k]
			if v == def[k] {
				continue
			}
			formatted, err := formatTOMLValue(k, v)
			if err != nil {
				return nil, err
			}
			lines = append(lines, fmt.Sprintf("%s = %s", k, formatted))
		}
		if len(lines) == 0 {
			continue
		}
		fmt.Fprintf(&b, "\n[%s]\n", g.name)
		for _, line := range lines {
			b.WriteString(line)
			b.WriteByte('\n')
		}
	}
	return b.Bytes(), nil
}

func formatTOMLValue(key, val string) (string, error) {
	if boolKeys[key] {
		return val, nil
	}
	if intKeys[key] {
		return val, nil
	}
	return strconv.Quote(val), nil
}

type configFormat int

const (
	formatTOML configFormat = iota
	formatLegacy
)

func classifyContent(content string) configFormat {
	hasVersion := false
	legacyCandidate := true
	scanner := bufio.NewScanner(strings.NewReader(content))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "config_version") {
			hasVersion = true
		}
		if strings.HasPrefix(line, "#") || !legacyLineRe.MatchString(line) {
			legacyCandidate = false
		}
	}
	if hasVersion {
		return formatTOML
	}
	if legacyCandidate {
		return formatLegacy
	}
	return formatTOML
}

func parseLegacy(path, content string) (*Config, error) {
	table := make(map[string]string)
	scanner := bufio.NewScanner(strings.NewReader(content))
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		eq := strings.IndexByte(line, '=')
		if eq < 0 {
			return nil, fmt.Errorf("cannot parse configuration %s: invalid line %d: %s", path, lineNum, line)
		}
		k := strings.TrimSpace(line[:eq])
		v := strings.TrimSpace(line[eq+1:])
		if k == "" {
			return nil, fmt.Errorf("cannot parse configuration %s: empty key at line %d", path, lineNum)
		}
		if _, dup := table[k]; dup {
			return nil, fmt.Errorf("cannot parse configuration %s: duplicate key %q at line %d", path, k, lineNum)
		}
		if !knownKeys[k] {
			return nil, fmt.Errorf("cannot parse configuration %s: unknown key %q", path, k)
		}
		table[k] = v
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	cfg, err := fromStringMap(table)
	if err != nil {
		return nil, fmt.Errorf("cannot parse configuration %s: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("cannot parse configuration %s: %w", path, err)
	}
	return cfg, nil
}

func parseTOML(path, content string) (*Config, bool, error) {
	var raw map[string]any
	if _, err := toml.Decode(content, &raw); err != nil {
		return nil, false, fmt.Errorf("cannot parse configuration %s: %w", path, err)
	}

	loadedVersion := 0
	if rawVer, ok := raw["config_version"]; ok {
		v, ok := rawVer.(int64)
		if !ok {
			return nil, false, fmt.Errorf("cannot parse configuration %s: config_version must be an integer", path)
		}
		if v < 0 {
			return nil, false, fmt.Errorf("cannot parse configuration %s: config_version must be >= 0", path)
		}
		if int(v) > ConfigVersion {
			return nil, false, fmt.Errorf("cannot parse configuration %s: unsupported config_version %d", path, v)
		}
		loadedVersion = int(v)
	}

	table := make(map[string]string)
	addEntry := func(k string, v any) error {
		if !knownKeys[k] {
			return fmt.Errorf("cannot parse configuration %s: unknown key %q", path, k)
		}
		if _, dup := table[k]; dup {
			return fmt.Errorf("cannot parse configuration %s: duplicate key %q", path, k)
		}
		s, err := stringifyTOMLValue(k, v)
		if err != nil {
			return fmt.Errorf("cannot parse configuration %s: %w", path, err)
		}
		table[k] = s
		return nil
	}

	for k, v := range raw {
		if k == "config_version" {
			continue
		}
		if sub, isTable := v.(map[string]any); isTable {
			for nk, nv := range sub {
				if err := addEntry(nk, nv); err != nil {
					return nil, false, err
				}
			}
			continue
		}
		if err := addEntry(k, v); err != nil {
			return nil, false, err
		}
	}

	cfg, err := fromStringMap(table)
	if err != nil {
		return nil, false, fmt.Errorf("cannot parse configuration %s: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, false, fmt.Errorf("cannot parse configuration %s: %w", path, err)
	}
	return cfg, loadedVersion < ConfigVersion, nil
}

func stringifyTOMLValue(key string, v any) (string, error) {
	switch tv := v.(type) {
	case bool:
		return strconv.FormatBool(tv), nil
	case int64:
		return strconv.FormatInt(tv, 10), nil
	case float64:
		return strconv.FormatFloat(tv, 'f', -1, 64), nil
	case string:
		return tv, nil
	default:
		return "", fmt.Errorf("unsupported TOML value type %T for key %q", v, key)
	}
}

func toStringMap(c *Config) map[string]string {
	return map[string]string{
		"metadata_cache_time":                   strconv.Itoa(c.MetadataCacheTime),
		"read_only":                             strconv.FormatBool(c.ReadOnly),
		"umask":                                 FormatUmask(c.Umask),
		"sqlite3_busy_timeout":                  strconv.Itoa(c.SQLite3BusyTimeout),
		"download_docs":                         strconv.FormatBool(c.DownloadDocs),
		"document_format":                       c.DocumentFormat,
		"document_icon":                         c.DocumentIcon,
		"drawing_format":                        c.DrawingFormat,
		"drawing_icon":                          c.DrawingIcon,
		"form_format":                           c.FormFormat,
		"form_icon":                             c.FormIcon,
		"presentation_format":                   c.PresentationFormat,
		"presentation_icon":                     c.PresentationIcon,
		"spreadsheet_format":                    c.SpreadsheetFormat,
		"spreadsheet_icon":                      c.SpreadsheetIcon,
		"map_format":                            c.MapFormat,
		"map_icon":                              c.MapIcon,
		"fusion_table_format":                   c.FusionTableFormat,
		"fusion_table_icon":                     c.FusionTableIcon,
		"apps_script_format":                    c.AppsScriptFormat,
		"apps_script_icon":                      c.AppsScriptIcon,
		"client_id":                             c.ClientID,
		"client_secret":                         c.ClientSecret,
		"verification_code":                     c.VerificationCode,
		"keep_duplicates":                       strconv.FormatBool(c.KeepDuplicates),
		"docs_file_extension":                   strconv.FormatBool(c.DocsFileExtension),
		"max_cache_size_mb":                     strconv.Itoa(c.MaxCacheSizeMB),
		"curl_debug_off":                        strconv.FormatBool(c.CurlDebugOff),
		"delete_forever_in_trash_folder":        strconv.FormatBool(c.DeleteForeverInTrashFolder),
		"stream_large_files":                    strconv.FormatBool(c.StreamLargeFiles),
		"large_file_threshold_mb":               strconv.Itoa(c.LargeFileThresholdMB),
		"large_file_read_only":                  strconv.FormatBool(c.LargeFileReadOnly),
		"connect_timeout_ms":                    strconv.Itoa(c.ConnectTimeoutMS),
		"max_download_speed":                    strconv.FormatInt(c.MaxDownloadSpeed, 10),
		"max_upload_speed":                      strconv.FormatInt(c.MaxUploadSpeed, 10),
		"low_speed_limit":                       strconv.Itoa(c.LowSpeedLimit),
		"low_speed_time":                        strconv.Itoa(c.LowSpeedTime),
		"max_retries":                           strconv.Itoa(c.MaxRetries),
		"max_upload_chunk_size":                 strconv.FormatInt(c.MaxUploadChunkSize, 10),
		"memory_buffer_size":                    strconv.Itoa(c.MemoryBufferSize),
		"max_memory_cache_size":                 strconv.Itoa(c.MaxMemoryCacheSize),
		"read_ahead_buffers":                    strconv.Itoa(c.ReadAheadBuffers),
		"lost_and_found":                        strconv.FormatBool(c.LostAndFound),
		"data_directory":                        c.DataDirectory,
		"cache_directory":                       c.CacheDirectory,
		"log_directory":                         c.LogDirectory,
		"log_to":                                c.LogTo,
		"root_folder":                           c.RootFolder,
		"mount_subdir":                          c.MountSubdir,
		"team_drive_id":                         c.TeamDriveID,
		"metadata_memory_cache":                 strconv.FormatBool(c.MetadataMemoryCache),
		"metadata_memory_cache_saving_interval": strconv.Itoa(c.MetadataMemoryCacheSavingInterval),
		"metadata_cache_backend":                c.MetadataCacheBackend,
		"metadata_cache_lru_entries":            strconv.Itoa(c.MetadataCacheLRUEntries),
		"acknowledge_abuse":                     strconv.FormatBool(c.AcknowledgeAbuse),
		"desktop_entry_exec":                    c.DesktopEntryExec,
		"write_buffers":                         strconv.FormatBool(c.WriteBuffers),
		"disable_trash":                         strconv.FormatBool(c.DisableTrash),
		"autodetect_mime":                       strconv.FormatBool(c.AutodetectMime),
		"mv_keep_target":                        strconv.FormatBool(c.MvKeepTarget),
		"async_upload_queue":                    strconv.FormatBool(c.AsyncUploadQueue),
		"async_upload_threads":                  strconv.Itoa(c.AsyncUploadThreads),
		"debug_buffers":                         strconv.FormatBool(c.DebugBuffers),
		"service_account_credentials_path":      c.ServiceAccountCredentialsPath,
		"service_account_user_to_impersonate":   c.ServiceAccountUserToImpersonate,
		"token_helper":                          c.TokenHelper,
		"token_helper_timeout_sec":              strconv.Itoa(c.TokenHelperTimeoutSec),
		"token_helper_ttl_sec":                  strconv.Itoa(c.TokenHelperTTLSec),
		"scope":                                 c.Scope,
		"redirect_uri":                          c.RedirectURI,
		"desktop_entry_as_html":                 strconv.FormatBool(c.DesktopEntryAsHTML),
		"editable_docs":                         strconv.FormatBool(c.EditableDocs),
		"async_upload_queue_max_length":         strconv.Itoa(c.AsyncUploadQueueMaxLength),
		"background_folder_fetching":            strconv.FormatBool(c.BackgroundFolderFetching),
		"oauth2_loopback":                       strconv.FormatBool(c.OAuth2Loopback),
		"oauth2_loopback_port":                  strconv.Itoa(c.OAuth2LoopbackPort),
	}
}

func fromStringMap(m map[string]string) (*Config, error) {
	c := Default(false)
	var firstErr error
	getInt := func(k string, dst *int) {
		if v, ok := m[k]; ok {
			n, err := strconv.Atoi(v)
			if err != nil && firstErr == nil {
				firstErr = fmt.Errorf("invalid integer for %s: %w", k, err)
				return
			}
			*dst = n
		}
	}
	getInt64 := func(k string, dst *int64) {
		if v, ok := m[k]; ok {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil && firstErr == nil {
				firstErr = fmt.Errorf("invalid int64 for %s: %w", k, err)
				return
			}
			*dst = n
		}
	}
	getBool := func(k string, dst *bool) {
		if v, ok := m[k]; ok {
			b, err := strconv.ParseBool(v)
			if err != nil && firstErr == nil {
				firstErr = fmt.Errorf("invalid boolean for %s: %w", k, err)
				return
			}
			*dst = b
		}
	}
	getStr := func(k string, dst *string) {
		if v, ok := m[k]; ok {
			*dst = v
		}
	}

	getInt("metadata_cache_time", &c.MetadataCacheTime)
	getBool("read_only", &c.ReadOnly)
	if v, ok := m["umask"]; ok {
		u, err := ParseUmask(v)
		if err != nil && firstErr == nil {
			firstErr = err
		} else if err == nil {
			c.Umask = u
		}
	}
	getInt("sqlite3_busy_timeout", &c.SQLite3BusyTimeout)
	getBool("download_docs", &c.DownloadDocs)
	getStr("document_format", &c.DocumentFormat)
	getStr("document_icon", &c.DocumentIcon)
	getStr("drawing_format", &c.DrawingFormat)
	getStr("drawing_icon", &c.DrawingIcon)
	getStr("form_format", &c.FormFormat)
	getStr("form_icon", &c.FormIcon)
	getStr("presentation_format", &c.PresentationFormat)
	getStr("presentation_icon", &c.PresentationIcon)
	getStr("spreadsheet_format", &c.SpreadsheetFormat)
	getStr("spreadsheet_icon", &c.SpreadsheetIcon)
	getStr("map_format", &c.MapFormat)
	getStr("map_icon", &c.MapIcon)
	getStr("fusion_table_format", &c.FusionTableFormat)
	getStr("fusion_table_icon", &c.FusionTableIcon)
	getStr("apps_script_format", &c.AppsScriptFormat)
	getStr("apps_script_icon", &c.AppsScriptIcon)
	getStr("client_id", &c.ClientID)
	getStr("client_secret", &c.ClientSecret)
	getStr("verification_code", &c.VerificationCode)
	getBool("keep_duplicates", &c.KeepDuplicates)
	getBool("docs_file_extension", &c.DocsFileExtension)
	getInt("max_cache_size_mb", &c.MaxCacheSizeMB)
	getBool("curl_debug_off", &c.CurlDebugOff)
	getBool("delete_forever_in_trash_folder", &c.DeleteForeverInTrashFolder)
	getBool("stream_large_files", &c.StreamLargeFiles)
	getInt("large_file_threshold_mb", &c.LargeFileThresholdMB)
	getBool("large_file_read_only", &c.LargeFileReadOnly)
	getInt("connect_timeout_ms", &c.ConnectTimeoutMS)
	getInt64("max_download_speed", &c.MaxDownloadSpeed)
	getInt64("max_upload_speed", &c.MaxUploadSpeed)
	getInt("low_speed_limit", &c.LowSpeedLimit)
	getInt("low_speed_time", &c.LowSpeedTime)
	getInt("max_retries", &c.MaxRetries)
	getInt64("max_upload_chunk_size", &c.MaxUploadChunkSize)
	getInt("memory_buffer_size", &c.MemoryBufferSize)
	getInt("max_memory_cache_size", &c.MaxMemoryCacheSize)
	getInt("read_ahead_buffers", &c.ReadAheadBuffers)
	getBool("lost_and_found", &c.LostAndFound)
	getStr("data_directory", &c.DataDirectory)
	getStr("cache_directory", &c.CacheDirectory)
	getStr("log_directory", &c.LogDirectory)
	getStr("log_to", &c.LogTo)
	getStr("root_folder", &c.RootFolder)
	getStr("mount_subdir", &c.MountSubdir)
	getStr("team_drive_id", &c.TeamDriveID)
	getBool("metadata_memory_cache", &c.MetadataMemoryCache)
	getInt("metadata_memory_cache_saving_interval", &c.MetadataMemoryCacheSavingInterval)
	getStr("metadata_cache_backend", &c.MetadataCacheBackend)
	getInt("metadata_cache_lru_entries", &c.MetadataCacheLRUEntries)
	getBool("acknowledge_abuse", &c.AcknowledgeAbuse)
	getStr("desktop_entry_exec", &c.DesktopEntryExec)
	getBool("write_buffers", &c.WriteBuffers)
	getBool("disable_trash", &c.DisableTrash)
	getBool("autodetect_mime", &c.AutodetectMime)
	getBool("mv_keep_target", &c.MvKeepTarget)
	getBool("async_upload_queue", &c.AsyncUploadQueue)
	getInt("async_upload_threads", &c.AsyncUploadThreads)
	getBool("debug_buffers", &c.DebugBuffers)
	getStr("service_account_credentials_path", &c.ServiceAccountCredentialsPath)
	getStr("service_account_user_to_impersonate", &c.ServiceAccountUserToImpersonate)
	getStr("token_helper", &c.TokenHelper)
	getInt("token_helper_timeout_sec", &c.TokenHelperTimeoutSec)
	getInt("token_helper_ttl_sec", &c.TokenHelperTTLSec)
	getStr("scope", &c.Scope)
	getStr("redirect_uri", &c.RedirectURI)
	getBool("desktop_entry_as_html", &c.DesktopEntryAsHTML)
	getBool("editable_docs", &c.EditableDocs)
	getInt("async_upload_queue_max_length", &c.AsyncUploadQueueMaxLength)
	getBool("background_folder_fetching", &c.BackgroundFolderFetching)
	getBool("oauth2_loopback", &c.OAuth2Loopback)
	getInt("oauth2_loopback_port", &c.OAuth2LoopbackPort)

	if firstErr != nil {
		return nil, firstErr
	}
	return c, nil
}
