// SPDX-License-Identifier: Apache-2.0

package xdg

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestXDGDirs(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", "/tmp/cfg")
	t.Setenv("XDG_DATA_HOME", "/tmp/data")
	t.Setenv("XDG_CACHE_HOME", "/tmp/cache")

	if got := ConfigDir("infra-fuse", "cloud"); got != "/tmp/cfg/infra-fuse/cloud" {
		t.Fatalf("ConfigDir = %q", got)
	}
	if got := DataDir("infra-fuse", "dropbox"); got != "/tmp/data/infra-fuse/dropbox" {
		t.Fatalf("DataDir = %q", got)
	}
	if got := CacheDir("infra-fuse", "webdav"); got != "/tmp/cache/infra-fuse/webdav" {
		t.Fatalf("CacheDir = %q", got)
	}
}

func TestExpandPath(t *testing.T) {
	home, err := os.UserHomeDir()
	if err != nil {
		t.Skip("no home dir")
	}
	if got := ExpandPath(""); got != "" {
		t.Fatalf("ExpandPath(\"\") = %q", got)
	}
	if got := ExpandPath("~"); got != home {
		t.Fatalf("ExpandPath(\"~\") = %q, want %q", got, home)
	}
	if got := ExpandPath("~/a/b"); got != filepath.Join(home, "a", "b") {
		t.Fatalf("ExpandPath(\"~/a/b\") = %q", got)
	}
	if got := ExpandPath("/abs/path"); got != "/abs/path" {
		t.Fatalf("ExpandPath(\"/abs/path\") = %q", got)
	}
}

func TestDiscoverTOML(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"z.toml", "config.toml", "a.toml", "ignore.txt"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(""), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, "subdir.toml"), 0o700); err != nil {
		t.Fatal(err)
	}

	got, err := DiscoverTOML(dir, "test-fuse")
	if err != nil {
		t.Fatalf("DiscoverTOML: %v", err)
	}
	want := []string{
		filepath.Join(dir, "config.toml"),
		filepath.Join(dir, "a.toml"),
		filepath.Join(dir, "z.toml"),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("DiscoverTOML = %v, want %v", got, want)
	}

	missing, err := DiscoverTOML(filepath.Join(dir, "nope"), "test-fuse")
	if err != nil || missing != nil {
		t.Fatalf("DiscoverTOML(missing) = (%v, %v), want (nil, nil)", missing, err)
	}
}
