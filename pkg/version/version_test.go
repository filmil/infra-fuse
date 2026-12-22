// SPDX-License-Identifier: Apache-2.0

package version

import (
	"strings"
	"testing"
	"time"
)

func TestStamped(t *testing.T) {
	if got := stamped("{STABLE_GIT_COMMIT}"); got != "" {
		t.Fatalf("stamped placeholder = %q, want empty", got)
	}
	if got := stamped("abc123"); got != "abc123" {
		t.Fatalf("stamped value = %q, want abc123", got)
	}
}

func TestStringDevel(t *testing.T) {
	origSHA, origRel, origTime := GitSHA, Release, BuildTime
	t.Cleanup(func() {
		GitSHA, Release, BuildTime = origSHA, origRel, origTime
	})
	GitSHA, Release, BuildTime = "", "", time.Time{}
	if got := String("gdrive-fuse"); got != "gdrive-fuse devel\n" {
		t.Fatalf("String() = %q, want %q", got, "gdrive-fuse devel\n")
	}
}

func TestStringStamped(t *testing.T) {
	origSHA, origRel, origTime := GitSHA, Release, BuildTime
	t.Cleanup(func() {
		GitSHA, Release, BuildTime = origSHA, origRel, origTime
	})
	GitSHA = "deadbeef"
	Release = "v0.1.0"
	BuildTime = parseBuildTime("2026-12-22T09:00:00Z")
	got := String("gdrive-fuse")
	for _, want := range []string{"gdrive-fuse", "Release:    v0.1.0", "Git hash:   deadbeef", "2026 UTC"} {
		if !strings.Contains(got, want) {
			t.Errorf("String() = %q, missing %q", got, want)
		}
	}
}
