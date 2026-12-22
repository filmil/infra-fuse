// SPDX-License-Identifier: Apache-2.0

// Package version reports build stamping metadata embedded at link time.
package version

import (
	"fmt"
	"strings"
	"time"
)

// Build metadata populated via Bazel x_defs during --config=release builds.
var (
	// BuildTime is the UTC commit timestamp of the build, or zero for devel builds.
	BuildTime = time.Time{}
	// GitSHA is the git commit hash (with optional -dirty suffix), or empty for devel builds.
	GitSHA = ""
	// Release is the exact v* tag at HEAD, or empty if untagged.
	Release = ""

	buildTime = ""
)

func init() {
	GitSHA = stamped(GitSHA)
	Release = stamped(Release)
	if BuildTime.IsZero() {
		BuildTime = parseBuildTime(stamped(buildTime))
	}
}

func stamped(s string) string {
	if strings.HasPrefix(s, "{") && strings.HasSuffix(s, "}") {
		return ""
	}
	return s
}

func parseBuildTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}
	}
	return t.UTC()
}

// String returns a human-readable multi-line version summary for daemonName.
func String(daemonName string) string {
	if GitSHA == "" {
		return fmt.Sprintf("%s devel\n", daemonName)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n", daemonName)
	if Release != "" {
		fmt.Fprintf(&b, "Release:    %s\n", Release)
	}
	if !BuildTime.IsZero() {
		fmt.Fprintf(&b, "Build time: %s\n", BuildTime.In(time.UTC).Format(time.Stamp+" 2006 UTC"))
	}
	fmt.Fprintf(&b, "Git hash:   %s\n", GitSHA)
	return b.String()
}
