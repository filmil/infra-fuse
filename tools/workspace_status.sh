#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
#
# Bazel workspace status command for --config=release builds (.bazelrc).
# Emits stable keys stamped into pkg/version and a volatile GIT_STATUS key.

commit=$(git rev-parse HEAD 2>/dev/null) || commit=""
time=""
tag=""
status=""
if [ -n "$commit" ]; then
	time=$(git show -s --format=%cI HEAD)
	if ! status=$(git --no-optional-locks status --porcelain --untracked-files=no 2>/dev/null); then
		err=$(git --no-optional-locks status --porcelain --untracked-files=no 2>&1 >/dev/null)
		status="git status failed: $err"
	fi
	[ -n "$status" ] && commit="$commit-dirty"
	tag=$(git describe --tags --exact-match --match 'v[0-9]*' HEAD 2>/dev/null) || tag=""
fi
printf 'STABLE_GIT_COMMIT %s\n' "$commit"
printf 'STABLE_BUILD_TIME %s\n' "$time"
printf 'STABLE_RELEASE_TAG %s\n' "$tag"
printf 'GIT_STATUS %s\n' "$(printf '%s\n' "$status" | paste -sd ';' -)"
