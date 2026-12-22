#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Arguments:
#   $1  Runfiles-relative path to the gdrive-fuse binary.
#
# Exit status:
#   0  gdrive-fuse -version exited 0 and printed "gdrive-fuse"
#   1  binary failed or emitted unexpected version output

set -euo pipefail

BIN="${1:?missing path to gdrive-fuse binary}"
OUT="$("${BIN}" -version)"
echo "${OUT}"
grep -q "gdrive-fuse" <<< "${OUT}"
