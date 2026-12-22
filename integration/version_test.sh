#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Arguments:
#   $1  Runfiles-relative path to the daemon binary.
#   $2  Expected daemon name in -version output (defaults to "gdrive-fuse").
#
# Exit status:
#   0  binary -version exited 0 and printed the expected daemon name
#   1  binary failed or emitted unexpected version output

set -euo pipefail

BIN="${1:?missing path to daemon binary}"
EXPECTED="${2:-gdrive-fuse}"
OUT="$("${BIN}" -version)"
echo "${OUT}"
grep -q "${EXPECTED}" <<< "${OUT}"
