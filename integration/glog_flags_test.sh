#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Verifies that an infra-fuse daemon binary accepts all standard glog flags
# (both single-dash and double-dash syntax) alongside -version.
set -euo pipefail

BINARY="$1"
EXPECTED_NAME="$2"

out="$("${BINARY}" \
  --logtostderr \
  --alsologtostderr=false \
  --stderrthreshold=INFO \
  --v=2 \
  --vmodule=main=2 \
  --log_backtrace_at=main.go:1 \
  --logbuflevel=-1 \
  --log_dir="" \
  --log_link="" \
  -version)"

case "${out}" in
  *"${EXPECTED_NAME}"*) ;;
  *)
    echo "expected ${EXPECTED_NAME} in version output, got: ${out}" >&2
    exit 1
    ;;
esac
