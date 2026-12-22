// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package supervise

import (
	"context"

	"github.com/golang/glog"
)

// Run is only supported on Linux; on other platforms it logs an error and
// returns exit code 2.
func Run(_ context.Context, cfg Config) int {
	glog.Errorf("%s: -supervise is supported only on Linux", cfg.DaemonName)
	return 2
}

// ConnectionPath returns "" on non-Linux platforms where /sys/fs/fuse/connections
// does not exist.
func ConnectionPath(_ string) string {
	return ""
}
