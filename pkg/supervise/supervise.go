// SPDX-License-Identifier: Apache-2.0

// Package supervise decouples FUSE kernel mount ownership from the serving
// process so that crashes or hangs in the serving daemon do not break the
// mountpoint.
package supervise

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/filmil/infra-fuse/third_party/fuse"
)

const (
	// ChildFuseFD is the inherited file descriptor number for /dev/fuse in the
	// supervised child process (first entry of exec.Cmd.ExtraFiles).
	ChildFuseFD = 3

	// ChildJournalFD is the inherited file descriptor number for the in-memory
	// FUSE table journal in the supervised child process.
	ChildJournalFD = 4

	// AbortLostWindow is the number of FUSE request IDs below the first
	// ordinary post-restart request that an adopted server answers with EIO.
	AbortLostWindow = 1 << 16
)

// Config configures the FUSE mount supervisor loop.
type Config struct {
	// DaemonName identifies the daemon in logs, memfd names, and probe paths.
	DaemonName string
	// Mountpoint is the absolute directory path where the FUSE mount is created.
	Mountpoint string
	// MountOptions are forwarded directly to fuse.Mount.
	MountOptions []fuse.MountOption
	// HangTimeout restarts the serving child if memory-backed probes go
	// unanswered while kernel requests wait for this duration. Zero disables
	// the hang watchdog.
	HangTimeout time.Duration
	// ChildArgs are the command-line arguments appended after the internal
	// adoption flags when spawning the serving child process.
	ChildArgs []string
}

// ProbeName returns the synthetic top-level filename that a supervised daemon
// must answer from memory with ENOENT (without network or disk I/O) so the
// supervisor can probe server responsiveness and trigger lost-request cleanup.
func ProbeName(daemonName string) string {
	return "._" + daemonName + "-probe"
}

// HandleProbe performs a single stat of probePath when non-empty, returning
// true if the process was invoked solely as a supervisor probe helper.
func HandleProbe(probePath string) bool {
	if probePath == "" {
		return false
	}
	_, _ = os.Stat(probePath)
	return true
}

// Adopt attaches to an already-mounted /dev/fuse file descriptor fuseFD whose
// FUSE_INIT handshake completed with protocol version protoStr ("Major.Minor").
func Adopt(fuseFD int, protoStr string) (*fuse.Conn, error) {
	var p fuse.Protocol
	if _, err := fmt.Sscanf(protoStr, "%d.%d", &p.Major, &p.Minor); err != nil {
		return nil, fmt.Errorf("supervise: bad fuse_proto %q: %w", protoStr, err)
	}
	return fuse.Adopt(os.NewFile(uintptr(fuseFD), "/dev/fuse"), p)
}

// ArgsWithout returns a copy of args omitting boolean flag name in any form
// (-name, --name, -name=value, --name=value), stopping at "--".
func ArgsWithout(args []string, name string) []string {
	var out []string
	for i, a := range args {
		if a == "--" {
			return append(out, args[i:]...)
		}
		trimmed := strings.TrimLeft(a, "-")
		if len(trimmed) < len(a) && (trimmed == name || strings.HasPrefix(trimmed, name+"=")) {
			continue
		}
		out = append(out, a)
	}
	return out
}
