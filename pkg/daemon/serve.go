// SPDX-License-Identifier: Apache-2.0

package daemon

import (
	"context"
	"fmt"
	"os"

	"github.com/filmil/infra-fuse/pkg/journal"
	"github.com/filmil/infra-fuse/pkg/logging"
	"github.com/filmil/infra-fuse/pkg/supervise"
	"github.com/filmil/infra-fuse/pkg/version"
	"github.com/filmil/infra-fuse/third_party/fuse"
	"github.com/golang/glog"
)

// Server is implemented by every daemon's root FUSE filesystem.
type Server interface {
	Serve(conn *fuse.Conn, j *journal.Journal, restored *journal.State, adopted bool) (<-chan error, error)
}

// HandleStartupFlags processes -version, -fuse_probe, and logging configuration.
// If handled is true, the caller should exit immediately with exitCode.
func HandleStartupFlags(daemonName string, opts CommonOptions) (handled bool, exitCode int) {
	if opts.ShowVersion {
		fmt.Print(version.String(daemonName))
		return true, 0
	}
	if supervise.HandleProbe(opts.FuseProbe) {
		return true, 0
	}
	if err := logging.Configure(opts.Log); err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", daemonName, err)
		return true, 2
	}
	return false, 0
}

// EnableFuseDebug wires third_party/fuse protocol debug logging to glog V(1).
func EnableFuseDebug(enabled bool) {
	if enabled {
		fuse.Debug = func(msg any) {
			glog.V(1).Infof("fuse: %v", msg)
		}
	}
}

// OpenConnection adopts an inherited /dev/fuse descriptor and memfd journal
// when opts.FuseFD >= 0, or mounts a fresh FUSE connection at mountpoint.
func OpenConnection(daemonName, mountpoint string, mountOpts []fuse.MountOption, opts CommonOptions) (*fuse.Conn, *journal.Journal, *journal.State, error) {
	if opts.FuseFD >= 0 {
		conn, err := supervise.Adopt(opts.FuseFD, opts.FuseProto)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("adopting /dev/fuse descriptor: %w", err)
		}
		var (
			j        *journal.Journal
			restored *journal.State
		)
		if opts.JournalFD >= 0 {
			jfile := os.NewFile(uintptr(opts.JournalFD), "journal")
			jOpen, st, jerr := journal.Open(jfile)
			if jerr != nil {
				glog.Errorf("%s: opening journal: %v; continuing without table recovery", daemonName, jerr)
			} else {
				j = jOpen
				if len(st.Nodes) > 0 {
					restored = &st
				}
			}
		}
		return conn, j, restored, nil
	}

	conn, err := fuse.Mount(mountpoint, mountOpts...)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("mounting %s: %w", mountpoint, err)
	}
	<-conn.Ready
	if err := conn.MountError; err != nil {
		_ = conn.Close()
		return nil, nil, nil, fmt.Errorf("mount error on %s: %w", mountpoint, err)
	}
	return conn, nil, nil, nil
}

// ServeUntilExit starts srv on conn and waits until serving stops or ctx is
// cancelled, unmounting mountpoint on signal when running standalone.
func ServeUntilExit(ctx context.Context, daemonName, mountpoint string, adopted bool, srv Server, conn *fuse.Conn, j *journal.Journal, restored *journal.State) int {
	serveDone, err := srv.Serve(conn, j, restored, adopted)
	if err != nil {
		glog.Errorf("%s: starting FUSE server: %v", daemonName, err)
		return 1
	}

	select {
	case err := <-serveDone:
		if err != nil {
			glog.Errorf("%s: FUSE server stopped with error: %v", daemonName, err)
			return 1
		}
		return 0
	case <-ctx.Done():
		glog.Infof("%s: signal received; shutting down", daemonName)
		if !adopted {
			_ = fuse.Unmount(mountpoint)
		}
		return 0
	}
}
