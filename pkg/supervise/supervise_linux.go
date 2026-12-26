// SPDX-License-Identifier: Apache-2.0

//go:build linux

package supervise

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"

	"github.com/filmil/infra-fuse/third_party/fuse"
	"github.com/golang/glog"
)

const (
	minRestartDelay = time.Second
	maxRestartDelay = 30 * time.Second
	stableRun       = time.Minute
	stopTimeout     = 10 * time.Second
	fuseConnections = "/sys/fs/fuse/connections"
)

// Run mounts the FUSE filesystem described by cfg and supervises a child
// process executing the same binary to serve requests. Run holds /dev/fuse and
// an anonymous memfd journal open across child crashes and hang-triggered
// restarts, unmounting cleanly when ctx is cancelled, SIGTERM/SIGINT arrives,
// or the mount ends externally. It returns the process exit code.
func Run(ctx context.Context, cfg Config) int {
	name := cfg.DaemonName
	if name == "" {
		name = "fuse-daemon"
	}

	c, err := fuse.Mount(cfg.Mountpoint, cfg.MountOptions...)
	if err != nil {
		glog.Errorf("%s: mount %s: %v", name, cfg.Mountpoint, err)
		return 1
	}
	<-c.Ready
	if err := c.MountError; err != nil {
		glog.Errorf("%s: mount %s: %v", name, cfg.Mountpoint, err)
		return 1
	}
	defer c.Close()

	conn, err := connectionID(cfg.Mountpoint)
	if err != nil {
		glog.Errorf("%s: finding FUSE connection in %s: %v", name, fuseConnections, err)
		if cfg.HangTimeout > 0 {
			glog.Errorf("%s: -hang_timeout disabled because FUSE connection ID is unavailable", name)
		}
	}

	files := []*os.File{c.File()}
	jfile, err := memFile(name + "-journal")
	if err != nil {
		glog.Errorf("%s: memfd unavailable, restarts will not preserve open files: %v", name, err)
	} else {
		defer jfile.Close()
		files = append(files, jfile)
	}

	self, err := os.Executable()
	if err != nil {
		glog.Errorf("%s: resolving executable: %v", name, err)
		unmount(name, cfg.Mountpoint)
		return 1
	}

	childArgs := append(childFlags(c.Protocol(), jfile != nil), cfg.ChildArgs...)
	// When running via the multi-call infra-fuse binary (directly or through a
	// symlink), os.Executable() resolves to infra-fuse, so prepend the daemon
	// subcommand name so the respawned worker dispatches into the right daemon.
	if filepath.Base(self) != name {
		childArgs = append([]string{name}, childArgs...)
	}

	sigCtx, stopSig := signal.NotifyContext(ctx, syscall.SIGTERM, syscall.SIGINT)
	defer stopSig()

	delay := minRestartDelay
	for {
		cmd := exec.Command(self, childArgs...)
		cmd.Stdin, cmd.Stdout, cmd.Stderr = nil, os.Stdout, os.Stderr
		cmd.ExtraFiles = files
		cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}

		start := time.Now()
		if err := cmd.Start(); err != nil {
			glog.Errorf("%s: starting server child: %v", name, err)
		} else {
			exited := make(chan error, 1)
			go func() { exited <- cmd.Wait() }()

			probePath := filepath.Join(cfg.Mountpoint, ProbeName(name))
			probe(name, self, probePath)

			hung := make(chan struct{}, 1)
			stopWatch := make(chan struct{})
			if cfg.HangTimeout > 0 && conn != "" {
				go watch(self, probePath, conn, cfg.HangTimeout, hung, stopWatch)
			}

			select {
			case <-sigCtx.Done():
				glog.Infof("%s: stopping supervisor and unmounting %s", name, cfg.Mountpoint)
				close(stopWatch)
				stopChild(name, cmd, exited, conn)
				unmount(name, cfg.Mountpoint)
				return 0
			case err := <-exited:
				close(stopWatch)
				if err == nil {
					glog.Infof("%s: server exited cleanly; mount ended", name)
					unmount(name, cfg.Mountpoint)
					return 0
				}
				glog.Errorf("%s: server exited with error: %v; restarting", name, err)
			case <-hung:
				glog.Errorf("%s: server unresponsive for %v; restarting", name, cfg.HangTimeout)
				close(stopWatch)
				_ = cmd.Process.Kill()
				select {
				case <-exited:
				case <-time.After(stopTimeout):
					glog.Errorf("%s: hung server did not die; aborting FUSE connection", name)
					stopChild(name, cmd, exited, conn)
					unmount(name, cfg.Mountpoint)
					return 1
				}
				continue
			}
		}

		if time.Since(start) > stableRun {
			delay = minRestartDelay
		}
		select {
		case <-sigCtx.Done():
			glog.Infof("%s: stopping supervisor and unmounting %s", name, cfg.Mountpoint)
			unmount(name, cfg.Mountpoint)
			return 0
		case <-time.After(delay):
		}
		if delay *= 2; delay > maxRestartDelay {
			delay = maxRestartDelay
		}
	}
}

func childFlags(proto fuse.Protocol, hasJournal bool) []string {
	flags := []string{
		"-supervise=false",
		fmt.Sprintf("-fuse_fd=%d", ChildFuseFD),
		fmt.Sprintf("-fuse_proto=%d.%d", proto.Major, proto.Minor),
	}
	if hasJournal {
		flags = append(flags, fmt.Sprintf("-journal_fd=%d", ChildJournalFD))
	}
	return flags
}

func stopChild(name string, cmd *exec.Cmd, exited <-chan error, conn string) {
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return
	}
	select {
	case <-exited:
		return
	case <-time.After(stopTimeout):
	}
	_ = cmd.Process.Kill()
	select {
	case <-exited:
		return
	case <-time.After(stopTimeout):
	}
	if conn == "" {
		glog.Errorf("%s: server did not die and FUSE connection ID is unknown", name)
		return
	}
	glog.Errorf("%s: server did not die; aborting FUSE connection %s", name, conn)
	if err := os.WriteFile(filepath.Join(fuseConnections, conn, "abort"), []byte("1"), 0); err != nil {
		glog.Errorf("%s: aborting FUSE connection %s: %v", name, conn, err)
		return
	}
	<-exited
}

func watch(self, probePath, conn string, timeout time.Duration, hung chan<- struct{}, stop <-chan struct{}) {
	interval := timeout / 2
	if interval < time.Second {
		interval = time.Second
	}
	select {
	case <-stop:
		return
	case <-time.After(timeout):
	}
	for {
		select {
		case <-stop:
			return
		case <-time.After(interval):
		}
		answered := make(chan struct{}, 1)
		cmd := exec.Command(self, "-fuse_probe="+probePath)
		cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
		if err := cmd.Start(); err != nil {
			continue
		}
		go func() {
			_ = cmd.Wait()
			answered <- struct{}{}
		}()
		select {
		case <-stop:
			_ = cmd.Process.Kill()
			return
		case <-answered:
			continue
		case <-time.After(timeout):
		}
		waiting, err := os.ReadFile(filepath.Join(fuseConnections, conn, "waiting"))
		if err == nil && strings.TrimSpace(string(waiting)) != "0" {
			hung <- struct{}{}
			return
		}
		_ = cmd.Process.Kill()
	}
}

func unmount(name, mountpoint string) {
	if err := fuse.Unmount(mountpoint); err == nil {
		return
	}
	if out, err := exec.Command("fusermount", "-u", "-z", mountpoint).CombinedOutput(); err != nil {
		glog.Errorf("%s: lazy unmount %s: %v: %s", name, mountpoint, err, string(out))
	}
}

// ConnectionPath returns the kernel fusectl control directory path (for
// example "/sys/fs/fuse/connections/42") for mountpoint, or "" if unavailable.
// It reads /proc/self/mountinfo and never stats mountpoint directly.
func ConnectionPath(mountpoint string) string {
	id, err := connectionID(mountpoint)
	if err != nil {
		return ""
	}
	return filepath.Join(fuseConnections, id)
}

func connectionID(mountpoint string) (string, error) {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return "", err
	}
	// Resolve symlinks only on the parent directory so we never issue a FUSE
	// request against mountpoint itself before a server is running.
	if dir, err := filepath.EvalSymlinks(filepath.Dir(mountpoint)); err == nil {
		mountpoint = filepath.Join(dir, filepath.Base(mountpoint))
	}
	id := mountMinor(string(data), mountpoint)
	if id == "" {
		return "", errors.New("no mount at " + mountpoint)
	}
	if _, err := os.Stat(filepath.Join(fuseConnections, id)); err != nil {
		return "", err
	}
	return id, nil
}

func mountMinor(mountinfo, mountpoint string) string {
	id := ""
	for _, line := range strings.Split(mountinfo, "\n") {
		f := strings.Fields(line)
		if len(f) > 4 && unescapeMountinfo(f[4]) == mountpoint {
			if _, minor, ok := strings.Cut(f[2], ":"); ok {
				id = minor
			}
		}
	}
	return id
}

func unescapeMountinfo(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if v, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func probe(name, self, path string) {
	cmd := exec.Command(self, "-fuse_probe="+path)
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		glog.Errorf("%s: probing mount: %v", name, err)
		return
	}
	go func() { _ = cmd.Wait() }()
}

func memFile(name string) (*os.File, error) {
	const mfdCloexec = 1
	p, err := syscall.BytePtrFromString(name)
	if err != nil {
		return nil, err
	}
	if !memfdKnown {
		return nil, errors.New("memfd_create: unknown on this architecture")
	}
	fd, _, errno := syscall.Syscall(uintptr(sysMemfdCreate), uintptr(unsafe.Pointer(p)), mfdCloexec, 0)
	if errno != 0 {
		return nil, errors.New("memfd_create: " + errno.Error())
	}
	return os.NewFile(fd, name), nil
}
