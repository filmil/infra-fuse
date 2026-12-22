// SPDX-License-Identifier: Apache-2.0

// Command sftp-fuse mounts one or more SSH/SFTP hosts under a single FUSE
// mount point with automatic reconnection and fortified mount supervision.
//
// Exit statuses:
//   - 0: clean exit (version printed, or unmount/signal shutdown)
//   - 1: runtime, configuration, or mount error
//   - 2: invalid CLI arguments or missing mountpoint
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"

	sftpclient "github.com/filmil/infra-fuse/internal/sftp/client"
	sftpconfig "github.com/filmil/infra-fuse/internal/sftp/config"
	sftpfs "github.com/filmil/infra-fuse/internal/sftp/fs"
	"github.com/filmil/infra-fuse/pkg/journal"
	"github.com/filmil/infra-fuse/pkg/logging"
	"github.com/filmil/infra-fuse/pkg/supervise"
	"github.com/filmil/infra-fuse/pkg/version"
	"github.com/filmil/infra-fuse/third_party/fuse"
	"github.com/golang/glog"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	defer glog.Flush()

	opts, err := parseCLI(args, os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		glog.Errorf("%s: %v", sftpfs.DaemonName, err)
		return 2
	}
	if opts.showVersion {
		fmt.Print(version.String(sftpfs.DaemonName))
		return 0
	}
	if supervise.HandleProbe(opts.fuseProbe) {
		return 0
	}
	if err := logging.Configure(opts.log); err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", sftpfs.DaemonName, err)
		return 2
	}
	if opts.mountpoint == "" {
		glog.Errorf("%s: missing mountpoint argument (use -h for usage)", sftpfs.DaemonName)
		return 2
	}

	mountpoint, err := filepath.Abs(opts.mountpoint)
	if err != nil {
		glog.Errorf("%s: resolving mountpoint %s: %v", sftpfs.DaemonName, opts.mountpoint, err)
		return 1
	}
	// Never stat mountpoint in an adopted -supervise worker (fuse_fd >= 0):
	// the supervisor already owns the mounted FUSE endpoint, so os.Stat would
	// self-deadlock waiting for this worker to serve FUSE_GETATTR.
	if opts.fuseFD < 0 {
		if err := validateMountpoint(mountpoint); err != nil {
			glog.Errorf("%s: %v", sftpfs.DaemonName, err)
			return 1
		}
	}

	mountOpts, forceRO := buildMountOptions(opts)
	hosts, code := loadHostConfigs(opts, forceRO)
	if code != 0 {
		return code
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	// Verify SSH and SFTP login for every configured host before mounting so
	// missing SSH keys or broken credentials fail fast instead of hanging reads.
	// Adopted workers (fuse_fd >= 0) skip preflight to preserve live mounts
	// across transient network drops.
	if opts.fuseFD < 0 && !opts.skipLoginCheck {
		if err := preflightHosts(ctx, hosts); err != nil {
			glog.Errorf("%s: startup login check failed: %v", sftpfs.DaemonName, err)
			return 1
		}
	}

	// Supervisor mode owns /dev/fuse + memfd journal and recycles the worker
	// on crashes or hang-timeout stalls without breaking the mountpoint.
	if opts.supervise && opts.fuseFD < 0 {
		childArgs := supervise.ArgsWithout(args, "supervise")
		return supervise.Run(ctx, supervise.Config{
			DaemonName:   sftpfs.DaemonName,
			Mountpoint:   mountpoint,
			MountOptions: mountOpts,
			HangTimeout:  opts.hangTimeout,
			ChildArgs:    childArgs,
		})
	}

	if opts.fuseDebug {
		fuse.Debug = func(msg any) {
			glog.V(1).Infof("fuse: %v", msg)
		}
	}

	adopted := opts.fuseFD >= 0
	hostMounts := make([]sftpfs.HostMount, 0, len(hosts))
	managers := make([]*sftpclient.SessionManager, 0, len(hosts))
	defer func() {
		for _, sm := range managers {
			_ = sm.Close()
		}
	}()

	for _, h := range hosts {
		sm := sftpclient.NewSessionManager(h)
		managers = append(managers, sm)
		hostMounts = append(hostMounts, sftpfs.HostMount{
			Name:   h.EffectiveMountDir(),
			Config: h,
			Client: sm,
		})
	}

	var (
		conn     *fuse.Conn
		j        *journal.Journal
		restored *journal.State
	)
	if adopted {
		conn, err = supervise.Adopt(opts.fuseFD, opts.fuseProto)
		if err != nil {
			glog.Errorf("%s: adopting /dev/fuse descriptor: %v", sftpfs.DaemonName, err)
			return 1
		}
		if opts.journalFD >= 0 {
			jfile := os.NewFile(uintptr(opts.journalFD), "journal")
			jOpen, st, jerr := journal.Open(jfile)
			if jerr != nil {
				glog.Errorf("%s: opening journal: %v; continuing without table recovery", sftpfs.DaemonName, jerr)
			} else {
				j = jOpen
				if len(st.Nodes) > 0 {
					restored = &st
				}
			}
		}
	} else {
		conn, err = fuse.Mount(mountpoint, mountOpts...)
		if err != nil {
			glog.Errorf("%s: mounting %s: %v", sftpfs.DaemonName, mountpoint, err)
			return 1
		}
		<-conn.Ready
		if err := conn.MountError; err != nil {
			glog.Errorf("%s: mount error on %s: %v", sftpfs.DaemonName, mountpoint, err)
			_ = conn.Close()
			return 1
		}
	}
	defer conn.Close()

	for _, sm := range managers {
		sm.Start(ctx)
	}

	ffs := sftpfs.NewMultiFuseFS(sftpfs.MultiOptions{
		Mountpoint:      mountpoint,
		FuseControlPath: supervise.ConnectionPath(mountpoint),
		Hosts:           hostMounts,
		Supervised:      adopted,
		HangTimeout:     opts.hangTimeout,
	})
	serveDone, err := ffs.Serve(conn, j, restored, adopted)
	if err != nil {
		glog.Errorf("%s: starting FUSE server: %v", sftpfs.DaemonName, err)
		return 1
	}

	select {
	case err := <-serveDone:
		if err != nil {
			glog.Errorf("%s: FUSE server stopped with error: %v", sftpfs.DaemonName, err)
			return 1
		}
		return 0
	case <-ctx.Done():
		glog.Infof("%s: signal received; shutting down", sftpfs.DaemonName)
		if !adopted {
			_ = fuse.Unmount(mountpoint)
		}
		return 0
	}
}

func loadHostConfigs(opts *cliOptions, forceRO bool) ([]*sftpconfig.HostConfig, int) {
	var (
		cfg        *sftpconfig.Config
		err        error
		configDesc string
	)
	if len(opts.configPaths) > 0 {
		configDesc = fmt.Sprintf("%v", opts.configPaths)
		cfg, err = sftpconfig.LoadMultiple(opts.configPaths)
	} else {
		configDir := sftpconfig.DefaultConfigDir()
		configDesc = configDir
		discovered, derr := sftpconfig.DiscoverConfigPaths(configDir)
		if derr != nil {
			glog.Errorf("%s: discovering configs in %s: %v", sftpfs.DaemonName, configDir, derr)
			return nil, 1
		}
		if len(discovered) > 0 {
			cfg, err = sftpconfig.LoadMultiple(discovered)
		} else {
			cfg = sftpconfig.Default()
		}
	}
	if err != nil {
		glog.Errorf("%s: loading config %s: %v", sftpfs.DaemonName, configDesc, err)
		return nil, 1
	}

	if opts.sshConfigPath != "" {
		cfg.SSHConfigPath = opts.sshConfigPath
	}
	if opts.attrTTL > 0 {
		cfg.AttrCacheTTL = sftpconfig.Duration{Duration: opts.attrTTL}
	}
	if opts.dirTTL > 0 {
		cfg.DirCacheTTL = sftpconfig.Duration{Duration: opts.dirTTL}
	}
	if opts.connectTimeout > 0 {
		cfg.ConnectTimeout = sftpconfig.Duration{Duration: opts.connectTimeout}
	}
	if opts.keepalive > 0 {
		cfg.KeepaliveInterval = sftpconfig.Duration{Duration: opts.keepalive}
	}
	if opts.strictHostKey != "" {
		cfg.StrictHostKeyChecking = opts.strictHostKey
	}
	if forceRO {
		cfg.ReadOnly = true
	}
	if err := cfg.Validate(); err != nil {
		glog.Errorf("%s: invalid configuration: %v", sftpfs.DaemonName, err)
		return nil, 2
	}

	sshCfg, err := sftpconfig.LoadSSHConfig(cfg.SSHConfigPath)
	if err != nil {
		glog.Errorf("%s: loading SSH config %s: %v", sftpfs.DaemonName, cfg.SSHConfigPath, err)
		return nil, 1
	}

	hosts, err := sftpconfig.ResolveHosts(cfg, opts.hosts, sshCfg)
	if err != nil {
		glog.Errorf("%s: resolving hosts: %v", sftpfs.DaemonName, err)
		return nil, 2
	}
	if len(hosts) == 0 {
		glog.Errorf("%s: no hosts configured (pass -host NAME, pass -config FILE, or add *.toml files in %s)", sftpfs.DaemonName, configDesc)
		return nil, 2
	}
	if opts.remotePath != "" {
		for _, h := range hosts {
			h.RemotePath = opts.remotePath
		}
	}
	return hosts, 0
}

func preflightHosts(ctx context.Context, hosts []*sftpconfig.HostConfig) error {
	errs := make([]error, len(hosts))
	var wg sync.WaitGroup
	for i, h := range hosts {
		wg.Add(1)
		go func(idx int, cfg *sftpconfig.HostConfig) {
			defer wg.Done()
			sm := sftpclient.NewSessionManager(cfg)
			defer sm.Close()
			if err := sm.VerifyLogin(ctx); err != nil {
				errs[idx] = err
			}
		}(i, h)
	}
	wg.Wait()

	var failed []error
	for _, err := range errs {
		if err != nil {
			glog.Errorf("%s: login failed: %v", sftpfs.DaemonName, err)
			failed = append(failed, err)
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("%d of %d host(s) failed SSH login: %w", len(failed), len(hosts), errors.Join(failed...))
	}
	return nil
}
