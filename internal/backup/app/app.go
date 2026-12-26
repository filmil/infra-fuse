// SPDX-License-Identifier: Apache-2.0

// Command backup-fuse mounts one or more restic and borg backup repositories
// read-only under a single root mount point (<mountpoint>/<repo>/snapshots/),
// exposing backup freshness and integrity checks under .status/ and fortifying
// the mount with pkg/supervise and pkg/journal.
//
// Exit statuses:
//   - 0: clean exit (-version output or clean unmount/signal shutdown)
//   - 1: runtime, configuration, repository access, or mount error
//   - 2: invalid CLI arguments or missing mountpoint
package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	backupconfig "github.com/filmil/infra-fuse/internal/backup/config"
	backupfs "github.com/filmil/infra-fuse/internal/backup/fs"
	"github.com/filmil/infra-fuse/internal/backup/repo"
	"github.com/filmil/infra-fuse/pkg/daemon"
	"github.com/filmil/infra-fuse/pkg/supervise"
	"github.com/golang/glog"
)


// Run executes backup-fuse with args and returns the process exit status.
func Run(args []string) int {
	defer glog.Flush()

	opts, err := parseCLI(args, os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(os.Stderr, "%s: %v\n", backupfs.DaemonName, err)
		return 2
	}
	if handled, code := daemon.HandleStartupFlags(backupfs.DaemonName, opts.CommonOptions); handled {
		return code
	}
	if opts.mountpoint == "" {
		glog.Errorf("%s: missing mountpoint argument (use -h for usage)", backupfs.DaemonName)
		return 2
	}

	mountpoint, err := filepath.Abs(opts.mountpoint)
	if err != nil {
		glog.Errorf("%s: resolving mountpoint %s: %v", backupfs.DaemonName, opts.mountpoint, err)
		return 1
	}
	if opts.FuseFD < 0 {
		if err := daemon.ValidateMountpoint(mountpoint); err != nil {
			glog.Errorf("%s: %v", backupfs.DaemonName, err)
			return 1
		}
	}

	repos, code := loadRepos(opts)
	if code != 0 {
		return code
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	mountOpts := buildMountOptions(opts)

	if opts.Supervise && opts.FuseFD < 0 {
		if !opts.skipLoginCheck {
			readyCount := 0
			for _, rc := range repos {
				backend, err := repo.NewBackend(rc)
				if err != nil {
					glog.Errorf("%s: backend init failed for %s: %v", backupfs.DaemonName, rc.Name, err)
					continue
				}
				if _, err := backend.ListSnapshots(ctx); err != nil {
					glog.Errorf("%s: snapshot preflight failed for %s: %v", backupfs.DaemonName, rc.Name, err)
					continue
				}
				readyCount++
			}
			if readyCount == 0 {
				glog.Errorf("%s: no backup repositories accessible; aborting mount", backupfs.DaemonName)
				return 1
			}
		}
		childArgs := supervise.ArgsWithout(args, "supervise")
		return supervise.Run(ctx, supervise.Config{
			DaemonName:   backupfs.DaemonName,
			Mountpoint:   mountpoint,
			MountOptions: mountOpts,
			HangTimeout:  opts.HangTimeout,
			ChildArgs:    childArgs,
		})
	}

	daemon.EnableFuseDebug(opts.FuseDebug)

	adopted := opts.FuseFD >= 0
	var (
		repoMounts []backupfs.RepoMount
		engines    []*backupfs.Engine
	)
	defer func() {
		for _, eng := range engines {
			eng.Shutdown()
		}
	}()

	for _, rc := range repos {
		rm, eng := mountRepo(ctx, opts, rc, adopted)
		repoMounts = append(repoMounts, rm)
		if eng != nil {
			engines = append(engines, eng)
		}
	}
	if len(engines) == 0 {
		glog.Errorf("%s: failed to initialize any backup repository", backupfs.DaemonName)
		return 1
	}

	conn, j, restored, err := daemon.OpenConnection(backupfs.DaemonName, mountpoint, mountOpts, opts.CommonOptions)
	if err != nil {
		glog.Errorf("%s: %v", backupfs.DaemonName, err)
		return 1
	}
	defer conn.Close()

	ffs := backupfs.NewMultiFuseFS(backupfs.MultiOptions{
		Mountpoint:      mountpoint,
		FuseControlPath: supervise.ConnectionPath(mountpoint),
		CacheDir:        backupconfig.DefaultCacheDir(),
		Repos:           repoMounts,
		Supervised:      adopted,
		HangTimeout:     opts.HangTimeout,
	})
	return daemon.ServeUntilExit(ctx, backupfs.DaemonName, mountpoint, adopted, ffs, conn, j, restored)
}

func loadRepos(opts *cliOptions) ([]*backupconfig.RepoConfig, int) {
	var (
		cfg        *backupconfig.Config
		err        error
		configDesc string
	)
	if len(opts.configPaths) > 0 {
		configDesc = fmt.Sprintf("%v", opts.configPaths)
		cfg, err = backupconfig.LoadMultiple(opts.configPaths)
	} else {
		dir := backupconfig.DefaultConfigDir()
		configDesc = dir
		discovered, derr := backupconfig.DiscoverConfigPaths(dir)
		if derr != nil {
			glog.Errorf("%s: discovering configs in %s: %v", backupfs.DaemonName, dir, derr)
			return nil, 1
		}
		if len(discovered) > 0 {
			cfg, err = backupconfig.LoadMultiple(discovered)
		} else {
			cfg = backupconfig.Default()
		}
	}
	if err != nil {
		glog.Errorf("%s: loading config %s: %v", backupfs.DaemonName, configDesc, err)
		return nil, 1
	}
	repos, err := backupconfig.ResolveRepos(cfg, opts.repos)
	if err != nil {
		glog.Errorf("%s: resolving repositories: %v", backupfs.DaemonName, err)
		return nil, 2
	}
	if len(repos) == 0 {
		glog.Errorf("%s: no backup repositories configured in %s", backupfs.DaemonName, configDesc)
		return nil, 2
	}
	return repos, 0
}

func mountRepo(ctx context.Context, opts *cliOptions, rc *backupconfig.RepoConfig, adopted bool) (backupfs.RepoMount, *backupfs.Engine) {
	rm := backupfs.RepoMount{
		Label:        rc.EffectiveMountDir(),
		Format:       rc.Format,
		Repository:   rc.Repository,
		ConfigPath:   rc.ConfigPath,
		CacheDir:     rc.CacheDir,
		ExposeLatest: rc.ShouldExposeLatest(),
	}

	backend, err := repo.NewBackend(rc)
	if err != nil {
		rm.InitError = err.Error()
		return rm, nil
	}
	maxBytes := int64(rc.MaxCacheSizeMB) * 1024 * 1024
	diskCache, err := repo.NewDiskLRUCache(rc.CacheDir, maxBytes)
	if err != nil {
		rm.InitError = err.Error()
		return rm, nil
	}
	eng := backupfs.NewEngine(backupfs.EngineOptions{
		Config:  rc,
		Backend: backend,
		Cache:   diskCache,
	})
	if !adopted && !opts.skipLoginCheck {
		if _, err := eng.Snapshots(ctx); err != nil {
			glog.Errorf("%s: snapshot listing failed for %s: %v", backupfs.DaemonName, rc.Name, err)
			eng.Shutdown()
			rm.InitError = err.Error()
			return rm, nil
		}
	}
	if opts.checkOnStart || rc.CheckOnStart {
		go func() {
			_, _ = eng.RunCheck(context.Background())
		}()
	}
	rm.Engine = eng
	return rm, eng
}
