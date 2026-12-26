// SPDX-License-Identifier: Apache-2.0

// Command dropbox-fuse mounts one or more Dropbox accounts under a single root
// mount point (<mountpoint>/<account>/), sharing infra-fuse's swappable cache
// subsystem and fortified supervisor/journal crash recovery with a separate
// XDG configuration directory ($XDG_CONFIG_HOME/infra-fuse/dropbox/).
//
// Exit statuses:
//   - 0: clean exit (-version output or clean unmount/signal shutdown)
//   - 1: runtime, configuration, authentication, or mount error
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

	dbxapi "github.com/filmil/infra-fuse/internal/dropbox/api"
	dbxconfig "github.com/filmil/infra-fuse/internal/dropbox/config"
	dbxfs "github.com/filmil/infra-fuse/internal/dropbox/fs"
	"github.com/filmil/infra-fuse/pkg/cache"
	"github.com/filmil/infra-fuse/pkg/daemon"
	"github.com/filmil/infra-fuse/pkg/supervise"
	"github.com/golang/glog"
)


// Run executes dropbox-fuse with args and returns the process exit status.
func Run(args []string) int {
	defer glog.Flush()

	opts, err := parseCLI(args, os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(os.Stderr, "%s: %v\n", dbxfs.DaemonName, err)
		return 2
	}
	if handled, code := daemon.HandleStartupFlags(dbxfs.DaemonName, opts.CommonOptions); handled {
		return code
	}
	if opts.mountpoint == "" {
		glog.Errorf("%s: missing mountpoint argument (use -h for usage)", dbxfs.DaemonName)
		return 2
	}

	mountpoint, err := filepath.Abs(opts.mountpoint)
	if err != nil {
		glog.Errorf("%s: resolving mountpoint %s: %v", dbxfs.DaemonName, opts.mountpoint, err)
		return 1
	}
	if opts.FuseFD < 0 {
		if err := daemon.ValidateMountpoint(mountpoint); err != nil {
			glog.Errorf("%s: %v", dbxfs.DaemonName, err)
			return 1
		}
	}

	mountOpts, forceRO := buildMountOptions(opts)
	accounts, code := loadAccounts(opts, forceRO)
	if code != 0 {
		return code
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	// Supervisor mode verifies credentials once, optionally clears cache,
	// owns /dev/fuse + memfd journal, and recycles the worker on crash/hang.
	if opts.Supervise && opts.FuseFD < 0 {
		readyCount := 0
		for _, acct := range accounts {
			ts, err := dbxapi.BuildTokenSource(ctx, acct, nil)
			if err != nil {
				glog.Errorf("%s: auth setup failed for %s: %v", dbxfs.DaemonName, acct.Name, err)
				continue
			}
			client := dbxapi.NewHTTPClient(dbxapi.HTTPClientOptions{
				TokenSource:    ts,
				APIBaseURL:     acct.APIBaseURL,
				ContentBaseURL: acct.ContentBaseURL,
				MaxRetries:     acct.MaxRetries,
			})
			if _, err := client.GetCurrentAccount(ctx); err != nil {
				glog.Errorf("%s: authentication check failed for %s: %v", dbxfs.DaemonName, acct.Name, err)
				continue
			}
			readyCount++
			if opts.clearCache {
				if st, err := cache.Open(cache.Options{
					CacheDir:      acct.CacheDir,
					Backend:       acct.MetadataCacheBackend,
					LRUMaxEntries: acct.MetadataCacheLRUEntries,
				}); err == nil {
					_ = st.Clear()
					_ = st.Close()
				}
			}
		}
		if readyCount == 0 {
			glog.Errorf("%s: no Dropbox accounts authorized; aborting mount", dbxfs.DaemonName)
			return 1
		}
		childArgs := supervise.ArgsWithout(args, "supervise")
		childArgs = supervise.ArgsWithout(childArgs, "cc")
		return supervise.Run(ctx, supervise.Config{
			DaemonName:   dbxfs.DaemonName,
			Mountpoint:   mountpoint,
			MountOptions: mountOpts,
			HangTimeout:  opts.HangTimeout,
			ChildArgs:    childArgs,
		})
	}

	daemon.EnableFuseDebug(opts.FuseDebug)

	adopted := opts.FuseFD >= 0
	var (
		accountMounts []dbxfs.AccountMount
		engines       []*dbxfs.Engine
	)
	defer func() {
		for _, eng := range engines {
			eng.Shutdown()
		}
	}()

	for _, acct := range accounts {
		am, eng := mountAccount(ctx, opts, acct, adopted)
		accountMounts = append(accountMounts, am)
		if eng != nil {
			engines = append(engines, eng)
		}
	}
	if len(engines) == 0 {
		glog.Errorf("%s: failed to initialize any Dropbox account engine", dbxfs.DaemonName)
		return 1
	}

	conn, j, restored, err := daemon.OpenConnection(dbxfs.DaemonName, mountpoint, mountOpts, opts.CommonOptions)
	if err != nil {
		glog.Errorf("%s: %v", dbxfs.DaemonName, err)
		return 1
	}
	defer conn.Close()

	ffs := dbxfs.NewMultiFuseFS(dbxfs.MultiOptions{
		Mountpoint:      mountpoint,
		FuseControlPath: supervise.ConnectionPath(mountpoint),
		CacheDir:        dbxconfig.DefaultCacheDir(),
		Accounts:        accountMounts,
		Supervised:      adopted,
		HangTimeout:     opts.HangTimeout,
	})
	return daemon.ServeUntilExit(ctx, dbxfs.DaemonName, mountpoint, adopted, ffs, conn, j, restored)
}

func loadAccounts(opts *cliOptions, forceRO bool) ([]*dbxconfig.AccountConfig, int) {
	var (
		cfg        *dbxconfig.Config
		err        error
		configDesc string
	)
	if len(opts.configPaths) > 0 {
		configDesc = fmt.Sprintf("%v", opts.configPaths)
		cfg, err = dbxconfig.LoadMultiple(opts.configPaths)
	} else {
		dir := dbxconfig.DefaultConfigDir()
		configDesc = dir
		discovered, derr := dbxconfig.DiscoverConfigPaths(dir)
		if derr != nil {
			glog.Errorf("%s: discovering configs in %s: %v", dbxfs.DaemonName, dir, derr)
			return nil, 1
		}
		if len(discovered) > 0 {
			cfg, err = dbxconfig.LoadMultiple(discovered)
		} else {
			cfg = dbxconfig.Default()
		}
	}
	if err != nil {
		glog.Errorf("%s: loading config %s: %v", dbxfs.DaemonName, configDesc, err)
		return nil, 1
	}
	if opts.cacheBackend != "" {
		cfg.MetadataCacheBackend = opts.cacheBackend
	}
	if opts.cacheLRUEntries > 0 {
		cfg.MetadataCacheLRUEntries = opts.cacheLRUEntries
	}
	if forceRO {
		cfg.ReadOnly = true
	}
	if err := cfg.Validate(); err != nil {
		glog.Errorf("%s: invalid configuration: %v", dbxfs.DaemonName, err)
		return nil, 2
	}
	accounts, err := dbxconfig.ResolveAccounts(cfg, opts.accounts)
	if err != nil {
		glog.Errorf("%s: resolving accounts: %v", dbxfs.DaemonName, err)
		return nil, 2
	}
	if len(accounts) == 0 {
		glog.Errorf("%s: no Dropbox accounts configured in %s", dbxfs.DaemonName, configDesc)
		return nil, 2
	}
	return accounts, 0
}

func mountAccount(ctx context.Context, opts *cliOptions, acct *dbxconfig.AccountConfig, adopted bool) (dbxfs.AccountMount, *dbxfs.Engine) {
	am := dbxfs.AccountMount{
		Label:      acct.EffectiveMountDir(),
		ConfigPath: acct.ConfigPath,
		CacheDir:   acct.CacheDir,
	}

	ts, err := dbxapi.BuildTokenSource(ctx, acct, nil)
	if err != nil {
		glog.Errorf("%s: auth setup for %s: %v", dbxfs.DaemonName, acct.Name, err)
		am.InitError = err.Error()
		return am, nil
	}
	client := dbxapi.NewHTTPClient(dbxapi.HTTPClientOptions{
		TokenSource:    ts,
		APIBaseURL:     acct.APIBaseURL,
		ContentBaseURL: acct.ContentBaseURL,
		MaxRetries:     acct.MaxRetries,
	})
	if !adopted {
		if _, err := client.GetCurrentAccount(ctx); err != nil {
			glog.Errorf("%s: authentication check for %s: %v", dbxfs.DaemonName, acct.Name, err)
			am.InitError = err.Error()
			return am, nil
		}
	}

	if err := os.MkdirAll(acct.CacheDir, 0o700); err != nil {
		am.InitError = err.Error()
		return am, nil
	}
	store, err := cache.Open(cache.Options{
		CacheDir:      acct.CacheDir,
		Backend:       acct.MetadataCacheBackend,
		InMemory:      true,
		LRUMaxEntries: acct.MetadataCacheLRUEntries,
	})
	if err != nil {
		glog.Errorf("%s: opening cache for %s: %v", dbxfs.DaemonName, acct.Name, err)
		am.InitError = err.Error()
		return am, nil
	}
	if !adopted && opts.clearCache {
		_ = store.Clear()
	}
	_ = store.SetCleanShutdown(false)

	memBuf := cache.NewMemoryBuffers(acct.MemoryBufferSize, acct.MaxMemoryCacheSize, acct.ReadAheadBuffers, opts.debug)
	eng := dbxfs.NewEngine(dbxfs.EngineOptions{
		Account: acct,
		Store:   store,
		MemBuf:  memBuf,
		Client:  client,
	})
	am.Engine = eng
	return am, eng
}
