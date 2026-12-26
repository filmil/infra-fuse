// SPDX-License-Identifier: Apache-2.0

// Command cloud-fuse mounts multiple S3, Cloudflare R2, MinIO, and Google Cloud
// Storage profiles under a single root mount point (<mountpoint>/<profile>/<bucket>/),
// fortified with pkg/supervise and pkg/journal and sharing infra-fuse's
// swappable metadata cache, bounded LRU disk cache, and streaming MemoryBuffers.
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

	cloudclient "github.com/filmil/infra-fuse/internal/cloud/client"
	cloudconfig "github.com/filmil/infra-fuse/internal/cloud/config"
	cloudfs "github.com/filmil/infra-fuse/internal/cloud/fs"
	"github.com/filmil/infra-fuse/pkg/cache"
	"github.com/filmil/infra-fuse/pkg/daemon"
	"github.com/filmil/infra-fuse/pkg/supervise"
	"github.com/golang/glog"
)


// Run executes cloud-fuse with args and returns the process exit status.
func Run(args []string) int {
	defer glog.Flush()

	opts, err := parseCLI(args, os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(os.Stderr, "%s: %v\n", cloudfs.DaemonName, err)
		return 2
	}
	if handled, code := daemon.HandleStartupFlags(cloudfs.DaemonName, opts.CommonOptions); handled {
		return code
	}
	if opts.mountpoint == "" {
		glog.Errorf("%s: missing mountpoint argument (use -h for usage)", cloudfs.DaemonName)
		return 2
	}

	mountpoint, err := filepath.Abs(opts.mountpoint)
	if err != nil {
		glog.Errorf("%s: resolving mountpoint %s: %v", cloudfs.DaemonName, opts.mountpoint, err)
		return 1
	}
	// Never stat mountpoint in an adopted -supervise worker (fuse_fd >= 0).
	if opts.FuseFD < 0 {
		if err := daemon.ValidateMountpoint(mountpoint); err != nil {
			glog.Errorf("%s: %v", cloudfs.DaemonName, err)
			return 1
		}
	}

	mountOpts, forceRO := buildMountOptions(opts)
	profiles, code := loadProfileConfigs(opts, forceRO)
	if code != 0 {
		return code
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	if opts.FuseFD < 0 && !opts.skipLoginCheck {
		for _, p := range profiles {
			c, err := cloudclient.New(ctx, p, nil)
			if err != nil {
				glog.Errorf("%s: client setup failed for %s: %v", cloudfs.DaemonName, p.Name, err)
				return 1
			}
			if len(p.Buckets) == 0 {
				if _, err := c.ListBuckets(ctx); err != nil {
					glog.Errorf("%s: bucket discovery failed for %s: %v", cloudfs.DaemonName, p.Name, err)
					return 1
				}
			} else {
				if _, err := c.ListObjects(ctx, p.Buckets[0], ""); err != nil {
					glog.Errorf("%s: bucket probe failed for %s/%s: %v", cloudfs.DaemonName, p.Name, p.Buckets[0], err)
					return 1
				}
			}
		}
	}

	if opts.Supervise && opts.FuseFD < 0 {
		if opts.clearCache {
			for _, p := range profiles {
				if st, err := cache.Open(cache.Options{
					CacheDir:      p.CacheDir,
					Backend:       p.MetadataCacheBackend,
					LRUMaxEntries: p.MetadataCacheLRUEntries,
				}); err == nil {
					_ = st.Clear()
					_ = st.Close()
				}
			}
		}
		childArgs := supervise.ArgsWithout(args, "supervise")
		childArgs = supervise.ArgsWithout(childArgs, "cc")
		return supervise.Run(ctx, supervise.Config{
			DaemonName:   cloudfs.DaemonName,
			Mountpoint:   mountpoint,
			MountOptions: mountOpts,
			HangTimeout:  opts.HangTimeout,
			ChildArgs:    childArgs,
		})
	}

	daemon.EnableFuseDebug(opts.FuseDebug)

	adopted := opts.FuseFD >= 0
	var (
		profileMounts []cloudfs.ProfileMount
		engines       []*cloudfs.Engine
	)
	defer func() {
		for _, eng := range engines {
			eng.Shutdown()
		}
	}()

	for _, p := range profiles {
		pm, eng := initProfileMount(ctx, opts, p, adopted)
		profileMounts = append(profileMounts, pm)
		if eng != nil {
			engines = append(engines, eng)
		}
	}
	if len(engines) == 0 {
		glog.Errorf("%s: failed to initialize any cloud storage profile", cloudfs.DaemonName)
		return 1
	}

	conn, j, restored, err := daemon.OpenConnection(cloudfs.DaemonName, mountpoint, mountOpts, opts.CommonOptions)
	if err != nil {
		glog.Errorf("%s: %v", cloudfs.DaemonName, err)
		return 1
	}
	defer conn.Close()

	ffs := cloudfs.NewMultiFuseFS(cloudfs.MultiOptions{
		Mountpoint:      mountpoint,
		FuseControlPath: supervise.ConnectionPath(mountpoint),
		CacheDir:        cloudconfig.DefaultCacheDir(),
		Profiles:        profileMounts,
		Supervised:      adopted,
		HangTimeout:     opts.HangTimeout,
	})
	return daemon.ServeUntilExit(ctx, cloudfs.DaemonName, mountpoint, adopted, ffs, conn, j, restored)
}

func loadProfileConfigs(opts *cliOptions, forceRO bool) ([]*cloudconfig.ProfileConfig, int) {
	var (
		cfg        *cloudconfig.Config
		err        error
		configDesc string
	)
	if len(opts.configPaths) > 0 {
		configDesc = fmt.Sprintf("%v", opts.configPaths)
		cfg, err = cloudconfig.LoadMultiple(opts.configPaths)
	} else {
		dir := cloudconfig.DefaultConfigDir()
		configDesc = dir
		discovered, derr := cloudconfig.DiscoverConfigPaths(dir)
		if derr != nil {
			glog.Errorf("%s: discovering configs in %s: %v", cloudfs.DaemonName, dir, derr)
			return nil, 1
		}
		if len(discovered) > 0 {
			cfg, err = cloudconfig.LoadMultiple(discovered)
		} else {
			cfg = cloudconfig.Default()
		}
	}
	if err != nil {
		glog.Errorf("%s: loading config %s: %v", cloudfs.DaemonName, configDesc, err)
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
		glog.Errorf("%s: invalid configuration: %v", cloudfs.DaemonName, err)
		return nil, 2
	}
	profiles, err := cloudconfig.ResolveProfiles(cfg, opts.profiles)
	if err != nil {
		glog.Errorf("%s: resolving profiles: %v", cloudfs.DaemonName, err)
		return nil, 2
	}
	if len(profiles) == 0 {
		glog.Errorf("%s: no cloud storage profiles configured in %s", cloudfs.DaemonName, configDesc)
		return nil, 2
	}
	return profiles, 0
}

func initProfileMount(ctx context.Context, opts *cliOptions, p *cloudconfig.ProfileConfig, adopted bool) (cloudfs.ProfileMount, *cloudfs.Engine) {
	pm := cloudfs.ProfileMount{
		Label:      p.EffectiveMountDir(),
		Provider:   p.Provider,
		Endpoint:   p.Endpoint,
		ConfigPath: p.ConfigPath,
		CacheDir:   p.CacheDir,
	}
	c, err := cloudclient.New(ctx, p, nil)
	if err != nil {
		pm.InitError = err.Error()
		return pm, nil
	}
	if err := os.MkdirAll(p.CacheDir, 0o700); err != nil {
		pm.InitError = err.Error()
		return pm, nil
	}
	store, err := cache.Open(cache.Options{
		CacheDir:      p.CacheDir,
		Backend:       p.MetadataCacheBackend,
		InMemory:      true,
		LRUMaxEntries: p.MetadataCacheLRUEntries,
	})
	if err != nil {
		pm.InitError = err.Error()
		return pm, nil
	}
	if !adopted && opts.clearCache {
		_ = store.Clear()
	}
	_ = store.SetCleanShutdown(false)
	memBuf := cache.NewMemoryBuffers(p.MemoryBufferSize, p.MaxMemoryCacheSize, p.ReadAheadBuffers, opts.Log.Debug)
	eng := cloudfs.NewEngine(cloudfs.EngineOptions{
		Profile: p,
		Store:   store,
		MemBuf:  memBuf,
		Client:  c,
	})
	pm.Engine = eng
	return pm, eng
}
