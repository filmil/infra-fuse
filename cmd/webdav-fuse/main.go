// SPDX-License-Identifier: Apache-2.0

// Command webdav-fuse mounts one or more WebDAV endpoints under a single root
// mount point (<mountpoint>/<mount>/), fortified with pkg/supervise and
// pkg/journal crash recovery and sharing infra-fuse's swappable cache subsystem.
//
// Exit statuses:
//   - 0: clean exit (-version output or clean unmount/signal shutdown)
//   - 1: runtime, configuration, authentication, or mount error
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
	"syscall"

	"github.com/filmil/infra-fuse/internal/gdrive/cache"
	davclient "github.com/filmil/infra-fuse/internal/webdav/client"
	davconfig "github.com/filmil/infra-fuse/internal/webdav/config"
	davfs "github.com/filmil/infra-fuse/internal/webdav/fs"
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
		fmt.Fprintf(os.Stderr, "%s: %v\n", davfs.DaemonName, err)
		return 2
	}
	if opts.showVersion {
		fmt.Print(version.String(davfs.DaemonName))
		return 0
	}
	if supervise.HandleProbe(opts.fuseProbe) {
		return 0
	}
	if err := logging.Configure(opts.log); err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", davfs.DaemonName, err)
		return 2
	}
	if opts.mountpoint == "" {
		glog.Errorf("%s: missing mountpoint argument (use -h for usage)", davfs.DaemonName)
		return 2
	}

	mountpoint, err := filepath.Abs(opts.mountpoint)
	if err != nil {
		glog.Errorf("%s: resolving mountpoint %s: %v", davfs.DaemonName, opts.mountpoint, err)
		return 1
	}
	// Never stat mountpoint in an adopted -supervise worker (fuse_fd >= 0).
	if opts.fuseFD < 0 {
		if err := validateMountpoint(mountpoint); err != nil {
			glog.Errorf("%s: %v", davfs.DaemonName, err)
			return 1
		}
	}

	mountOpts, forceRO := buildMountOptions(opts)
	mounts, code := loadMountConfigs(opts, forceRO)
	if code != 0 {
		return code
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	if opts.fuseFD < 0 && !opts.skipLoginCheck {
		for _, m := range mounts {
			c, err := davclient.NewHTTPClient(m, nil)
			if err != nil {
				glog.Errorf("%s: client setup failed for %s: %v", davfs.DaemonName, m.Name, err)
				return 1
			}
			if err := c.Probe(ctx); err != nil {
				glog.Errorf("%s: endpoint probe failed for %s (%s): %v", davfs.DaemonName, m.Name, m.URL, err)
				return 1
			}
		}
	}

	if opts.supervise && opts.fuseFD < 0 {
		if opts.clearCache {
			for _, m := range mounts {
				if st, err := cache.Open(cache.Options{
					CacheDir:      m.CacheDir,
					Backend:       m.MetadataCacheBackend,
					LRUMaxEntries: m.MetadataCacheLRUEntries,
				}); err == nil {
					_ = st.Clear()
					_ = st.Close()
				}
			}
		}
		childArgs := supervise.ArgsWithout(args, "supervise")
		childArgs = supervise.ArgsWithout(childArgs, "cc")
		return supervise.Run(ctx, supervise.Config{
			DaemonName:   davfs.DaemonName,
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
	var (
		endpointMounts []davfs.EndpointMount
		engines        []*davfs.Engine
	)
	defer func() {
		for _, eng := range engines {
			eng.Shutdown()
		}
	}()

	for _, m := range mounts {
		em, eng := initEndpointMount(opts, m, adopted)
		endpointMounts = append(endpointMounts, em)
		if eng != nil {
			engines = append(engines, eng)
		}
	}
	if len(engines) == 0 {
		glog.Errorf("%s: failed to initialize any WebDAV endpoint", davfs.DaemonName)
		return 1
	}

	var (
		conn     *fuse.Conn
		j        *journal.Journal
		restored *journal.State
	)
	if adopted {
		conn, err = supervise.Adopt(opts.fuseFD, opts.fuseProto)
		if err != nil {
			glog.Errorf("%s: adopting /dev/fuse descriptor: %v", davfs.DaemonName, err)
			return 1
		}
		if opts.journalFD >= 0 {
			jfile := os.NewFile(uintptr(opts.journalFD), "journal")
			jOpen, st, jerr := journal.Open(jfile)
			if jerr != nil {
				glog.Errorf("%s: opening journal: %v; continuing without table recovery", davfs.DaemonName, jerr)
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
			glog.Errorf("%s: mounting %s: %v", davfs.DaemonName, mountpoint, err)
			return 1
		}
		<-conn.Ready
		if err := conn.MountError; err != nil {
			glog.Errorf("%s: mount error on %s: %v", davfs.DaemonName, mountpoint, err)
			_ = conn.Close()
			return 1
		}
	}
	defer conn.Close()

	ffs := davfs.NewMultiFuseFS(davfs.MultiOptions{
		Mountpoint:      mountpoint,
		FuseControlPath: supervise.ConnectionPath(mountpoint),
		CacheDir:        davconfig.DefaultCacheDir(),
		Mounts:          endpointMounts,
		Supervised:      adopted,
		HangTimeout:     opts.hangTimeout,
	})
	serveDone, err := ffs.Serve(conn, j, restored, adopted)
	if err != nil {
		glog.Errorf("%s: starting FUSE server: %v", davfs.DaemonName, err)
		return 1
	}

	select {
	case err := <-serveDone:
		if err != nil {
			glog.Errorf("%s: FUSE server stopped with error: %v", davfs.DaemonName, err)
			return 1
		}
		return 0
	case <-ctx.Done():
		glog.Infof("%s: signal received; shutting down", davfs.DaemonName)
		if !adopted {
			_ = fuse.Unmount(mountpoint)
		}
		return 0
	}
}

func loadMountConfigs(opts *cliOptions, forceRO bool) ([]*davconfig.MountConfig, int) {
	var (
		cfg        *davconfig.Config
		err        error
		configDesc string
	)
	if len(opts.configPaths) > 0 {
		configDesc = fmt.Sprintf("%v", opts.configPaths)
		cfg, err = davconfig.LoadMultiple(opts.configPaths)
	} else {
		dir := davconfig.DefaultConfigDir()
		configDesc = dir
		discovered, derr := davconfig.DiscoverConfigPaths(dir)
		if derr != nil {
			glog.Errorf("%s: discovering configs in %s: %v", davfs.DaemonName, dir, derr)
			return nil, 1
		}
		if len(discovered) > 0 {
			cfg, err = davconfig.LoadMultiple(discovered)
		} else {
			cfg = davconfig.Default()
		}
	}
	if err != nil {
		glog.Errorf("%s: loading config %s: %v", davfs.DaemonName, configDesc, err)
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
		glog.Errorf("%s: invalid configuration: %v", davfs.DaemonName, err)
		return nil, 2
	}
	mounts, err := davconfig.ResolveMounts(cfg, opts.mounts)
	if err != nil {
		glog.Errorf("%s: resolving mounts: %v", davfs.DaemonName, err)
		return nil, 2
	}
	if len(mounts) == 0 {
		glog.Errorf("%s: no WebDAV endpoints configured in %s", davfs.DaemonName, configDesc)
		return nil, 2
	}
	return mounts, 0
}

func initEndpointMount(opts *cliOptions, m *davconfig.MountConfig, adopted bool) (davfs.EndpointMount, *davfs.Engine) {
	em := davfs.EndpointMount{
		Label:      m.EffectiveMountDir(),
		URL:        m.URL,
		ConfigPath: m.ConfigPath,
		CacheDir:   m.CacheDir,
	}
	c, err := davclient.NewHTTPClient(m, nil)
	if err != nil {
		em.InitError = err.Error()
		return em, nil
	}
	if err := os.MkdirAll(m.CacheDir, 0o700); err != nil {
		em.InitError = err.Error()
		return em, nil
	}
	store, err := cache.Open(cache.Options{
		CacheDir:      m.CacheDir,
		Backend:       m.MetadataCacheBackend,
		InMemory:      true,
		LRUMaxEntries: m.MetadataCacheLRUEntries,
	})
	if err != nil {
		em.InitError = err.Error()
		return em, nil
	}
	if !adopted && opts.clearCache {
		_ = store.Clear()
	}
	_ = store.SetCleanShutdown(false)
	memBuf := cache.NewMemoryBuffers(m.MemoryBufferSize, m.MaxMemoryCacheSize, m.ReadAheadBuffers, opts.log.Debug)
	eng := davfs.NewEngine(davfs.EngineOptions{
		Mount:  m,
		Store:  store,
		MemBuf: memBuf,
		Client: c,
	})
	em.Engine = eng
	return em, eng
}
