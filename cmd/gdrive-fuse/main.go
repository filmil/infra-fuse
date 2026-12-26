// SPDX-License-Identifier: Apache-2.0

// Command gdrive-fuse mounts one or more Google Drive accounts under a single
// root mountpoint (<mountpoint>/<account>/), exposing synthetic README.md,
// AGENTS.md, and .status/ status files at the root. It uses the
// google-drive-ocamlfuse config/state formats and upspinfs-style kernel/server
// supervision with crash recovery.
//
// Exit statuses:
//
//	0  clean shutdown, -version output, or bootstrap-only authorization completed
//	1  runtime, mount, configuration, or authentication failure
//	2  invalid command-line usage or unsupported -supervise platform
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

	"github.com/filmil/infra-fuse/internal/gdrive/auth"
	"github.com/filmil/infra-fuse/internal/gdrive/cache"
	"github.com/filmil/infra-fuse/internal/gdrive/config"
	"github.com/filmil/infra-fuse/internal/gdrive/driveapi"
	gdrivefs "github.com/filmil/infra-fuse/internal/gdrive/fs"
	"github.com/filmil/infra-fuse/pkg/journal"
	"github.com/filmil/infra-fuse/pkg/logging"
	"github.com/filmil/infra-fuse/pkg/supervise"
	"github.com/filmil/infra-fuse/pkg/version"
	"github.com/filmil/infra-fuse/third_party/fuse"
	"github.com/golang/glog"
	"golang.org/x/oauth2"
)

type preparedAccount struct {
	label       string
	mountSubdir string
	cfg         *config.Config
	appDir      config.AppDir
	state       *config.State
	authMgr     *auth.Manager
	clearCache  bool
}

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
		fmt.Fprintf(os.Stderr, "gdrive-fuse: %v\n", err)
		return 2
	}

	if opts.showVersion {
		fmt.Print(version.String(gdrivefs.DaemonName))
		return 0
	}

	// Short-lived probe subprocess spawned by the supervisor.
	if supervise.HandleProbe(opts.fuseProbe) {
		return 0
	}
	if err := logging.Configure(opts.log); err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", gdrivefs.DaemonName, err)
		return 2
	}

	mountOpts, forceRO := buildMountOptions(opts)
	accounts, code := prepareAccounts(opts, forceRO)
	if code != 0 {
		return code
	}
	if err := checkUniqueMountSubdirs(accounts); err != nil {
		glog.Errorf("%s: %v", gdrivefs.DaemonName, err)
		return 2
	}

	var mountpoint string
	if opts.mountpoint != "" {
		absMP, err := filepath.Abs(opts.mountpoint)
		if err != nil {
			glog.Errorf("%s: resolving mountpoint %s: %v", gdrivefs.DaemonName, opts.mountpoint, err)
			return 1
		}
		if opts.fuseFD < 0 {
			if err := validateMountpoint(absMP); err != nil {
				glog.Errorf("%s: %v", gdrivefs.DaemonName, err)
				return 1
			}
		}
		mountpoint = absMP
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stopSignals()

	// Bootstrap-only mode (no mountpoint): authorize all accounts and exit.
	if mountpoint == "" {
		for _, pa := range accounts {
			if _, err := pa.authMgr.EnsureAuthorized(ctx); err != nil {
				glog.Errorf("%s: authorization failed for %s: %v", gdrivefs.DaemonName, pa.label, err)
				return 1
			}
			pa.state.SavedVersion = config.ApplicationVersion
			if err := config.SaveStateFile(pa.appDir.StatePath, pa.state); err != nil {
				glog.Errorf("%s: saving state for %s: %v", gdrivefs.DaemonName, pa.label, err)
				return 1
			}
		}
		return 0
	}

	// Supervisor mode: verify credentials once for each account, clear cache
	// if requested, then own /dev/fuse + memfd journal and supervise the worker.
	if opts.supervise && opts.fuseFD < 0 {
		readyCount := 0
		for _, pa := range accounts {
			if _, err := pa.authMgr.EnsureAuthorized(ctx); err != nil {
				glog.Errorf("%s: authorization failed for %s: %v", gdrivefs.DaemonName, pa.label, err)
				if len(accounts) == 1 {
					return 1
				}
				continue
			}
			readyCount++
			if pa.clearCache {
				if st, err := cache.Open(cache.Options{
					CacheDir:      pa.appDir.CacheDir,
					Backend:       pa.cfg.MetadataCacheBackend,
					BusyTimeoutMS: pa.cfg.SQLite3BusyTimeout,
					LRUMaxEntries: pa.cfg.MetadataCacheLRUEntries,
				}); err == nil {
					_ = st.Clear()
					_ = st.Close()
				}
			}
		}
		if readyCount == 0 {
			glog.Errorf("%s: no accounts authorized; aborting mount", gdrivefs.DaemonName)
			return 1
		}
		// Strip -supervise and -cc so restarted children do not re-wipe cache.
		childArgs := supervise.ArgsWithout(args, "supervise")
		childArgs = supervise.ArgsWithout(childArgs, "cc")
		return supervise.Run(ctx, supervise.Config{
			DaemonName:   gdrivefs.DaemonName,
			Mountpoint:   mountpoint,
			MountOptions: mountOpts,
			HangTimeout:  opts.hangTimeout,
			ChildArgs:    childArgs,
		})
	}

	// Worker (adopted) or direct unsupervised serving mode.
	if opts.fuseDebug {
		fuse.Debug = func(msg any) {
			glog.V(1).Infof("fuse: %v", msg)
		}
	}

	adopted := opts.fuseFD >= 0
	var (
		accountMounts []gdrivefs.AccountMount
		engines       []*gdrivefs.Engine
	)
	defer func() {
		for _, eng := range engines {
			eng.Shutdown()
		}
	}()

	for _, pa := range accounts {
		am, eng := mountAccount(ctx, opts, pa, mountpoint, adopted)
		accountMounts = append(accountMounts, am)
		if eng != nil {
			engines = append(engines, eng)
		}
	}
	if len(engines) == 0 {
		glog.Errorf("%s: failed to initialize any account engine", gdrivefs.DaemonName)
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
			glog.Errorf("%s: adopting /dev/fuse descriptor: %v", gdrivefs.DaemonName, err)
			return 1
		}
		if opts.journalFD >= 0 {
			jfile := os.NewFile(uintptr(opts.journalFD), "journal")
			jOpen, st, jerr := journal.Open(jfile)
			if jerr != nil {
				glog.Errorf("%s: opening journal: %v; continuing without table recovery", gdrivefs.DaemonName, jerr)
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
			glog.Errorf("%s: mounting %s: %v", gdrivefs.DaemonName, mountpoint, err)
			return 1
		}
		<-conn.Ready
		if err := conn.MountError; err != nil {
			glog.Errorf("%s: mount error on %s: %v", gdrivefs.DaemonName, mountpoint, err)
			_ = conn.Close()
			return 1
		}
	}
	defer conn.Close()

	for _, eng := range engines {
		eng.StartBackgroundServices(ctx)
	}
	cacheRoot := config.XDGCacheRoot()
	if !opts.xdgBaseDir {
		if opts.baseDir != "" {
			cacheRoot = opts.baseDir
		} else if home, err := os.UserHomeDir(); err == nil {
			cacheRoot = filepath.Join(home, ".gdfuse")
		}
	}
	ffs := gdrivefs.NewMultiFuseFS(gdrivefs.MultiOptions{
		Mountpoint:      mountpoint,
		FuseControlPath: supervise.ConnectionPath(mountpoint),
		CacheDir:        cacheRoot,
		Accounts:        accountMounts,
		Supervised:      adopted,
		HangTimeout:     opts.hangTimeout,
	})
	serveDone, err := ffs.Serve(conn, j, restored, adopted)
	if err != nil {
		glog.Errorf("%s: starting FUSE server: %v", gdrivefs.DaemonName, err)
		return 1
	}

	select {
	case err := <-serveDone:
		if err != nil {
			glog.Errorf("%s: FUSE server stopped with error: %v", gdrivefs.DaemonName, err)
			return 1
		}
		return 0
	case <-ctx.Done():
		glog.Infof("%s: signal received; shutting down", gdrivefs.DaemonName)
		if !adopted {
			_ = fuse.Unmount(mountpoint)
		}
		return 0
	}
}

func prepareAccounts(opts *cliOptions, forceRO bool) ([]*preparedAccount, int) {
	// 1. Explicit -config pointing to a multi-account TOML config file.
	if opts.configPath != "" {
		isMulti, err := config.IsMultiAccountFile(opts.configPath)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			glog.Errorf("%s: reading config %s: %v", gdrivefs.DaemonName, opts.configPath, err)
			return nil, 1
		}
		if isMulti {
			return prepareFromMultiAccountFile(opts, opts.configPath, forceRO)
		}
		if len(opts.labels) > 1 {
			glog.Errorf("%s: single-account -config %s cannot be combined with multiple -label values", gdrivefs.DaemonName, opts.configPath)
			return nil, 2
		}
	}

	// 2. Auto-discover $XDG_CONFIG_HOME/gdfuse/config.toml when no -config, -label,
	// or -o gdfroot= override is given.
	if opts.configPath == "" && len(opts.labels) == 0 && opts.baseDir == "" && opts.xdgBaseDir {
		multiPath := config.DefaultMultiConfigPath()
		if isMulti, err := config.IsMultiAccountFile(multiPath); err == nil && isMulti {
			return prepareFromMultiAccountFile(opts, multiPath, forceRO)
		}
	}

	// 3. Per-label profile directories (~/.config/gdfuse/<label>/config or ~/.gdfuse/<label>/config).
	labels := resolveLabels(opts)
	accounts := make([]*preparedAccount, 0, len(labels))
	for _, label := range labels {
		pa, code := prepareAccount(opts, label, forceRO)
		if code != 0 {
			return nil, code
		}
		accounts = append(accounts, pa)
	}
	return accounts, 0
}

func prepareFromMultiAccountFile(opts *cliOptions, path string, forceRO bool) ([]*preparedAccount, int) {
	mac, err := config.LoadMultiAccount(path)
	if err != nil {
		glog.Errorf("%s: loading multi-account config %s: %v", gdrivefs.DaemonName, path, err)
		return nil, 1
	}

	selected := mac.Accounts
	if len(opts.labels) > 0 {
		byLabel := make(map[string]config.MultiAccountEntry, len(mac.Accounts))
		for _, entry := range mac.Accounts {
			byLabel[entry.Label] = entry
		}
		selected = make([]config.MultiAccountEntry, 0, len(opts.labels))
		for _, label := range opts.labels {
			entry, ok := byLabel[label]
			if !ok {
				glog.Errorf("%s: label %q not found in multi-account config %s", gdrivefs.DaemonName, label, path)
				return nil, 2
			}
			selected = append(selected, entry)
		}
	}

	accounts := make([]*preparedAccount, 0, len(selected))
	for _, entry := range selected {
		pa, code := finalizePreparedAccount(opts, entry.Label, entry.Config.Clone(), entry.ConfigPath, opts.xdgBaseDir, false, false, forceRO)
		if code != 0 {
			return nil, code
		}
		accounts = append(accounts, pa)
	}
	return accounts, 0
}

func prepareAccount(opts *cliOptions, label string, forceRO bool) (*preparedAccount, int) {
	cfgPath, xdgActive := config.ResolveConfigPath(opts.configPath, opts.baseDir, label, opts.xdgBaseDir)
	cfg, loadState, err := config.LoadOrCreate(cfgPath, opts.debug)
	if err != nil {
		glog.Errorf("%s: loading config %s: %v", gdrivefs.DaemonName, cfgPath, err)
		return nil, 1
	}

	shouldSaveCfg := loadState == config.LoadStateCreated ||
		loadState == config.LoadStateMigrated ||
		loadState == config.LoadStateUpgraded
	return finalizePreparedAccount(opts, label, cfg, cfgPath, xdgActive, shouldSaveCfg, true, forceRO)
}

func finalizePreparedAccount(opts *cliOptions, label string, cfg *config.Config, cfgPath string, xdgActive, shouldSaveCfg, allowSave, forceRO bool) (*preparedAccount, int) {
	if opts.clientID != "" && opts.clientID != cfg.ClientID {
		cfg.ClientID = opts.clientID
		if allowSave {
			shouldSaveCfg = true
		}
	}
	if opts.clientSecret != "" && opts.clientSecret != cfg.ClientSecret {
		cfg.ClientSecret = opts.clientSecret
		if allowSave {
			shouldSaveCfg = true
		}
	}
	if opts.serviceAccountPath != "" {
		cfg.ServiceAccountCredentialsPath = opts.serviceAccountPath
	}
	if opts.serviceAccountUser != "" {
		cfg.ServiceAccountUserToImpersonate = opts.serviceAccountUser
	}
	if opts.tokenHelper != "" {
		cfg.TokenHelper = opts.tokenHelper
	}
	if opts.scope != "" {
		cfg.Scope = opts.scope
	}
	if opts.redirectURI != "" {
		cfg.RedirectURI = opts.redirectURI
	}
	if opts.logTo != "" {
		cfg.LogTo = opts.logTo
	}
	if opts.port > 0 {
		cfg.OAuth2LoopbackPort = opts.port
	}
	if opts.cacheBackend != "" {
		cfg.MetadataCacheBackend = opts.cacheBackend
	}
	if opts.cacheLRUEntries > 0 {
		cfg.MetadataCacheLRUEntries = opts.cacheLRUEntries
	}
	if err := cfg.Validate(); err != nil {
		glog.Errorf("%s: invalid configuration for %s: %v", gdrivefs.DaemonName, label, err)
		return nil, 2
	}

	clearCache := opts.clearCache
	docsChanged, err := config.ApplyDocsMode(cfg, opts.docsMode)
	if err != nil {
		glog.Errorf("%s: %v", gdrivefs.DaemonName, err)
		return nil, 2
	}
	if docsChanged {
		clearCache = true
		if allowSave {
			shouldSaveCfg = true
		}
	}
	if forceRO {
		cfg.ReadOnly = true
	}

	mountSubdir := cfg.EffectiveMountSubdir(label)
	appDir := config.ResolveAppDir(cfg, cfgPath, opts.baseDir, label, xdgActive)
	// Isolate cache directory when mounting the same account under a custom
	// mount_subdir (for example two different root_folder paths) so separate
	// roots never share one cache.db.
	if cfg.CacheDirectory == "" && mountSubdir != label {
		if xdgActive {
			appDir.CacheDir = filepath.Join(config.XDGCacheRoot(), mountSubdir)
		} else {
			appDir.CacheDir = filepath.Join(appDir.DataDir, "cache-"+mountSubdir)
		}
		appDir.CacheDBPath = filepath.Join(appDir.CacheDir, "cache.db")
	}
	if err := appDir.EnsureDirectories(); err != nil {
		glog.Errorf("%s: creating directories for %s: %v", gdrivefs.DaemonName, label, err)
		return nil, 1
	}
	if shouldSaveCfg {
		if err := config.Save(cfgPath, cfg); err != nil {
			glog.Errorf("%s: saving config %s: %v", gdrivefs.DaemonName, cfgPath, err)
			return nil, 1
		}
	}

	state, err := config.LoadStateOrEmpty(appDir.StatePath)
	if err != nil {
		glog.Errorf("%s: loading state %s: %v", gdrivefs.DaemonName, appDir.StatePath, err)
		return nil, 1
	}

	authMgr := auth.NewManager(auth.Options{
		Config:       cfg,
		State:        state,
		StatePath:    appDir.StatePath,
		AccountLabel: label,
		Headless:     opts.headless,
		Device:       opts.device,
		Browser:      opts.browser,
		Port:         opts.port,
	})

	return &preparedAccount{
		label:       label,
		mountSubdir: cfg.EffectiveMountSubdir(label),
		cfg:         cfg,
		appDir:      appDir,
		state:       state,
		authMgr:     authMgr,
		clearCache:  clearCache,
	}, 0
}

func checkUniqueMountSubdirs(accounts []*preparedAccount) error {
	seen := make(map[string]string, len(accounts))
	for _, pa := range accounts {
		subdir := pa.mountSubdir
		if subdir == "" {
			subdir = pa.label
		}
		if err := config.ValidateMountSubdir(subdir); err != nil {
			return fmt.Errorf("account %q: %w", pa.label, err)
		}
		if prev, dup := seen[subdir]; dup {
			return fmt.Errorf("duplicate mount_subdir %q for accounts %q and %q", subdir, prev, pa.label)
		}
		seen[subdir] = pa.label
	}
	return nil
}

func mountAccount(ctx context.Context, opts *cliOptions, pa *preparedAccount, rootMountpoint string, adopted bool) (gdrivefs.AccountMount, *gdrivefs.Engine) {
	mountName := pa.mountSubdir
	if mountName == "" {
		mountName = pa.label
	}
	am := gdrivefs.AccountMount{
		Label:      mountName,
		ConfigPath: pa.appDir.ConfigPath,
		CacheDir:   pa.appDir.CacheDir,
	}

	var ts oauth2.TokenSource
	var err error
	ts, err = pa.authMgr.EnsureAuthorized(ctx)
	if err != nil {
		glog.Errorf("%s: authorization failed for %s: %v", gdrivefs.DaemonName, pa.label, err)
		am.InitError = err.Error()
		return am, nil
	}

	store, err := cache.Open(cache.Options{
		CacheDir:         pa.appDir.CacheDir,
		Backend:          pa.cfg.MetadataCacheBackend,
		BusyTimeoutMS:    pa.cfg.SQLite3BusyTimeout,
		InMemory:         pa.cfg.MetadataMemoryCache,
		FlushIntervalSec: pa.cfg.MetadataMemoryCacheSavingInterval,
		LRUMaxEntries:    pa.cfg.MetadataCacheLRUEntries,
	})
	if err != nil {
		glog.Errorf("%s: opening cache for %s: %v", gdrivefs.DaemonName, pa.label, err)
		am.InitError = err.Error()
		return am, nil
	}

	if !adopted {
		if pa.clearCache || (pa.state.SavedVersion != "" && pa.state.SavedVersion != config.ApplicationVersion) {
			if err := store.Clear(); err != nil {
				glog.Errorf("%s: clearing cache for %s: %v", gdrivefs.DaemonName, pa.label, err)
				_ = store.Close()
				am.InitError = err.Error()
				return am, nil
			}
		} else if !store.CheckCleanShutdown() {
			glog.Warningf("%s: unclean previous shutdown for %s; rebuilding cache", gdrivefs.DaemonName, pa.label)
			_ = store.Clear()
		}
	}
	_ = store.SetCleanShutdown(false)
	pa.state.SavedVersion = config.ApplicationVersion
	_ = config.SaveStateFile(pa.appDir.StatePath, pa.state)

	memBuf := cache.NewMemoryBuffers(pa.cfg.MemoryBufferSize, pa.cfg.MaxMemoryCacheSize, pa.cfg.ReadAheadBuffers, pa.cfg.DebugBuffers)
	httpClient := pa.authMgr.HTTPClient(ctx, ts)
	driveClient := driveapi.NewHTTPClient(driveapi.HTTPClientOptions{
		HTTPClient:         httpClient,
		MaxRetries:         pa.cfg.MaxRetries,
		AcknowledgeAbuse:   pa.cfg.AcknowledgeAbuse,
		MaxDownloadSpeed:   pa.cfg.MaxDownloadSpeed,
		MaxUploadSpeed:     pa.cfg.MaxUploadSpeed,
		MaxUploadChunkSize: pa.cfg.MaxUploadChunkSize,
	})

	eng := gdrivefs.NewEngine(gdrivefs.EngineOptions{
		Label:      mountName,
		ConfigPath: pa.appDir.ConfigPath,
		Config:     pa.cfg,
		Store:      store,
		MemBuf:     memBuf,
		Client:     driveClient,
		Mountpoint: filepath.Join(rootMountpoint, mountName),
		SkipTrash:  opts.skipTrash,
		DeviceMode: opts.device,
	})
	am.Engine = eng
	return am, eng
}
