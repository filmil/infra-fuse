// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"time"

	"github.com/filmil/infra-fuse/internal/fusebase"
)

const (
	// DaemonName identifies dropbox-fuse in supervisor probes and memfd journals.
	DaemonName = "dropbox-fuse"
)

type fuseNode = fusebase.Node
type fuseHandle = fusebase.Handle

// FuseFS serves a fortified multi-account Dropbox mount root with synthetic
// .status/, README.md, and AGENTS.md entries. It implements fs.TableObserver
// so node/handle IDs and dirty local cache writes survive worker restarts.
type FuseFS struct {
	*fusebase.FS

	mountpoint      string
	fuseControlPath string
	cacheDir        string
	supervised      bool
	hangTimeout     time.Duration
	startedAt       time.Time

	accounts map[string]*AccountMount
}

// NewMultiFuseFS constructs a fortified multi-account Dropbox FUSE filesystem.
func NewMultiFuseFS(opts MultiOptions) *FuseFS {
	startedAt := time.Now()
	accs := make(map[string]*AccountMount, len(opts.Accounts))
	targets := make(map[string]fusebase.Engine, len(opts.Accounts))
	for i := range opts.Accounts {
		a := opts.Accounts[i]
		accs[a.Label] = &a
		if a.Engine != nil {
			targets[a.Label] = a.Engine
		} else {
			targets[a.Label] = nil
		}
	}
	f := &FuseFS{
		mountpoint:      opts.Mountpoint,
		fuseControlPath: opts.FuseControlPath,
		cacheDir:        opts.CacheDir,
		supervised:      opts.Supervised,
		hangTimeout:     opts.HangTimeout,
		startedAt:       startedAt,
		accounts:        accs,
	}
	f.FS = fusebase.New(fusebase.Options{
		DaemonName:         DaemonName,
		StatusPluralName:   "accounts",
		Targets:            targets,
		StartedAt:          startedAt,
		UID:                opts.UID,
		GID:                opts.GID,
		RenderRootReadme:   f.renderRootReadme,
		RenderRootAgents:   f.renderRootAgents,
		RenderDaemonStatus: f.renderDaemonStatus,
		RenderPluralStatus: f.renderAccountsStatus,
		RenderTargetDetail: f.renderAccountDetail,
	})
	return f
}
