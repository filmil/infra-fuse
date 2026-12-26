// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"time"

	"github.com/filmil/infra-fuse/internal/fusebase"
)

const (
	// DaemonName identifies webdav-fuse in supervisor probes and memfd journals.
	DaemonName = "webdav-fuse"
)

type fuseNode = fusebase.Node
type fuseHandle = fusebase.Handle

// FuseFS serves a fortified multi-endpoint WebDAV mount root with synthetic
// .status/, README.md, and AGENTS.md entries and journal-backed crash recovery.
type FuseFS struct {
	*fusebase.FS

	mountpoint      string
	fuseControlPath string
	cacheDir        string
	supervised      bool
	hangTimeout     time.Duration
	startedAt       time.Time

	mounts map[string]*EndpointMount
}

// NewMultiFuseFS constructs a fortified multi-endpoint WebDAV FUSE filesystem.
func NewMultiFuseFS(opts MultiOptions) *FuseFS {
	startedAt := time.Now()
	mounts := make(map[string]*EndpointMount, len(opts.Mounts))
	targets := make(map[string]fusebase.Engine, len(opts.Mounts))
	for i := range opts.Mounts {
		m := opts.Mounts[i]
		mounts[m.Label] = &m
		if m.Engine != nil {
			targets[m.Label] = m.Engine
		} else {
			targets[m.Label] = nil
		}
	}
	f := &FuseFS{
		mountpoint:      opts.Mountpoint,
		fuseControlPath: opts.FuseControlPath,
		cacheDir:        opts.CacheDir,
		supervised:      opts.Supervised,
		hangTimeout:     opts.HangTimeout,
		startedAt:       startedAt,
		mounts:          mounts,
	}
	f.FS = fusebase.New(fusebase.Options{
		DaemonName:         DaemonName,
		StatusPluralName:   "mounts",
		Targets:            targets,
		StartedAt:          startedAt,
		UID:                opts.UID,
		GID:                opts.GID,
		RenderRootReadme:   f.renderRootReadme,
		RenderRootAgents:   f.renderRootAgents,
		RenderDaemonStatus: f.renderDaemonStatus,
		RenderPluralStatus: f.renderMountsStatus,
		RenderTargetDetail: f.renderMountDetail,
	})
	return f
}
