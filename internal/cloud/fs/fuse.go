// SPDX-License-Identifier: Apache-2.0

package fs

import (
	"time"

	"github.com/filmil/infra-fuse/internal/fusebase"
)

const (
	// DaemonName identifies cloud-fuse in supervisor probes and memfd journals.
	DaemonName = "cloud-fuse"
)

type fuseNode = fusebase.Node
type fuseHandle = fusebase.Handle

// FuseFS serves a fortified multi-profile object-storage mount root with
// synthetic .status/, README.md, and AGENTS.md entries and journal recovery.
type FuseFS struct {
	*fusebase.FS

	mountpoint      string
	fuseControlPath string
	cacheDir        string
	supervised      bool
	hangTimeout     time.Duration
	startedAt       time.Time

	profiles map[string]*ProfileMount
}

// NewMultiFuseFS constructs a fortified multi-profile cloud-fuse filesystem.
func NewMultiFuseFS(opts MultiOptions) *FuseFS {
	startedAt := time.Now()
	profs := make(map[string]*ProfileMount, len(opts.Profiles))
	targets := make(map[string]fusebase.Engine, len(opts.Profiles))
	for i := range opts.Profiles {
		p := opts.Profiles[i]
		profs[p.Label] = &p
		if p.Engine != nil {
			targets[p.Label] = p.Engine
		} else {
			targets[p.Label] = nil
		}
	}
	f := &FuseFS{
		mountpoint:      opts.Mountpoint,
		fuseControlPath: opts.FuseControlPath,
		cacheDir:        opts.CacheDir,
		supervised:      opts.Supervised,
		hangTimeout:     opts.HangTimeout,
		startedAt:       startedAt,
		profiles:        profs,
	}
	f.FS = fusebase.New(fusebase.Options{
		DaemonName:         DaemonName,
		StatusPluralName:   "profiles",
		TargetRootRO:       true,
		Targets:            targets,
		StartedAt:          startedAt,
		UID:                opts.UID,
		GID:                opts.GID,
		RenderRootReadme:   f.renderRootReadme,
		RenderRootAgents:   f.renderRootAgents,
		RenderDaemonStatus: f.renderDaemonStatus,
		RenderPluralStatus: f.renderProfilesStatus,
		RenderTargetDetail: f.renderProfileDetail,
	})
	return f
}
