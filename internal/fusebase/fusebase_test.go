// SPDX-License-Identifier: Apache-2.0

package fusebase

import (
	"context"
	"syscall"
	"testing"

	"github.com/filmil/infra-fuse/third_party/fuse"
)

func TestRootSyntheticLayoutAndProbe(t *testing.T) {
	f := New(Options{
		DaemonName:         "test-fuse",
		StatusPluralName:   "targets",
		Targets:            map[string]Engine{"alpha": nil},
		RenderRootReadme:   func() []byte { return []byte("readme") },
		RenderRootAgents:   func() []byte { return []byte("agents") },
		RenderDaemonStatus: func() []byte { return []byte("daemon: test-fuse\n") },
		RenderPluralStatus: func() []byte { return []byte("TARGET\nalpha\n") },
		RenderTargetDetail: func(name string) ([]byte, bool) {
			if name == "alpha" {
				return []byte("target: alpha\n"), true
			}
			return nil, false
		},
	})

	ctx := context.Background()
	rootIface, err := f.Root()
	if err != nil {
		t.Fatal(err)
	}
	root := rootIface.(*Node)

	// Open with Dir=true returns the directory node itself.
	dh, err := root.Open(ctx, &fuse.OpenRequest{Dir: true}, &fuse.OpenResponse{})
	if err != nil || dh != root {
		t.Fatalf("Open(Dir=true) = (%v, %v), want root node", dh, err)
	}

	// Status directory exposes daemon, targets, and alpha.
	statusDir, err := root.Lookup(ctx, ".status")
	if err != nil {
		t.Fatalf("Lookup(.status): %v", err)
	}
	daemonNode, err := statusDir.(*Node).Lookup(ctx, "daemon")
	if err != nil {
		t.Fatalf("Lookup(daemon): %v", err)
	}
	h, err := daemonNode.(*Node).Open(ctx, &fuse.OpenRequest{Flags: fuse.OpenReadOnly}, &fuse.OpenResponse{})
	if err != nil {
		t.Fatalf("Open(daemon): %v", err)
	}
	var resp fuse.ReadResponse
	if err := h.(*Handle).Read(ctx, &fuse.ReadRequest{Size: 1024}, &resp); err != nil {
		t.Fatalf("Read(daemon): %v", err)
	}
	if string(resp.Data) != "daemon: test-fuse\n" {
		t.Fatalf("daemon = %q", string(resp.Data))
	}

	// Write open on synthetic file returns EROFS.
	if _, err := daemonNode.(*Node).Open(ctx, &fuse.OpenRequest{Flags: fuse.OpenReadWrite}, &fuse.OpenResponse{}); err != syscall.EROFS {
		t.Fatalf("Open(RW) on synthetic file = %v, want EROFS", err)
	}
}
