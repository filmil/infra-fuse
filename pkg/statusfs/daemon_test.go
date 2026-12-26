// SPDX-License-Identifier: Apache-2.0

package statusfs

import (
	"strings"
	"testing"
	"time"
)

func TestRenderDaemonStatusColon(t *testing.T) {
	got := string(RenderDaemonStatus(DaemonInfo{
		Daemon:                   "cloud-fuse",
		Format:                   FormatColon,
		Supervised:               true,
		Mountpoint:               "/mnt/cloud",
		FuseControlPath:          "/sys/fs/fuse/connections/99",
		OmitEmptyFuseControlPath: true,
		CacheDir:                 "/var/cache/infra-fuse/cloud",
		StartedAt:                time.Now().Add(-5 * time.Second),
		HangTimeout:              time.Minute,
		Extra:                    []Field{{Key: "profiles", Value: "2"}},
	}))
	for _, want := range []string{
		"daemon: cloud-fuse\n",
		"mode: supervised\n",
		"mountpoint: /mnt/cloud\n",
		"fuse_control_path: /sys/fs/fuse/connections/99\n",
		"cache_dir: /var/cache/infra-fuse/cloud\n",
		"uptime_seconds: ",
		"hang_timeout: 1m0s\n",
		"profiles: 2\n",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in:\n%s", want, got)
		}
	}
}

func TestRenderDaemonStatusEquals(t *testing.T) {
	got := string(RenderDaemonStatus(DaemonInfo{
		Daemon:          "sftp-fuse",
		Format:          FormatEquals,
		Supervised:      false,
		Mountpoint:      "/mnt/sftp",
		FuseControlPath: "/sys/fs/fuse/connections/88",
		StartedAt:       time.Now().Add(-2 * time.Second),
		HangTimeout:     time.Minute,
		Extra:           []Field{{Key: "hosts_count", Value: "3"}},
	}))
	for _, want := range []string{
		"daemon=sftp-fuse\n",
		"mode=direct\n",
		"mountpoint=/mnt/sftp\n",
		"fuse_control_path=/sys/fs/fuse/connections/88\n",
		"cache_dir=none\n",
		"uptime=",
		"hang_timeout=1m0s\n",
		"hosts_count=3\n",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in:\n%s", want, got)
		}
	}
}
