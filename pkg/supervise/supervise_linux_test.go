// SPDX-License-Identifier: Apache-2.0

//go:build linux

package supervise

import "testing"

func TestLinuxMountinfoAndMemfd(t *testing.T) {
	sample := "120 28 0:42 / /mnt/my\\040drive rw,nosuid - fuse.gdrive gdrive rw\n" +
		"121 28 0:49 / /mnt/my\\040drive rw,nosuid - fuse.gdrive gdrive rw\n"
	if got := mountMinor(sample, "/mnt/my drive"); got != "49" {
		t.Fatalf("mountMinor = %q, want 49", got)
	}
	if got := mountMinor(sample, "/mnt/missing"); got != "" {
		t.Fatalf("mountMinor missing = %q, want empty", got)
	}
	if got := ConnectionPath("/nonexistent/mountpoint/for/test"); got != "" {
		t.Fatalf("ConnectionPath(nonexistent) = %q, want empty", got)
	}

	f, err := memFile("supervise-test")
	if err != nil {
		t.Fatalf("memFile: %v", err)
	}
	defer f.Close()
	if _, err := f.Write([]byte("hello")); err != nil {
		t.Fatalf("memFile write: %v", err)
	}
}
