// SPDX-License-Identifier: Apache-2.0

//go:build linux

package journal

import (
	"os"
	"syscall"
)

func punchHole(f *os.File, off, length int64) error {
	if length <= 0 {
		return nil
	}
	const (
		fallocFlKeepSize  = 0x01
		fallocFlPunchHole = 0x02
	)
	return syscall.Fallocate(int(f.Fd()), fallocFlKeepSize|fallocFlPunchHole, off, length)
}
