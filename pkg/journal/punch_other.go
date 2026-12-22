// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package journal

import "os"

func punchHole(_ *os.File, _, _ int64) error {
	return nil
}
