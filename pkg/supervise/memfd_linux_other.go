// SPDX-License-Identifier: Apache-2.0

//go:build linux && !amd64 && !arm64

package supervise

const (
	memfdKnown     = false
	sysMemfdCreate = 0
)
