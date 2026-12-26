// SPDX-License-Identifier: Apache-2.0

// Command dropbox-fuse runs the dropbox-fuse FUSE daemon.
package main

import (
	"os"

	"github.com/filmil/infra-fuse/internal/dropbox/app"
)

func main() {
	os.Exit(app.Run(os.Args[1:]))
}
