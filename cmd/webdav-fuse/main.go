// SPDX-License-Identifier: Apache-2.0

// Command webdav-fuse runs the webdav-fuse FUSE daemon.
package main

import (
	"os"

	"github.com/filmil/infra-fuse/internal/webdav/app"
)

func main() {
	os.Exit(app.Run(os.Args[1:]))
}
