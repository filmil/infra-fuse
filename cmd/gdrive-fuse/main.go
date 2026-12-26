// SPDX-License-Identifier: Apache-2.0

// Command gdrive-fuse runs the gdrive-fuse FUSE daemon.
package main

import (
	"os"

	"github.com/filmil/infra-fuse/internal/gdrive/app"
)

func main() {
	os.Exit(app.Run(os.Args[1:]))
}
