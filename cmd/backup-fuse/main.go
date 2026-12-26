// SPDX-License-Identifier: Apache-2.0

// Command backup-fuse runs the backup-fuse FUSE daemon.
package main

import (
	"os"

	"github.com/filmil/infra-fuse/internal/backup/app"
)

func main() {
	os.Exit(app.Run(os.Args[1:]))
}
