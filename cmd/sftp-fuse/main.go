// SPDX-License-Identifier: Apache-2.0

// Command sftp-fuse runs the sftp-fuse FUSE daemon.
package main

import (
	"os"

	"github.com/filmil/infra-fuse/internal/sftp/app"
)

func main() {
	os.Exit(app.Run(os.Args[1:]))
}
