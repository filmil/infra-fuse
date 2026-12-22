// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"strings"
	"testing"

	"github.com/filmil/infra-fuse/pkg/version"
)

func TestVersionExportedToConsumers(t *testing.T) {
	if got := version.String("infra-fuse"); !strings.Contains(got, "infra-fuse") {
		t.Fatalf("version.String() = %q, want daemon name", got)
	}
}
