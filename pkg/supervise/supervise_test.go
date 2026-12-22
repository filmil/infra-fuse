// SPDX-License-Identifier: Apache-2.0

package supervise

import (
	"reflect"
	"testing"
)

func TestArgsWithout(t *testing.T) {
	cases := []struct {
		args []string
		want []string
	}{
		{
			args: []string{"-supervise", "-label", "work", "/mnt/g"},
			want: []string{"-label", "work", "/mnt/g"},
		},
		{
			args: []string{"--supervise=true", "-label=work", "--", "-supervise"},
			want: []string{"-label=work", "--", "-supervise"},
		},
		{
			args: []string{"-supervise=false", "/mnt/g"},
			want: []string{"/mnt/g"},
		},
	}
	for _, tc := range cases {
		got := ArgsWithout(tc.args, "supervise")
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("ArgsWithout(%v) = %v, want %v", tc.args, got, tc.want)
		}
	}
}

func TestProbeName(t *testing.T) {
	if got := ProbeName("gdrive-fuse"); got != "._gdrive-fuse-probe" {
		t.Fatalf("ProbeName = %q, want ._gdrive-fuse-probe", got)
	}
}
