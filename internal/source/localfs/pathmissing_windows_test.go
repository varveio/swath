// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"os"
	"testing"

	"golang.org/x/sys/windows"
)

func missingPathError() error { return windows.ERROR_PATH_NOT_FOUND }

func TestPathMissingWindows(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{windows.ERROR_FILE_NOT_FOUND, true},
		{windows.ERROR_PATH_NOT_FOUND, true},
		{windows.ERROR_BAD_NETPATH, false},
		{windows.ERROR_BAD_NET_NAME, false},
		{windows.ERROR_NOT_READY, false},
		{windows.ERROR_ACCESS_DENIED, false},
	} {
		err := &os.PathError{Op: "open", Path: `Z:\gone`, Err: tc.err}
		if got := pathMissing(err); got != tc.want {
			t.Errorf("%v: %v, want %v", err, got, tc.want)
		}
	}
}
