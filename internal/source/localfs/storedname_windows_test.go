// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"errors"
	"os"
	"testing"

	"golang.org/x/sys/windows"
)

// TestStoredNameReadFails: a handle whose path cannot be had returns the
// native error, never a name.
func TestStoredNameReadFails(t *testing.T) {
	entry, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer entry.Close()

	saved := heldFinalPath
	defer func() { heldFinalPath = saved }()
	heldFinalPath = func(windows.Handle, *uint16, uint32, uint32) (uint32, error) { return 0, windows.ERROR_ACCESS_DENIED }
	if name, err := StoredName(context.Background(), entry); name != "" || !errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		t.Fatalf("StoredName = %q, %v, want ERROR_ACCESS_DENIED", name, err)
	}
}
