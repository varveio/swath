// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package local_test

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source/local"
)

func TestStoredNameCanceled(t *testing.T) {
	entry, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer entry.Close()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if name, err := local.StoredName(ctx, entry); name != "" || !errors.Is(err, context.Canceled) {
		t.Fatalf("StoredName = %q, %v, want cancellation", name, err)
	}
	if _, err := entry.Stat(); err != nil {
		t.Fatalf("caller lost its handle: %v", err)
	}
}

func TestStoredNameNoEntry(t *testing.T) {
	if name, err := local.StoredName(t.Context(), nil); name != "" || !errors.Is(err, listing.ErrInvalidRequest) {
		t.Fatalf("StoredName(nil) = %q, %v, want ErrInvalidRequest", name, err)
	}
}
