// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package local_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"testing"

	"github.com/varveio/swath/source/local"
)

func TestVolumeIDCanceled(t *testing.T) {
	root, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var probe local.VolumeProbe
	if id, err := probe.ReadVolumeID(ctx, root); id != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("ReadVolumeID = %v, %v, want cancellation", id, err)
	}
	if _, err := root.Stat(); err != nil {
		t.Fatalf("caller lost its handle: %v", err)
	}
}

func TestVolumeIDKeepsRootOpen(t *testing.T) {
	root, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	var probe local.VolumeProbe
	if _, err := probe.ReadVolumeID(t.Context(), root); err != nil {
		t.Fatal(err)
	}
	if _, err := root.Stat(); err != nil {
		t.Fatalf("caller lost its handle: %v", err)
	}
}

func ExampleVolumeProbe_ReadVolumeID() {
	root, err := os.Open(".")
	if err != nil {
		log.Fatal(err)
	}
	defer root.Close()

	var probe local.VolumeProbe
	id, err := probe.ReadVolumeID(context.Background(), root)
	if err != nil {
		log.Fatal(err)
	}
	if id != nil {
		fmt.Println(id.Kind, id.Value)
	}
}
