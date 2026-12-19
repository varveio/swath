// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin || windows

package refresh_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/varveio/swath/command"
	"github.com/varveio/swath/refresh"
	"github.com/varveio/swath/source/local"
)

// Read a change to one local directory where the source is, and write the
// snapshot where the listing is.
func ExampleApplyPatch() {
	ctx := context.Background()
	work, err := os.MkdirTemp("", "refresh")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(work)
	// The system's temp path can itself go through a symbolic link.
	work, err = filepath.EvalSymlinks(work)
	if err != nil {
		panic(err)
	}
	media, ds, out := filepath.Join(work, "media"), filepath.Join(work, "media-inventory"), filepath.Join(work, "patch")
	for _, dir := range []string{filepath.Join(media, "logs"), out} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			panic(err)
		}
	}
	if _, err := command.List(ctx, command.ListOptions{Source: media, Output: ds, Metadata: "stat"}); err != nil {
		panic(err)
	}
	if err := os.WriteFile(filepath.Join(media, "logs", "new"), []byte("data"), 0600); err != nil {
		panic(err)
	}

	// Where the listing is: hand over the manifest of the snapshot to
	// build on, and note when.
	manifest, err := os.ReadFile(filepath.Join(ds, "manifest.json"))
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(manifest)
	base, handedAt := hex.EncodeToString(sum[:]), time.Now()

	// Where the source is: read logs/ against it, and send the patch, as
	// JSON, with its files.
	root, err := local.OpenDirectory(ctx, media)
	if err != nil {
		panic(err)
	}
	defer root.Close()
	src, err := local.Open(root)
	if err != nil {
		panic(err)
	}
	defer src.Close()
	patch, read, err := refresh.ReadPatch(ctx, refresh.ReadPatchRequest{Source: src, BaseManifest: manifest, PatchDir: out, Prefix: []byte("logs/")})
	if err != nil {
		panic(err)
	}
	sent, err := json.Marshal(patch)
	if err != nil {
		panic(err)
	}
	fmt.Println("read:", read.Summary.Entries, "entries, complete", read.Summary.Complete)

	// Where the listing is: apply what came back to the snapshot handed
	// over, dated by this clock.
	var received refresh.Patch
	if err := json.Unmarshal(sent, &received); err != nil {
		panic(err)
	}
	result, err := refresh.ApplyPatch(ctx, refresh.ApplyPatchRequest{
		DatasetDir: ds, BaseManifestSHA256: base, Patch: received, PatchDir: out,
		NotBefore: handedAt, NotAfter: time.Now(),
	})
	if err != nil {
		panic(err)
	}
	fmt.Println("replaced:", len(result.Replaced), "ranges")
	// Output:
	// read: 2 entries, complete true
	// replaced: 2 ranges
}
