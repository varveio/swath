// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin || windows

package refresh_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/swath/command"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/reader/view"
	"github.com/varveio/swath/refresh"
	"github.com/varveio/swath/source/local"
)

// Prepare a change to one local directory, inspect it and publish it.
func ExamplePrepare() {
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
	media, ds := filepath.Join(work, "media"), filepath.Join(work, "media-inventory")
	if err := os.MkdirAll(filepath.Join(media, "logs"), 0700); err != nil {
		panic(err)
	}
	old := filepath.Join(media, "logs", "old")
	if err := os.WriteFile(old, []byte("data"), 0600); err != nil {
		panic(err)
	}
	if err := os.WriteFile(filepath.Join(media, "notes.txt"), nil, 0600); err != nil {
		panic(err)
	}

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

	var final command.ListProgress
	r, err := command.List(ctx, command.ListOptions{
		Root:   &command.HeldRoot{Dir: root, URI: "media"},
		Output: ds, Metadata: "stat",
		Progress: func(p command.ListProgress) { final = p },
	})
	if err != nil {
		panic(err)
	}
	fmt.Println(r.Status, r.ExitCode, final.State)
	if err := os.Rename(old, filepath.Join(media, "logs", "new")); err != nil {
		panic(err)
	}

	expected, err := refresh.Current(ctx, ds)
	if err != nil {
		panic(err)
	}
	baseDigest := expected
	if expected == "" {
		base, err := reader.OpenDir(ctx, ds, seekparquet.OpenOptions{ManifestPath: "manifest.json"})
		if err != nil {
			panic(err)
		}
		baseDigest = base.Metadata().Manifest.ManifestSHA256
		if err := base.Close(); err != nil {
			panic(err)
		}
	}

	result, err := refresh.Prepare(ctx, refresh.Request{
		Source: src, DatasetDir: ds, BaseManifestSHA256: baseDigest, Prefix: []byte("logs/"),
	})
	if err != nil {
		panic(err)
	}
	candidate, err := reader.OpenDirSnapshot(ctx, ds, result.ManifestSHA256, seekparquet.OpenOptions{})
	if err != nil {
		panic(err)
	}
	if err := candidate.CheckSchema(ctx); err != nil {
		panic(err)
	}
	inventory, err := view.Open(candidate)
	if err != nil {
		panic(err)
	}
	for _, key := range []string{"logs/old", "logs/new", "notes.txt"} {
		found, err := inventory.Lookup(ctx, []byte(key))
		if err != nil {
			panic(err)
		}
		fmt.Println(key, found.State)
		want := listing.LookupPresent
		if key == "logs/old" {
			want = listing.LookupAbsent
		}
		if found.State != want {
			panic("unexpected candidate contents")
		}
	}
	if err := refresh.SetCurrent(ctx, ds, result.ManifestSHA256, expected); err != nil {
		panic(err)
	}
	selected, err := refresh.Current(ctx, ds)
	if err != nil {
		panic(err)
	}
	fmt.Println("candidate selected:", selected == result.ManifestSHA256)
	if err := candidate.Close(); err != nil {
		panic(err)
	}
	// Return to the initial listing, then retire the unselected candidate.
	if err := refresh.ClearCurrent(ctx, ds, selected); err != nil {
		panic(err)
	}
	if err := refresh.Prune(ctx, ds, nil); err != nil {
		panic(err)
	}
	_, err = reader.OpenDirSnapshot(ctx, ds, result.ManifestSHA256, seekparquet.OpenOptions{})
	fmt.Println("candidate removed:", errors.Is(err, fs.ErrNotExist))
	// Output:
	// completed 0 done
	// logs/old absent
	// logs/new present
	// notes.txt present
	// candidate selected: true
	// candidate removed: true
}
