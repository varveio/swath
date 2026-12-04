// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin || windows

package local_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/varveio/swath/reader/du"
	dutree "github.com/varveio/swath/reader/du/tree"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source/local"
)

func mediaDirectory() (string, func()) {
	dir, err := os.MkdirTemp("", "media")
	if err != nil {
		panic(err)
	}
	path, err := filepath.EvalSymlinks(dir)
	if err != nil {
		panic(err)
	}
	if err := os.Mkdir(filepath.Join(path, "logs"), 0700); err != nil {
		panic(err)
	}
	if err := os.WriteFile(filepath.Join(path, "logs", "a"), []byte("demo"), 0600); err != nil {
		panic(err)
	}
	return path, func() { os.RemoveAll(dir) }
}

// Open a directory, page one level, then close the source before the directory.
func Example() {
	ctx := context.Background()
	media, cleanup := mediaDirectory()
	defer cleanup()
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
	req := listing.PageRequest{Prefix: []byte("logs/"), Limit: 100}
	for {
		page, err := src.Page(ctx, req)
		if err != nil {
			panic(err)
		}
		for _, e := range page.Entries {
			fmt.Println(e.Kind, string(e.Key))
		}
		if page.Next == "" {
			break
		}
		req.Token = page.Next
	}
	// Output:
	// file logs/a
}

func Example_summarize() {
	ctx := context.Background()
	media, cleanup := mediaDirectory()
	defer cleanup()
	stamp := time.Date(2026, 3, 20, 0, 0, 0, 0, time.UTC)
	if err := os.Chtimes(filepath.Join(media, "logs", "a"), stamp, stamp); err != nil {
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

	tally, err := du.New(du.Options{Prefixes: []string{"", "logs/"}})
	if err != nil {
		panic(err)
	}
	facts, err := local.ReadRootFacts(ctx, root)
	if err != nil {
		panic(err)
	}
	if err := tally.Add([]listing.Entry{{Kind: listing.KindDir, AllocatedBytes: facts.AllocatedBytes}}); err != nil {
		panic(err)
	}
	summary, err := src.Walk(ctx, listing.WalkRequest{}, func(b listing.WalkBatch) error {
		return tally.Add(b.Entries)
	})
	if err != nil {
		panic(err)
	}
	fmt.Println("complete:", summary.Complete)
	for _, t := range tally.Result() {
		fmt.Printf("%q: %d file, %d apparent bytes\n", t.Prefix, t.Files, t.Size)
	}
	node := func(t du.Totals) dutree.Node {
		return dutree.Node{Key: t.Prefix, Bytes: t.Size, Objects: t.Files,
			Missing: t.SizeMissing, Newest: t.Newest, Children: 1}
	}
	totals := tally.Result()
	t := &dutree.Tree{Total: node(totals[0]), Nodes: []dutree.Node{node(totals[1])}}
	rows := dutree.Select(t, 10)
	cost := dutree.Column{Heading: "cost/mo", Align: dutree.Right}
	for _, r := range rows {
		cost.Cells = append(cost.Cells, fmt.Sprintf("$%.2f", float64(r.Bytes)/(1<<30)*0.02))
	}
	err = dutree.Render(os.Stdout, dutree.Layout{Label: "media", Width: 80, Loc: time.UTC}, rows, cost)
	if err != nil {
		panic(err)
	}
	// Output:
	// complete: true
	// "": 1 file, 4 apparent bytes
	// "logs/": 1 file, 4 apparent bytes
	// size  objects  share              newest          cost/mo  path
	//  4 B        1   100%  ██████████  2026-03-20 UTC    $0.00  media
	//  4 B        1   100%  ██████████  2026-03-20        $0.00    logs/
}
