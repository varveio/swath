// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package localfs

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/source"
)

// A held temporary root stands in for / without walking the host. The
// volume fixture changes Data's volume identity but keeps its device.
// Linux runs the same walk and proves the warning is darwin-only.
func TestFirmlinkWarningOnOpen(t *testing.T) {
	const dataKey = "System/Volumes/Data/"
	for _, name := range []string{"opened", "excluded", "boundary", "other-root", "missing"} {
		t.Run(name, func(t *testing.T) {
			root, calls := volumeFixture(t)
			mk(t, root, "System/Volumes", true)
			data := filepath.Join(root, "System/Volumes/Data")
			if err := os.Rename(filepath.Join(root, "m"), data); err != nil {
				t.Fatal(err)
			}
			o, err := OpenDir(holdDir(t, root), "", Options{Fields: Stat, Portable: true})
			if err != nil {
				t.Fatal(err)
			}
			p := o.p
			// All opens still use the held descriptor; root is only the label
			// tested by the warning predicate.
			p.root = "/"
			p.opt.OneFilesystem = name == "boundary"
			if name == "other-root" {
				p.root = root
			}
			if name == "excluded" {
				p.prune = func(key string) bool { return key == dataKey }
			}
			var messages []string
			p.warn = func(code, msg string) {
				if code != source.WarnFirmlinksTwice {
					t.Errorf("warning code %q", code)
				}
				messages = append(messages, msg)
			}
			var st Stats
			r := Range{path: data, prefix: dataKey, at: p.held, below: 3}
			if name == "missing" {
				if err := os.RemoveAll(data); err != nil {
					t.Fatal(err)
				}
				if d, ok, err := p.openRange(context.Background(), r, &st); ok || err != nil {
					d.release()
					t.Fatalf("missing directory: opened=%v err=%v", ok, err)
				}
			} else {
				rows, stats := walk(t, p, 4, 1<<20)
				st = stats
				entered := slices.Contains(rowKeys(rows), dataKey+"hidden/file")
				if entered != (name == "opened" || name == "other-root") {
					t.Fatalf("Data traversal did not engage as expected: %q", rowKeys(rows))
				}
				if name == "boundary" && (calls.Load() == 0 || st.OtherVolume != 1) {
					t.Fatalf("volume check did not engage: calls=%d stats=%+v", calls.Load(), st)
				}
			}
			want := int64(0)
			if runtime.GOOS == "darwin" && name == "opened" {
				want = 1
			}
			if int64(len(messages)) != want || st.FirmlinksCountedTwice != want {
				t.Fatalf("warnings=%d firmlinks_counted_twice=%d, want %d", len(messages), st.FirmlinksCountedTwice, want)
			}
			if name == "opened" {
				// Opening the same directory again must neither warn nor count
				// the warning a second time.
				var again Stats
				d, ok, err := p.openRange(context.Background(), r, &again)
				if !ok || err != nil {
					t.Fatalf("reopen: %v", err)
				}
				d.release()
				if int64(len(messages)) != want || again.FirmlinksCountedTwice != 0 {
					t.Fatalf("reopen repeated warning: %q, stats=%+v", messages, again)
				}
			}
			for _, msg := range messages {
				if strings.ContainsAny(msg, "\r\n") {
					t.Errorf("warning must be one line: %q", msg)
				}
				for _, part := range []string{"firmlinks", "/Users", "/Applications", "under /System/Volumes/Data", "twice", "swath du -x /System/Volumes/Data", "swath du -x /'"} {
					if !strings.Contains(msg, part) {
						t.Errorf("warning lacks %q: %s", part, msg)
					}
				}
			}
		})
	}
}
