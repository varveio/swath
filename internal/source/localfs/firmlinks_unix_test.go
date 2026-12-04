// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package localfs

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/docs"
	"github.com/varveio/swath/internal/source"
)

// A held temporary root stands in for / without walking the host. The
// volume fixture changes Data's volume identity but keeps its device.
// Linux runs the same walk and proves the warning is darwin-only.
func TestFirmlinkWarningOnOpen(t *testing.T) {
	const dataKey = "System/Volumes/Data/"
	for _, name := range []string{"opened", "excluded", "boundary", "other-root", "missing", "system-root-stat-fails"} {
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
			// Substitute the system root's identity, not the held root's label.
			systemRoot := root
			if name == "other-root" {
				systemRoot = t.TempDir()
				p.root = "/"
			}
			saved := statFirmlinkRoot
			t.Cleanup(func() { statFirmlinkRoot = saved })
			statFirmlinkRoot = func(path string) (fs.FileInfo, error) {
				if path != "/" {
					t.Errorf("system root stat: %q", path)
					return nil, fs.ErrInvalid
				}
				if name == "system-root-stat-fails" {
					return nil, os.ErrPermission
				}
				return os.Stat(systemRoot)
			}
			p.opt.OneFilesystem = name == "boundary"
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
				if entered != (name == "opened" || name == "other-root" || name == "system-root-stat-fails") {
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

// A fake / makes aliases testable on either Unix platform. New captures the
// followed root's identity; its spelling must not decide whether Data repeats.
func TestFirmlinkRootAliases(t *testing.T) {
	root := t.TempDir()
	alias := filepath.Join(t.TempDir(), "Macintosh HD")
	if err := os.Symlink(root, alias); err != nil {
		t.Fatal(err)
	}
	saved := statFirmlinkRoot
	t.Cleanup(func() { statFirmlinkRoot = saved })
	calls := 0
	statFirmlinkRoot = func(path string) (fs.FileInfo, error) {
		calls++
		if path != "/" {
			t.Errorf("system root stat: %q", path)
			return nil, fs.ErrInvalid
		}
		return os.Stat(root)
	}
	for _, path := range []string{root, alias} {
		p, err := New(path, Options{Fields: Stat})
		if err != nil {
			t.Fatal(err)
		}
		if !p.firmlinksCountedTwice("System/Volumes/Data/") {
			t.Errorf("root %q did not match system root identity", path)
		}
		before := calls
		if p.firmlinksCountedTwice("Users/") || calls != before {
			t.Error("unrelated key checked or matched system root")
		}
	}
	if calls != 2 {
		t.Fatalf("system root identity checks=%d, want 2", calls)
	}
}

// Compare the two commands printed by the Darwin warning without walking the host's volumes.
func TestDocsFirmlinkVolumeCommands(t *testing.T) {
	var commands []string
	for _, match := range regexp.MustCompile(`'(swath [^']+)'`).FindAllStringSubmatch(firmlinkWarning, -1) {
		commands = append(commands, match[1])
	}
	page, err := os.ReadFile(docs.Path(t, "troubleshooting.md"))
	if err != nil {
		t.Fatal(err)
	}
	intro, _, ok := strings.Cut(firmlinkWarning, ";")
	if !ok || !strings.Contains(string(page), "> `"+intro+"`") {
		t.Errorf("missing quoted firmlink warning %q", intro)
	}
	block := "<!-- macos-volumes:begin -->\n```sh\n" + strings.Join(commands, "\n") + "\n```\n<!-- macos-volumes:end -->"
	if len(commands) != 2 || !strings.Contains(string(page), block) {
		t.Fatalf("macOS volume advice differs from the displayed commands: %q", commands)
	}
}
