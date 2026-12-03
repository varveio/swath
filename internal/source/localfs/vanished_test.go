// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// heldChildren holds every child after its parent's read, before its open.
// No worker can open a child until the test releases it through Expand.
type heldChildren struct{ children []Range }

func (*heldChildren) Rows([]Row) error { return nil }
func (h *heldChildren) Child(r Range) error {
	h.children = append(h.children, r)
	return nil
}

func vanishedDirectory(t *testing.T, o *Opened, root string) {
	t.Helper()
	p := o.p
	var unread int
	p.unreadTo = func(string, error) { unread++ }
	p.unreadable = func(string) { t.Error("vanished directory reported unreadable") }
	h := &heldChildren{}
	if err := p.Expand(context.Background(), p.Root(), h); err != nil {
		t.Fatal(err)
	}
	if len(h.children) != 1 || h.children[0].prefix != p.base+"gone/" {
		for _, r := range h.children {
			p.Dispose(r)
		}
		t.Fatalf("parent-read hold did not engage: %+v", h.children)
	}
	child := h.children[0]
	if err := os.RemoveAll(filepath.Join(root, "gone")); err != nil {
		p.Dispose(child)
		t.Fatal(err)
	}
	if err := p.Expand(context.Background(), child, &heldChildren{}); err != nil {
		t.Fatal(err)
	}
	c := o.Report().Coverage
	st := p.Stats()
	if !c.Complete || c.Unreadable != 0 || unread != 0 || st.OpenErrors != 0 {
		t.Fatalf("vanished directory: complete=%v unreadable=%d unread=%d open_errors=%d; want true, 0, 0, 0", c.Complete, c.Unreadable, unread, st.OpenErrors)
	}
	b, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(b, &fields); err != nil {
		t.Fatal(err)
	}
	if st.Vanished != 1 || fields["vanished_dirs"] != float64(1) || st.Errors() != 1 || len(st.Samples) != 0 {
		t.Fatalf("want vanished=1, vanished_dirs=1, errors=1, no samples: %s", b)
	}
	if c.VanishedDirs == nil || *c.VanishedDirs != 1 {
		t.Fatalf("coverage lost vanished directory count: %+v", c)
	}
	if (runtime.GOOS == "linux" || runtime.GOOS == "darwin") && st.DirOpens.Failed["not_found"] != 1 {
		t.Fatalf("missing open unaccounted: %+v", st.DirOpens)
	}
}

func TestMissingRootStillFails(t *testing.T) {
	if _, err := Open(filepath.Join(t.TempDir(), "missing"), Options{}, nil); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing root: %v, want not exist", err)
	}
}

func TestDirectoryVanishedBeforeOpen(t *testing.T) {
	for _, portable := range []bool{false, true} {
		t.Run(fmt.Sprintf("portable=%v", portable), func(t *testing.T) {
			root := t.TempDir()
			mk(t, root, "gone/sub/file", false)
			o, err := Open(root, Options{Fields: Stat, Portable: portable}, nil)
			if err != nil {
				t.Fatal(err)
			}
			vanishedDirectory(t, o, root)
		})
	}
}
