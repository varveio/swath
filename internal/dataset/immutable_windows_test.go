// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build windows

package dataset

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// TestSubRefusesAJunction: a directory name that is a junction (mklink
// /J, which needs no privilege), to a directory inside the Dir or out of
// it, is refused (ErrUnsafeLayout), nothing is created through it, and a
// file read through a junction on its path is refused with ErrUnsafeLayout
// (never masked as fs.ErrNotExist).
func TestSubRefusesAJunction(t *testing.T) {
	ds, outside := t.TempDir(), t.TempDir()
	if err := os.MkdirAll(filepath.Join(ds, "real"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ds, "real", "f"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	for name, target := range map[string]string{"inside": filepath.Join(ds, "real"), "outside": outside} {
		link := filepath.Join(ds, name)
		if out, err := exec.Command("cmd", "/c", "mklink", "/J", link, target).CombinedOutput(); err != nil {
			t.Fatalf("mklink /J %s %s: %v: %s", link, target, err, out)
		}
	}
	d, err := OpenDir(ds)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, name := range []string{"inside", "outside"} {
		if s, err := d.Sub(name, true); !errors.Is(err, ErrUnsafeLayout) {
			s.Close()
			t.Errorf("Sub(%q): %v, want ErrUnsafeLayout", name, err)
		}
	}
	if names, err := os.ReadDir(outside); err != nil || len(names) != 0 {
		t.Errorf("outside holds %v, %v", names, err)
	}

	f, err := d.Source().Open(context.Background(), "real/f")
	if err != nil {
		t.Fatalf("real/f: %v", err)
	}
	f.Close()
	if _, err := d.Source().Open(context.Background(), "inside/f"); !errors.Is(err, ErrUnsafeLayout) || errors.Is(err, fs.ErrNotExist) {
		t.Errorf("inside/f through a junction: %v, want ErrUnsafeLayout (not fs.ErrNotExist)", err)
	}
}
