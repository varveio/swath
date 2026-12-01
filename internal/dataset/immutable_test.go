// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package dataset

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestInstallSyncsTheDirectoryItWrote: the directory moved aside and
// another put at its name between the link and the sync (a hold on
// afterLink) fails the install: the directory written is not the one the
// name reaches, so the name made would name nothing a reader finds.
func TestInstallSyncsTheDirectoryItWrote(t *testing.T) {
	ds := t.TempDir()
	sub := openSub(t, ds, "manifests")
	defer func() { afterLink = func(string, string) {} }()
	afterLink = func(dir, _ string) {
		if err := os.Rename(filepath.Join(ds, dir), filepath.Join(ds, "aside")); err != nil {
			t.Error(err)
		}
		if err := os.Mkdir(filepath.Join(ds, dir), 0o755); err != nil {
			t.Error(err)
		}
	}
	tmp, sum := writeTemp(t, sub, "{}")
	if err := sub.Install(tmp, sum+".json", sum); err == nil {
		t.Fatal("an install into a directory moved aside succeeded")
	}
}

// TestInstallNeverReplaces: a name that holds the same bytes takes the
// install (a concurrent one made it), one that holds others is refused
// (fs.ErrExist) and keeps its bytes; the installed file has the bytes.
func TestInstallNeverReplaces(t *testing.T) {
	ds := t.TempDir()
	sub := openSub(t, ds, "patches")
	tmp, sum := writeTemp(t, sub, "bytes")
	if err := sub.Install(tmp, "x", sum); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(ds, "patches", "x")); err != nil || string(b) != "bytes" {
		t.Fatalf("installed x = %q, %v", b, err)
	}
	if err := sub.Install(tmp, "x", sum); err != nil {
		t.Fatalf("the same bytes again: %v", err)
	}

	other, otherSum := writeTemp(t, sub, "other")
	if err := sub.Install(other, "x", otherSum); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("other bytes at the name: %v, want fs.ErrExist", err)
	}
	if b, _ := os.ReadFile(filepath.Join(ds, "patches", "x")); string(b) != "bytes" {
		t.Fatalf("x replaced: %q", b)
	}
}

// TestHoldsSameBytes: a regular file with the same bytes is accepted, one
// with others is refused (fs.ErrExist).
func TestHoldsSameBytes(t *testing.T) {
	ds := t.TempDir()
	sub := openSub(t, ds, "patches")
	if err := os.WriteFile(filepath.Join(ds, "patches", "x"), []byte("bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("bytes"))
	if err := sub.holds("x", hex.EncodeToString(sum[:])); err != nil {
		t.Fatal(err)
	}
	if err := sub.holds("x", strings.Repeat("0", 64)); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("other bytes: %v, want fs.ErrExist", err)
	}
}

// TestSubRefusesALink: a directory name that is a symbolic link, to a
// directory inside the Dir or out of it, is refused (ErrUnsafeLayout), and
// so is a file at the name.
func TestSubRefusesALink(t *testing.T) {
	ds := t.TempDir()
	if err := os.Mkdir(filepath.Join(ds, "real"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ds, "file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, link := range []struct{ name, target string }{{"inside", "real"}, {"outside", t.TempDir()}} {
		if err := os.Symlink(link.target, filepath.Join(ds, link.name)); err != nil {
			t.Skipf("creating symbolic links needs privilege on this host: %v", err)
		}
	}
	d, err := OpenDir(ds)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, name := range []string{"inside", "outside", "file"} {
		if s, err := d.Sub(name, true); !errors.Is(err, ErrUnsafeLayout) {
			s.Close()
			t.Errorf("Sub(%q): %v, want ErrUnsafeLayout", name, err)
		}
	}
}

func openSub(t *testing.T, ds, name string) *Sub {
	t.Helper()
	d, err := OpenDir(ds)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	s, err := d.Sub(name, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// writeTemp creates a synced file in s holding content and returns its
// name and its SHA-256.
func writeTemp(t *testing.T, s *Sub, content string) (string, string) {
	t.Helper()
	sum := sha256.Sum256([]byte(content))
	name := ".tmp-" + hex.EncodeToString(sum[:4])
	f, err := s.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(content); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		t.Fatal(err)
	}
	return name, hex.EncodeToString(sum[:])
}
