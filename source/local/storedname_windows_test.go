// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package local_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source/local"
)

// storedNameOf opens path and reads its stored name.
func storedNameOf(t *testing.T, path string) (string, error) {
	t.Helper()
	entry, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer entry.Close()

	name, err := local.StoredName(t.Context(), entry)
	if _, serr := entry.Stat(); serr != nil {
		t.Errorf("caller lost its handle: %v", serr)
	}
	return name, err
}

// TestStoredNameWindowsCase: a file and a directory opened by a name in
// another case are named as their directory stores them.
func TestStoredNameWindowsCase(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "Notes"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "Notes", "Foo.txt"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "notes", "foo.txt")); err != nil {
		t.Skipf("the volume resolves no name from another case: %v", err)
	}

	for opened, want := range map[string]string{
		`Notes`: "Notes", `notes`: "Notes", `NOTES`: "Notes",
		`Notes\Foo.txt`: "Foo.txt", `notes\foo.txt`: "Foo.txt", `NOTES\FOO.TXT`: "Foo.txt",
	} {
		if got, err := storedNameOf(t, filepath.Join(dir, opened)); got != want || err != nil {
			t.Errorf("StoredName(%s) = %q, %v, want %q", opened, got, err, want)
		}
	}
}

// TestStoredNameWindowsLong: a name whose path outgrows the first buffer
// is read whole.
func TestStoredNameWindowsLong(t *testing.T) {
	long := strings.Repeat("Long", 60)
	dir := filepath.Join(t.TempDir(), long+"Dir")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, long+"File.txt")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := storedNameOf(t, file); got != long+"File.txt" || err != nil {
		t.Errorf("StoredName = %q, %v, want %q", got, err, long+"File.txt")
	}
}

// TestStoredNameWindowsHardLink: a file with two names is named by the
// link its handle was opened by.
func TestStoredNameWindowsHardLink(t *testing.T) {
	dir := t.TempDir()
	first, second := filepath.Join(dir, "First.txt"), filepath.Join(dir, "Second.txt")
	if err := os.WriteFile(first, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(first, second); err != nil {
		t.Skipf("no hard links here: %v", err)
	}
	for opened, want := range map[string]string{first: "First.txt", second: "Second.txt"} {
		if got, err := storedNameOf(t, opened); got != want || err != nil {
			t.Errorf("StoredName(%s) = %q, %v, want %q", opened, got, err, want)
		}
	}
}

// TestStoredNameWindowsVolumeRoot: a volume root has no name to read.
func TestStoredNameWindowsVolumeRoot(t *testing.T) {
	root := filepath.VolumeName(t.TempDir()) + `\`
	if got, err := storedNameOf(t, root); got != "" || !errors.Is(err, listing.ErrUnsupported) {
		t.Errorf("StoredName(%s) = %q, %v, want ErrUnsupported", root, got, err)
	}
}
