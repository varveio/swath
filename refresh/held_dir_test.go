// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"context"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/varveio/swath/refresh"
)

func TestRefreshInHeldDirectory(t *testing.T) {
	testRefreshInDirectory(t, false)
}

func TestRefreshInSwappedDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows cannot rename a directory held open by os.Root")
	}

	testRefreshInDirectory(t, true)
}

func testRefreshInDirectory(t *testing.T, swap bool) {
	t.Helper()

	for _, operation := range []string{"ClearCurrentIn", "PruneIn"} {
		t.Run(operation, func(t *testing.T) {
			ctx := context.Background()
			_, ds, _, v1, v2 := currentFixture(t)
			if err := refresh.SetCurrent(ctx, ds, v1, ""); err != nil {
				t.Fatal(err)
			}
			root, err := os.OpenRoot(ds)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()

			held := ds
			var before map[string]string
			if swap {
				// Copy the valid dataset so either directory would accept the operation.
				replacement := filepath.Join(t.TempDir(), "replacement")
				if err := os.CopyFS(replacement, os.DirFS(ds)); err != nil {
					t.Fatal(err)
				}
				before = datasetEntries(t, replacement)

				held = ds + "-moved"
				if err := os.Rename(ds, held); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(replacement, ds); err != nil {
					t.Fatal(err)
				}
			}

			removed := "CURRENT"
			retained := filepath.Join("manifests", v1+".json")
			if operation == "ClearCurrentIn" {
				err = refresh.ClearCurrentIn(ctx, root, v1)
			} else {
				err = refresh.PruneIn(ctx, root, nil)
				removed = filepath.Join("manifests", v2+".json")
			}
			if err != nil {
				t.Fatal(err)
			}

			if _, err := os.Stat(filepath.Join(held, removed)); !errors.Is(err, fs.ErrNotExist) {
				t.Errorf("held directory still contains %s after %s (stat error %v)", removed, operation, err)
			}
			if _, err := root.Stat(retained); err != nil {
				t.Errorf("retained manifest through caller's root after %s: %v", operation, err)
			}
			if operation == "PruneIn" {
				if got, err := refresh.Current(ctx, held); err != nil || got != v1 {
					t.Errorf("CURRENT in held directory after PruneIn = (%q, %v), want (%q, nil)", got, err, v1)
				}
			}
			if swap && !maps.Equal(datasetEntries(t, ds), before) {
				t.Errorf("replacement dataset entries or file bytes changed after %s", operation)
			}
		})
	}
}

func datasetEntries(t *testing.T, dir string) map[string]string {
	t.Helper()

	entries := make(map[string]string)
	tree := os.DirFS(dir)
	err := fs.WalkDir(tree, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			entries[name+"/"] = ""
			return nil
		}

		data, err := fs.ReadFile(tree, name)
		if err != nil {
			return err
		}
		entries[name] = string(data)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return entries
}
