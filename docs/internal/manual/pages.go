// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package manual reads the publication manifest shared by the documentation checks.
package manual

import (
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
)

type Page struct {
	Group, Kind, Path string
	Model, Published  bool
}

// Complete reports whether every leaf in the migration plan has landed.
func Complete(pages []Page) bool {
	for _, p := range pages {
		if !p.Published {
			return false
		}
	}
	return true
}

// Pages returns the manual in navigation order. A planned leaf joins
// both gates when its source lands. Removing a published page is an error.
func Pages(root string) ([]Page, error) {
	b, err := os.ReadFile(filepath.Join(root, "manual-pages.tsv"))
	if err != nil {
		return nil, err
	}
	var pages []Page
	seen, models := map[string]bool{}, map[string]bool{}
	for i, line := range strings.Split(strings.TrimSuffix(string(b), "\n"), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 5 || f[0] == "" || len(f[1]) != 1 || !strings.Contains("ITHCPFRGMSL", f[1]) ||
			(f[2] != "planned" && f[2] != "published") || (f[3] != "model" && f[3] != "leaf") ||
			!fs.ValidPath(f[4]) || path.Ext(f[4]) != ".md" || seen[f[4]] {
			return nil, fmt.Errorf("invalid or duplicate manual-pages.tsv row %d: %q", i+1, line)
		}
		p := Page{Group: f[0], Kind: f[1], Path: f[4], Model: f[3] == "model"}
		seen[p.Path] = true
		if p.Model {
			if models[p.Kind] {
				return nil, fmt.Errorf("two example pages for kind %s", p.Kind)
			}
			models[p.Kind] = true
		}
		_, err := os.Stat(filepath.Join(root, filepath.FromSlash(p.Path)))
		p.Published = err == nil
		if err != nil && !(os.IsNotExist(err) && f[2] == "planned") {
			return nil, err
		}
		pages = append(pages, p)
	}
	if len(models) != 11 {
		return nil, fmt.Errorf("expected a model for each kind, found %d", len(models))
	}
	return pages, nil
}
