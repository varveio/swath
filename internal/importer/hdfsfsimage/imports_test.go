// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	gobuild "go/build"
	"strings"
	"testing"
)

// TestNoNetwork: the importer and its decoder import nothing that reaches
// a network or runs a program, and no store's provider; an image is read
// from local disk only. (Shared packages they import, such as source,
// link net/http for others, so the check is of the direct imports.)
func TestNoNetwork(t *testing.T) {
	const swath = "github.com/varveio/swath/"
	allowed := map[string]bool{swath + "internal/source": true, swath + "internal/source/tree": true, swath + "internal/source/hdfs": true}
	for _, dir := range []string{".", "fsimage"} {
		pkg, err := gobuild.ImportDir(dir, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range pkg.Imports {
			if imp == "net" || strings.HasPrefix(imp, "net/") || imp == "os/exec" || imp == "crypto/tls" ||
				strings.HasPrefix(imp, swath+"internal/source/") && !allowed[imp] || strings.Contains(imp, "objhttp") {
				t.Errorf("%s imports %s", dir, imp)
			}
		}
	}
}
