// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"os/exec"
	"strings"
	"testing"
)

// TestNoProviderLinked: a program that refreshes local directories, and
// so imports this package and source/local alone, links no cloud SDK and
// no object-store provider: a source's store opens its own listing
// (live.Lister), so this package names no provider.
func TestNoProviderLinked(t *testing.T) {
	const mod = "github.com/varveio/swath"
	banned := []string{"github.com/aws/", "cloud.google.com/", "github.com/Azure/", "google.golang.org/api/",
		mod + "/internal/source/s3", mod + "/internal/source/gcs", mod + "/internal/source/azblob"}

	linked := deps(t, mod+"/refresh", mod+"/source/local")
	if !linked[mod+"/internal/source/localfs"] {
		t.Fatal("the walk does not see the local provider it links (vacuous)")
	}
	for path := range linked {
		for _, b := range banned {
			if strings.HasPrefix(path, b) {
				t.Errorf("refresh with source/local links %s", path)
			}
		}
	}
	if !deps(t, mod+"/source/s3")["github.com/aws/aws-sdk-go-v2/service/s3"] {
		t.Error("the walk does not see the S3 SDK in source/s3 (vacuous)")
	}
}

// deps is every package pkgs import, transitively (non-test files, this
// platform's build).
func deps(t *testing.T, pkgs ...string) map[string]bool {
	t.Helper()
	out, err := exec.Command("go", append([]string{"list", "-deps"}, pkgs...)...).Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			t.Fatalf("go list %v: %v\n%s", pkgs, err, ee.Stderr)
		}
		t.Fatalf("go list %v: %v", pkgs, err)
	}
	m := map[string]bool{}
	for _, p := range strings.Fields(string(out)) {
		m[p] = true
	}
	return m
}
