// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package vercel_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
	_ "github.com/varveio/swath/source/vercel"
)

// TestResolveAliasUnlinkedS3: source/vercel links only vercel, never source/s3
// (source.TestLibraryImports). ExpandAlias still works offline for S3 aliases,
// while ResolveAlias returns ErrUnsupported naming the import to add.
func TestResolveAliasUnlinkedS3(t *testing.T) {
	expStatic, err := source.ExpandAlias("t3://bkt/logs/", nil)
	if err != nil || !expStatic.Aliased || expStatic.Address != "s3://bkt/logs/" || !expStatic.PublicSafe || expStatic.Pending != nil {
		t.Fatalf("offline ExpandAlias without s3 linked: %+v, %v", expStatic, err)
	}

	for _, addr := range []string{"b2://bkt", "r2://bkt"} {
		exp, err := source.ExpandAlias(addr, nil)
		if err != nil || exp.Pending == nil {
			t.Fatalf("%s: ExpandAlias = %+v, %v", addr, exp, err)
		}
		_, err = source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{})
		if !errors.Is(err, listing.ErrUnsupported) {
			t.Fatalf("%s: ResolveAlias err = %v, want ErrUnsupported", addr, err)
		}
		for _, want := range []string{"s3://", "compiled in: vercel", `import _ "github.com/varveio/swath/source/s3"`} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: err %q does not contain %q", addr, err.Error(), want)
			}
		}
	}
}
