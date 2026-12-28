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
// (source.TestLibraryImports). ExpandAlias still works offline (including full
// option and endpoint-compatibility validation) for S3 aliases, while
// ResolveAlias returns ErrUnsupported naming the import to add.
func TestResolveAliasUnlinkedS3(t *testing.T) {
	expStatic, err := source.ExpandAlias("t3://bkt/logs/", nil)
	if err != nil || expStatic.Scheme != "t3" || expStatic.Address != "s3://bkt/logs/" || !expStatic.AnonymousSafe || expStatic.Pending != nil {
		t.Fatalf("offline ExpandAlias without s3 linked: %+v, %v", expStatic, err)
	}

	for _, tc := range []struct {
		addr   string
		values map[string]string
		option string
	}{
		{"t3://bkt", map[string]string{"fips": "true"}, "fips"},
		{"b2://bkt", map[string]string{"dualstack": "true"}, "dualstack"},
		{"t3://bkt", map[string]string{"path_style": "garbage"}, "path_style"},
	} {
		_, err := source.ExpandAlias(tc.addr, tc.values)
		var oe *source.OptionError
		if !errors.Is(err, listing.ErrInvalidRequest) || !errors.As(err, &oe) || oe.Option != tc.option {
			t.Errorf("%s %v: err = %v, want OptionError(%q)", tc.addr, tc.values, err, tc.option)
		}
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
