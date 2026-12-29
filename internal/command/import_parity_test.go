// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"slices"
	"strings"
	"testing"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/report"
	"github.com/varveio/swath/source"
)

// TestImportCatalogParity asserts 1:1 parity between internal/command.importKinds
// (with Kind.Define, importer.DefineCommon, and global flags) and the public
// report package catalog. Any new kind or flag added to swath import fails this
// test until package report classifies it or runnerOwned accounts for it.
func TestImportCatalogParity(t *testing.T) {
	runnerOwned := map[string]bool{
		// importer.DefineCommon
		"output":                      true,
		"overwrite":                   true,
		"prefix":                      true,
		"output-gcs-credentials-file": true,
		"output-s3-region":            true,
		"output-s3-profile":           true,
		"output-azure-sas-token":      true,
		"output-endpoint-url":         true,
		"workers":                     true,
		"part-size":                   true,
		"scratch":                     true,
		"report":                      true,
		// termOptions.registerGlobal
		"verbose":    true,
		"quiet":      true,
		"color":      true,
		"log-format": true,
	}

	// Verify importer.DefineCommon + termOptions.registerGlobal match runnerOwned 1:1.
	commonFS := pflag.NewFlagSet("common", pflag.ContinueOnError)
	importer.DefineCommon(commonFS, &importer.Common{}, "")
	var term termOptions
	term.registerGlobal(commonFS)
	seenCommon := map[string]bool{}
	commonFS.VisitAll(func(fl *pflag.Flag) {
		seenCommon[fl.Name] = true
		if !runnerOwned[fl.Name] {
			t.Errorf("common/global flag --%s is missing from runnerOwned allowlist", fl.Name)
		}
	})
	for name := range runnerOwned {
		if !seenCommon[name] {
			t.Errorf("runnerOwned lists --%s, which is not defined by DefineCommon or registerGlobal", name)
		}
	}

	// Verify 1:1 format set between importKinds and report.Formats().
	catalog := report.Formats()
	if len(catalog) != len(importKinds) {
		t.Fatalf("report.Formats() has %d formats, importKinds has %d", len(catalog), len(importKinds))
	}
	byName := make(map[string]report.Format, len(catalog))
	for _, f := range catalog {
		if _, dup := byName[f.Name]; dup {
			t.Errorf("duplicate format %q in report.Formats()", f.Name)
		}
		byName[f.Name] = f
	}

	for _, k := range importKinds {
		f, ok := report.Lookup(k.Name)
		if !ok {
			t.Errorf("importKind %q is missing from report.Formats()", k.Name)
			continue
		}
		delete(byName, k.Name)

		if !slices.Equal(f.Location.Schemes, k.Schemes) {
			t.Errorf("%s: report Schemes=%v, importKind Schemes=%v", k.Name, f.Location.Schemes, k.Schemes)
		}

		// Collect the kind's own flags via Kind.Define.
		ownFS := pflag.NewFlagSet(k.Name, pflag.ContinueOnError)
		k.Define(ownFS)

		// Also verify the combined flag set matches common + own with no extras.
		fullFS := pflag.NewFlagSet(k.Name+"-full", pflag.ContinueOnError)
		var c importer.Common
		kindFlags(fullFS, &c, k)
		var tm termOptions
		tm.registerGlobal(fullFS)

		optByFlag := make(map[string]report.Option, len(f.Options))
		for _, opt := range f.Options {
			if _, dup := optByFlag[opt.Flag]; dup {
				t.Errorf("%s: duplicate option Flag %q", k.Name, opt.Flag)
			}
			wantName := strings.ReplaceAll(opt.Flag, "-", "_")
			if opt.Name != wantName {
				t.Errorf("%s: option Name=%q does not match snake_case of Flag=%q (%q)", k.Name, opt.Name, opt.Flag, wantName)
			}
			optByFlag[opt.Flag] = opt
		}

		seenOwn := map[string]bool{}
		ownFS.VisitAll(func(fl *pflag.Flag) {
			seenOwn[fl.Name] = true
			if runnerOwned[fl.Name] {
				t.Errorf("%s: kind defines runner-owned flag --%s", k.Name, fl.Name)
			}
			opt, ok := optByFlag[fl.Name]
			if !ok {
				t.Errorf("%s: flag --%s from Kind.Define is missing from report.Format.Options", k.Name, fl.Name)
				return
			}
			d := cli.Described(fl)
			var wantType source.OptionType
			var wantValues []string
			switch {
			case d.Metavar == "":
				wantType = source.OptionBool
			case len(d.Choices()) > 0:
				wantType = source.OptionEnum
				wantValues = d.Choices()
			default:
				wantType = source.OptionString
			}
			if opt.Type != wantType {
				t.Errorf("%s.--%s: report Type=%q, want %q", k.Name, fl.Name, opt.Type, wantType)
			}
			if !slices.Equal(opt.Values, wantValues) {
				t.Errorf("%s.--%s: report Values=%v, want %v", k.Name, fl.Name, opt.Values, wantValues)
			}
			if opt.Default != d.Default {
				t.Errorf("%s.--%s: report Default=%q, want %q", k.Name, fl.Name, opt.Default, d.Default)
			}
		})

		for flagName := range optByFlag {
			if !seenOwn[flagName] {
				t.Errorf("%s: report.Format.Options lists Flag %q, which Kind.Define does not define", k.Name, flagName)
			}
		}

		// Every flag on the full command must be either runnerOwned or in report.Format.Options.
		fullFS.VisitAll(func(fl *pflag.Flag) {
			if !runnerOwned[fl.Name] && !seenOwn[fl.Name] {
				t.Errorf("%s: full flag set has untracked flag --%s", k.Name, fl.Name)
			}
		})
	}

	for extra := range byName {
		t.Errorf("report.Formats() has extra format %q not in importKinds", extra)
	}

	// Verify report.Validate rejects every runner-owned flag (both kebab-case and snake_case, plus work_dir).
	fullPolicy := report.ValidationPolicy{
		AllowLocal:            true,
		AllowAllVersions:      true,
		AllowEndpointOverride: true,
		AllowCredentialRef:    true,
		AllowStaging:          true,
	}
	checkRejected := []string{"work_dir", "work-dir"}
	for flagName := range runnerOwned {
		checkRejected = append(checkRejected, flagName, strings.ReplaceAll(flagName, "-", "_"))
	}
	for _, key := range checkRejected {
		if _, err := report.Validate("s3-inventory", "s3://b/manifest.json", map[string]string{key: "x"}, fullPolicy); err == nil {
			t.Errorf("report.Validate accepted runner-owned option %q", key)
		}
	}
}
