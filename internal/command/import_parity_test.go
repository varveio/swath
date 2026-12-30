// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/report"
	"github.com/varveio/swath/source"
	_ "github.com/varveio/swath/source/all"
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
		"work-dir":                    true,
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
			flagName := opt.Flag()
			if _, dup := optByFlag[flagName]; dup {
				t.Errorf("%s: duplicate option Flag %q", k.Name, flagName)
			}
			optByFlag[flagName] = opt
		}

		seenOwn := map[string]bool{}
		ownFS.VisitAll(func(fl *pflag.Flag) {
			seenOwn[fl.Name] = true
			// --no-x is option x given as false, which --x=false is too.
			if on, no := strings.CutPrefix(fl.Name, "no-"); no && ownFS.Lookup(on) != nil {
				if opt, ok := optByFlag[on]; !ok || opt.Type != source.OptionBool {
					t.Errorf("%s: --%s has no switch %s in report.Format.Options", k.Name, fl.Name, on)
				}
				return
			}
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

	// Verify report.Validate rejects every runner-owned flag (both kebab-case and snake_case).
	fullPolicy := report.ValidationPolicy{
		AllowLocal:            true,
		AllowAllVersions:      true,
		AllowEndpointOverride: true,
		AllowCredentialRef:    true,
		AllowStaging:          true,
	}
	var checkRejected []string
	for flagName := range runnerOwned {
		checkRejected = append(checkRejected, flagName, strings.ReplaceAll(flagName, "-", "_"))
	}
	for _, key := range checkRejected {
		if _, err := report.Validate("s3-inventory", "s3://b/manifest.json", map[string]string{key: "x"}, fullPolicy); err == nil {
			t.Errorf("report.Validate accepted runner-owned option %q", key)
		}
	}

	// Verify listing's source_uri refuses every scheme Swath lists directly
	// (matching both registry.Factories() and source.Protocols() + aliases).
	seenSchemes := map[string]bool{}
	for _, f := range registry.Factories() {
		if f.Scheme != "" {
			seenSchemes[f.Scheme] = true
		}
	}
	for _, p := range source.Protocols() {
		seenSchemes[p.Scheme] = true
		for _, a := range p.Aliases {
			seenSchemes[a.Scheme] = true
		}
	}
	for scheme := range seenSchemes {
		var oe *report.OptionError
		_, err := report.Validate("listing", "/tmp/list.parquet", map[string]string{"source_uri": scheme + "://example/path"}, fullPolicy)
		if !errors.As(err, &oe) || oe.Option != "source_uri" {
			t.Errorf("report.Validate accepted swath-listed scheme %q in listing source_uri (err=%v)", scheme, err)
		}
	}
}

// TestImportOptionsClassedAsAListings: an option that says how a store is
// reached has the class and marks package source gives the listing option of
// the same meaning, so that one policy means the same for a listing and an
// import.
func TestImportOptionsClassedAsAListings(t *testing.T) {
	listing := map[string]source.Option{}
	for _, p := range source.Protocols() {
		for _, o := range p.Options {
			listing[p.Name+" "+o.Name] = o
		}
	}
	checked := 0
	for _, f := range report.Formats() {
		for _, o := range f.Options {
			name := f.TargetProtocol + " " + strings.TrimPrefix(o.Name, f.TargetProtocol+"_")
			l, ok := listing[name]
			if !ok || o.EnablesVersions {
				continue
			}
			checked++
			if o.Class != l.Class || o.Destination != l.Destination || o.Costs != l.Costs || o.Type != l.Type {
				t.Errorf("%s %s: %s %s destination=%v costs=%v, but %q is %s %s destination=%v costs=%v", f.Name, o.Name, o.Type, o.Class, o.Destination, o.Costs,
					name, l.Type, l.Class, l.Destination, l.Costs)
			}
		}
	}
	if checked < 18 {
		t.Errorf("only %d options compared", checked)
	}
}

// TestImportFlagsAreLists: a flag swath list and a kind of swath import both
// have is one flag: the same spellings, value, default and help, but for what
// a command says for itself of the few here.
func TestImportFlagsAreLists(t *testing.T) {
	type said struct{ usage, long bool }
	own := map[string]said{
		"output":       {true, true}, // list writes text too
		"workers":      {true, true}, // listing requests, or CPUs
		"report":       {false, true},
		"all-versions": {true, true}, // what a version is in the one format
		"seed-from":    {true, true}, // key ranges to list, or to sort
	}
	list := pflag.NewFlagSet("list", pflag.ContinueOnError)
	registerFlags(list, &options{}, false)
	shared := map[string]bool{}
	for _, k := range importKinds {
		f := pflag.NewFlagSet(k.Name, pflag.ContinueOnError)
		var tm termOptions
		kindFlags(f, &importer.Common{}, k)
		tm.registerGlobal(f)
		f.VisitAll(func(fl *pflag.Flag) {
			l := list.Lookup(fl.Name)
			if l == nil {
				return
			}
			shared[fl.Name] = true
			a, b := cli.Described(l), cli.Described(fl)
			if a.Short != b.Short || a.Metavar != b.Metavar || a.Default != b.Default || a.Shown != b.Shown || !slices.Equal(a.Familiar, b.Familiar) || l.Value.Type() != fl.Value.Type() {
				t.Errorf("%s --%s: %+v, but swath list's is %+v", k.Name, fl.Name, b, a)
			}
			if strings.Contains(b.Long, "resumed listing") {
				t.Errorf("%s --%s speaks of a resume, which no import has: %q", k.Name, fl.Name, b.Long)
			}
			if o := own[fl.Name]; !o.usage && a.Usage != b.Usage || !o.long && a.Long != b.Long && !(strings.HasPrefix(a.Long, b.Long+" ") && strings.Contains(a.Long[len(b.Long):], "resume")) {
				t.Errorf("%s --%s says %q, %q, but swath list's says %q, %q", k.Name, fl.Name, b.Usage, b.Long, a.Usage, a.Long)
			}
		})
	}
	for name := range own {
		if !shared[name] {
			t.Errorf("--%s is not a flag of both", name)
		}
	}
	for _, name := range []string{"ca-bundle", "endpoint-url", "anonymous", "s3-credentials-file", "no-s3-fips", "no-s3-dualstack", "gcs-billing-project", "output-s3-region", "part-size"} {
		if !shared[name] {
			t.Errorf("--%s is not a flag of both", name)
		}
	}
}

type stubHTTPStatusError struct {
	code int
	msg  string
}

func (e stubHTTPStatusError) Error() string       { return e.msg }
func (e stubHTTPStatusError) HTTPStatusCode() int { return e.code }

func TestImportReasonClassification(t *testing.T) {
	// CredentialError wrapping fs.ErrNotExist (e.g. missing gcs_credentials_file)
	// must classify as ReasonSourceDenied, never ReasonSourceNotFound.
	credMissing := importer.WrapSource(&objhttp.CredentialError{
		Source: "credentials_file",
		Err:    fmt.Errorf("open /no/such/creds.json: %w", fs.ErrNotExist),
	})
	if got := importReason(credMissing); got != ReasonSourceDenied {
		t.Errorf("importReason(CredentialError+ErrNotExist) = %q, want %q", got, ReasonSourceDenied)
	}

	// Unwrapped config/CA-bundle fs.ErrNotExist must NOT classify as ReasonSourceNotFound.
	if got := importReason(fmt.Errorf("S3 configuration: %w", fs.ErrNotExist)); got != "" {
		t.Errorf("importReason(config ErrNotExist) = %q, want empty", got)
	}

	// SourceError wrapping HTTP 403 AccessDenied must classify as ReasonSourceDenied.
	http403 := importer.WrapSource(stubHTTPStatusError{code: http.StatusForbidden, msg: "403 AccessDenied"})
	if got := importReason(http403); got != ReasonSourceDenied {
		t.Errorf("importReason(SourceError+HTTP403) = %q, want %q", got, ReasonSourceDenied)
	}

	// SourceError wrapping fs.ErrNotExist (e.g. NoSuchBucket) classifies as ReasonSourceNotFound.
	notFound := importer.WrapSource(fmt.Errorf("NoSuchBucket: %w", fs.ErrNotExist))
	if got := importReason(notFound); got != ReasonSourceNotFound {
		t.Errorf("importReason(SourceError+ErrNotExist) = %q, want %q", got, ReasonSourceNotFound)
	}
}
