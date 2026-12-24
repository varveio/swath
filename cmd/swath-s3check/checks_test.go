// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
)

// TestConformsOnS3: against a store that does what S3 does, every check
// conforms, nothing is refused, nothing is left, no request leaves the
// run's prefix, and no receipt holds the access key id.
func TestConformsOnS3(t *testing.T) {
	t.Parallel()
	run := runOnFake(t, quirks{}, true)
	for _, res := range run.order {
		if res.Verdict != conforms || len(res.Refused) > 0 {
			t.Errorf("%s: %s %v %s refused %v", res.ID, outcome(res), texts(res), res.Error, res.Refused)
		}
	}
	if len(run.results) != len(catalog(1)) {
		t.Errorf("%d results for %d checks", len(run.results), len(catalog(1)))
	}
	requests := 0
	for _, res := range run.order {
		requests += res.Requests
	}
	if requests != 1986 { // a store that conforms costs the checks no request more
		t.Errorf("the checks sent %d requests, want 1986", requests)
	}
	assertClean(t, run)
}

func assertClean(t *testing.T, run fakeRun) {
	t.Helper()
	if len(run.left) > 0 {
		t.Errorf("cleanup left %v", run.left)
	}
	for name, b := range run.f.buckets {
		if len(b.objs) > 0 {
			t.Errorf("bucket %s holds %d keys after the cleanup", name, len(b.objs))
		}
	}
	for _, p := range run.f.paths {
		if p != "" && !strings.HasPrefix(p, run.root) {
			t.Errorf("a request outside the run's prefix: %q", p)
		}
	}
	b, err := json.Marshal(run.order)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), canary) {
		t.Error("a result holds the access key id")
	}
	assertEvidence(t, run)
}

// assertEvidence: every finding cites at least one of its check's
// exchanges; every one that is not a remark says what it costs a client;
// a deviation of a check whose own rule is not documented names the
// documented rule it breaks, so a report never sets a deviation beside a
// basis that only allows a difference; and no exchange records a header
// beyond the allowlist.
func assertEvidence(t *testing.T, run fakeRun) {
	t.Helper()
	for _, res := range run.order {
		for _, e := range res.Exchanges {
			for name := range e.Headers {
				if !slices.Contains(requestHeaders, name) {
					t.Errorf("%s: the request header %s is recorded", res.ID, name)
				}
			}
			for name := range e.AnswerHeaders {
				if !slices.Contains(responseHeaders, name) {
					t.Errorf("%s: the answer header %s is recorded", res.ID, name)
				}
			}
		}
		for _, f := range res.Findings {
			if len(f.Exchanges) == 0 {
				t.Errorf("%s: %q cites no exchange", res.ID, f.Text)
			}
			for _, i := range f.Exchanges {
				if i < 0 || i >= len(res.Exchanges) {
					t.Errorf("%s: %q cites exchange %d of %d", res.ID, f.Text, i, len(res.Exchanges))
				}
			}
			if f.Severity != remark && f.Impact == "" {
				t.Errorf("%s: %s %q has no impact", res.ID, f.Severity, f.Text)
			}
			if res.Basis != documented && rank(f.Severity) > 0 && f.Rule == "" {
				t.Errorf("%s (%s): the deviation %q names no documented rule", res.ID, res.Basis, f.Text)
			}
		}
	}
}

// TestQuirks: each measured (or plausible) deviation turns exactly the
// checks that measure it away from conforms, with the verdict and severity
// pinned here; every other check still conforms, and the cleanup still
// leaves nothing.
func TestQuirks(t *testing.T) {
	t.Parallel()
	for _, c := range quirkCases() {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			run := runOnFake(t, c.q, true)
			got := map[string]string{}
			for _, res := range run.order {
				if res.Verdict != conforms {
					got[res.ID] = outcome(res)
				}
			}
			if !maps.Equal(got, c.want) {
				var lines []string
				for _, res := range run.order {
					if res.Verdict != conforms {
						lines = append(lines, res.ID+": "+outcome(res)+": "+strings.Join(texts(res), " | ")+res.Error)
					}
				}
				t.Errorf("not conforming:\n  %s", strings.Join(lines, "\n  "))
			}
			assertClean(t, run)
		})
	}
}

type quirkCase struct {
	name string
	q    quirks
	want map[string]string // the checks that do not conform, and how
}

func quirkCases() []quirkCase {
	return []quirkCase{
		{"r2Order", quirks{r2Order: true}, map[string]string{"key-charset": "deviates stop", "order-prefix-key": "deviates stop", "order-unnormalized": "deviates stop", "start-after-byte-order": "deviates stop", "start-after-tokens": "deviates stop", "bounds-special": "deviates stop", "delimiter-spellings": "deviates stop", "delimiter-paginated": "deviates stop", "encoding-roundtrip": "deviates stop", "order-random": "deviates stop"}},
		{"r2NFCPrefix", quirks{r2NFCPrefix: true}, map[string]string{"prefix-raw-bytes": "deviates silent", "delimiter-spellings": "deviates silent"}},
		{"r2FoldNFC", quirks{r2FoldNFC: true}, map[string]string{"order-unnormalized": "deviates silent", "nfd-nfc-distinct": "differs", "prefixes-encoded-order": "deviates silent", "order-random": "deviates silent"}},
		{"r2Dots", quirks{r2Dots: true}, map[string]string{"key-charset": "differs"}},
		{"minioFolder", quirks{minioFolder: true}, map[string]string{"start-after-in-folder": "deviates silent"}},
		{"b2Bound", quirks{b2Bound: true}, map[string]string{"long-key-bounds": "deviates stop"}},
		{"b2Control", quirks{b2Control: true}, map[string]string{"key-charset": "differs"}}, // token-resume: on the keys it stores, U+FFFF among them
		{"b2MarkersFirst", quirks{b2MarkersFirst: true}, map[string]string{"versions-interleave": "differs"}},
		{"b2LatestEachPage", quirks{b2LatestEachPage: true}, map[string]string{"versions-latest": "deviates silent"}},
		{"b2EncodedCPOrder", quirks{b2EncodedCPOrder: true}, map[string]string{"delimiter-spellings": "deviates stop", "prefixes-encoded-order": "deviates stop"}},
		{"b2NoConditional", quirks{b2NoConditional: true}, map[string]string{"conditional-put": "deviates stop"}},
		{"tigrisTextTokens", quirks{tigrisTextTokens: true}, map[string]string{"token-resume": "deviates silent"}},
		{"tokenDecoded", quirks{tokenDecoded: true}, map[string]string{"token-resume": "deviates silent"}},
		{"tokenPlus", quirks{tokenPlus: true}, map[string]string{"token-resume": "deviates silent"}},
		{"tigrisVersionsFirst", quirks{tigrisVersionsFirst: true}, map[string]string{"versions-interleave": "differs"}},
		{"tigrisMaxKeys", quirks{tigrisMaxKeys: true}, map[string]string{"max-keys-cap": "deviates minor"}},
		{"tigrisFolderMarkerEnd", quirks{tigrisFolderMarkerEnd: true}, map[string]string{"delimiter-paginated": "deviates silent"}},
		{"tigrisTextMarkers", quirks{tigrisTextMarkers: true}, map[string]string{"versions-order": "deviates silent", "versions-interleave": "deviates silent", "versions-latest": "deviates silent"}},
		{"r2VersionIDs", quirks{r2VersionIDs: true}, map[string]string{}},
		{"gone400", quirks{gone400: true}, map[string]string{}},
		{"markerNotRolledUp", quirks{markerNotRolledUp: true}, map[string]string{"delimiter-paginated": "deviates stop"}},
		{"selfPrefix", quirks{selfPrefix: true}, map[string]string{"delimiter-spellings": "deviates silent", "prefixes-encoded-order": "deviates silent", "delimiter-paginated": "deviates silent", "token-resume": "deviates silent", "page-shape": "deviates silent"}},
		// An entry at or below the bound is detectable: stop, not silent.
		{"inclusiveStartAfter", quirks{inclusiveStartAfter: true}, map[string]string{"start-after-exclusive": "deviates stop", "start-after-byte-order": "deviates stop", "start-after-in-folder": "deviates stop", "start-after-tokens": "deviates stop", "bounds-special": "deviates stop", "delimiter-start-after": "deviates stop", "long-key-bounds": "deviates stop"}},
		// Legal: pages shorter than max-keys, with a token. Nothing deviates.
		{"shortPages", quirks{shortPages: 2}, map[string]string{}},
		{"foldSlashes", quirks{foldSlashes: true}, map[string]string{"key-charset": "deviates silent", "order-random": "deviates silent"}},
		{"folderHead", quirks{foldSlashes: true, folderHead: true}, map[string]string{"key-charset": "deviates silent", "order-random": "deviates silent"}},
		// A 200 that is not XML is the store's fault, named, not a check error.
		{"rawMarkers", quirks{rawMarkers: true}, map[string]string{"versions-order": "deviates stop", "versions-interleave": "deviates stop", "versions-latest": "deviates stop"}},
		{"truncatedNoToken", quirks{truncatedNoToken: true}, map[string]string{"start-after-tokens": "deviates stop", "delimiter-paginated": "deviates stop", "long-key-bounds": "deviates stop", "token-resume": "deviates stop", "page-shape": "deviates stop", "max-keys-cap": "deviates stop"}},
		{"literalPlus", quirks{literalPlus: true}, map[string]string{"bounds-special": "deviates silent", "prefixes-encoded-order": "deviates silent", "encoding-roundtrip": "deviates silent", "token-resume": "deviates silent"}},
		{"ignoreIfNoneMatch", quirks{ignoreIfNoneMatch: true}, map[string]string{"conditional-put": "deviates silent"}},
		{"refuseInvalidPrefix", quirks{refuseInvalidPrefix: true}, map[string]string{}}, // as AWS, signed
		{"bytePrefix", quirks{bytePrefix: true}, map[string]string{"prefix-invalid-utf8": "differs"}},
		// Measured 2026-11-29, as the published table gives them.
		{"lsBound38", quirks{lsBound38: true}, map[string]string{"start-after-byte-order": "deviates silent", "bounds-special": "deviates silent"}},
		{"lsBound414", quirks{lsBound414: true}, map[string]string{"start-after-byte-order": "deviates silent"}},
		{"boundFolder", quirks{boundFolder: true}, map[string]string{"delimiter-start-after": "deviates stop"}},
		{"rawEchoes", quirks{rawEchoes: true}, map[string]string{"prefix-invalid-utf8": "deviates stop", "token-resume": "deviates stop", "versions-order": "deviates stop", "versions-interleave": "deviates stop", "versions-latest": "deviates stop"}},
		{"ifMatchQuoted412", quirks{ifMatchQuoted412: true}, map[string]string{"conditional-put": "deviates stop"}},
		{"ifMatchMissing412", quirks{ifMatchMissing412: true}, map[string]string{"conditional-put": "deviates stop"}},
		{"ignoreIfMatch", quirks{ignoreIfMatch: true}, map[string]string{"conditional-put": "deviates silent"}},
		{"versionKeysText", quirks{versionKeysText: true}, map[string]string{"versions-order": "deviates silent", "versions-interleave": "deviates silent", "versions-latest": "deviates silent"}},
		{"versionKeysRaw", quirks{versionKeysRaw: true}, map[string]string{"versions-order": "deviates stop", "versions-interleave": "deviates stop", "versions-latest": "deviates stop"}},
		{"utf16Order", quirks{utf16Order: true}, map[string]string{"token-resume": "deviates stop", "order-random": "deviates stop"}},
		{"invalidPrefixEmpty", quirks{invalidPrefixEmpty: true}, map[string]string{"prefix-invalid-utf8": "differs"}},
		{"keys1025", quirks{keys1025: true}, map[string]string{"key-charset": "differs"}},
		{"keysNUL", quirks{keysNUL: true}, map[string]string{"key-charset": "differs"}},
		{"noEncodingEcho", quirks{noEncodingEcho: true}, map[string]string{"key-charset": "deviates silent", "order-prefix-key": "deviates silent", "order-unnormalized": "deviates silent", "prefix-raw-bytes": "deviates silent", "prefix-invalid-utf8": "differs", "nfd-nfc-distinct": "deviates silent", "start-after-exclusive": "deviates silent", "start-after-byte-order": "deviates silent", "start-after-in-folder": "deviates silent", "start-after-tokens": "deviates silent", "bounds-special": "deviates silent", "delimiter-spellings": "deviates silent", "prefixes-encoded-order": "deviates silent", "delimiter-paginated": "deviates silent", "delimiter-start-after": "deviates silent", "long-key-bounds": "deviates silent", "encoding-roundtrip": "deviates silent", "token-resume": "deviates silent", "page-shape": "deviates silent", "metadata": "deviates silent", "max-keys-cap": "deviates silent", "order-random": "deviates silent"}},
	}
}

// TestErrorsAreNotConforms: a store that answers every listing with 500
// fails the preflight; past it, every check that lists is an error, never
// conforms; without the versioned bucket the versions checks are skipped.
func TestErrorsAreNotConforms(t *testing.T) {
	t.Parallel()
	run := runOnFake(t, quirks{}, false)
	for _, res := range run.order {
		if want := map[bool]verdict{true: skipped, false: conforms}[strings.HasPrefix(res.ID, "versions-")]; res.Verdict != want {
			t.Errorf("%s: %s, want %s", res.ID, res.Verdict, want)
		}
	}
	run = runOnFake(t, quirks{}, true, func(f *fake) { f.q.fail500 = true })
	for _, res := range run.order {
		want := failed // every check that lists can only fail
		if res.ID == "conditional-put" {
			want = conforms // it does not list
		}
		if res.Verdict != want {
			t.Errorf("%s on a store that answers every listing with 500: %s %v, want %s", res.ID, outcome(res), texts(res), want)
		}
	}
	// Every key is deleted; the cleanup cannot then list the run's prefix
	// to show nothing is left, and says so for each bucket.
	if len(run.left) != 2 || !strings.Contains(strings.Join(run.left, "\n"), "to show nothing is left: listing its versions: 500") {
		t.Errorf("cleanup left %v, want the unlisted prefix of each bucket", run.left)
	}
	run.left = nil
	assertClean(t, run)
}

// TestErrorBodyIsNotAPage: a listing answered 200 with an <Error> body is
// an error, not an empty, final page.
func TestErrorBodyIsNotAPage(t *testing.T) {
	t.Parallel()
	run := runOnFake(t, quirks{}, false, func(f *fake) { f.q.error200 = true })
	for _, res := range run.order {
		want := failed
		switch {
		case res.ID == "conditional-put":
			continue // it does not list
		case strings.HasPrefix(res.ID, "versions-"):
			want = skipped // no versions bucket in this run
		}
		if res.Verdict != want {
			t.Errorf("%s on listings answered 200 <Error>: %s %v, want %s", res.ID, outcome(res), texts(res), want)
		}
	}
}

// TestCatalogDocs: each check whose basis is documented names the AWS
// page that states its rule, and no other check names one; list gives a
// line a check, its id, group and basis, and what a run needs for it.
func TestCatalogDocs(t *testing.T) {
	var out strings.Builder
	printCatalog(&out, catalog(1))
	lines := strings.Split(out.String(), "\n")[1:]
	for i, c := range catalog(1) {
		switch {
		case c.basis == documented && !strings.HasPrefix(c.doc, "https://docs.aws.amazon.com/"):
			t.Errorf("%s: documented, and its doc is %q", c.id, c.doc)
		case c.basis != documented && c.doc != "":
			t.Errorf("%s: %s, with a doc %q", c.id, c.basis, c.doc)
		}
		needs := map[bool]string{true: "--versions-bucket", false: map[bool]string{true: "--costly", false: "-"}[c.costly]}[c.versions]
		if f := strings.Fields(lines[i]); len(f) < 5 || f[0] != c.id || f[1] != string(c.group) || f[2] != string(c.basis) || f[3] != needs {
			t.Errorf("list: %q, want %s, %s, %s, %s", lines[i], c.id, c.group, c.basis, needs)
		}
	}
}
