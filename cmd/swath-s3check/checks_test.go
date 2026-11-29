// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

var nowForTest = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

// canary is the access key id the tests sign with: it must never reach a
// receipt.
const canary = "AKIACANARY0000000000"

// fakeRun is the whole catalog (the costly checks too) run against a
// fake with quirks q, and the fake after the cleanup.
type fakeRun struct {
	results map[string]*result
	order   []*result
	left    []string
	f       *fake
	root    string
}

// runOnFake runs the catalog against a fake with quirks q; each hook
// runs on the fake after the preflight.
func runOnFake(t *testing.T, q quirks, versions bool, hooks ...func(*fake)) fakeRun {
	t.Helper()
	f := newFake(q, map[string]bool{"bkt": false, "vbkt": true})
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	creds := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: canary, SecretAccessKey: "secret"}, nil
	})
	signer := v4.NewSigner(func(s *v4.SignerOptions) { s.DisableURIPathEscaping = true })
	mk := func(name, bucket string) *store {
		return &store{name: name, http: httpClient(5 * time.Second), signer: signer, creds: creds, endpoint: u, region: "us-east-1", bucket: bucket}
	}
	stores := map[string]*store{"bucket": mk("bucket", "bkt")}
	if versions {
		stores["versions"] = mk("versions", "vbkt")
	}
	jpath := filepath.Join(t.TempDir(), "run.journal")
	j, err := createJournal(jpath, stores["bucket"], stores["versions"])
	if err != nil {
		t.Fatal(err)
	}
	root, _ := runRoot("swath-s3check/", nowForTest, 0xbeef)
	r := &runner{bucket: stores["bucket"], vers: stores["versions"], root: root, j: j, scrub: scrubber(idsOf(canary), nil), timeout: 5 * time.Second}
	ctx := context.Background()
	if err := r.preflight(ctx); err != nil {
		t.Fatal(err)
	}
	for _, h := range hooks {
		f.mu.Lock()
		h(f)
		f.mu.Unlock()
	}
	results := r.run(ctx, catalog(1))
	j.close()
	es, err := readJournal(jpath)
	if err != nil {
		t.Fatal(err)
	}
	run := fakeRun{results: map[string]*result{}, order: results, left: cleanup(ctx, stores, es), f: f, root: root}
	for _, res := range results {
		run.results[res.ID] = res
	}
	return run
}

// outcome is a result's verdict and, for a deviation, its severity.
func outcome(r *result) string {
	if r.Verdict == deviates {
		return string(r.Verdict) + " " + string(r.Severity)
	}
	return string(r.Verdict)
}

// TestConformsOnS3: against a store that does what S3 does, every check
// conforms, nothing is refused, nothing is left, no request leaves the
// run's prefix, and no receipt holds the access key id.
func TestConformsOnS3(t *testing.T) {
	run := runOnFake(t, quirks{}, true)
	for _, res := range run.order {
		if res.Verdict != conforms || len(res.Refused) > 0 {
			t.Errorf("%s: %s %v %s refused %v", res.ID, outcome(res), res.Findings, res.Error, res.Refused)
		}
	}
	if len(run.results) != len(catalog(1)) {
		t.Errorf("%d results for %d checks", len(run.results), len(catalog(1)))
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
	if len(run.f.uploads) > 0 {
		t.Errorf("%d uploads left", len(run.f.uploads))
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
}

// TestQuirks: each measured (or plausible) deviation turns exactly the
// checks that measure it away from conforms, with the verdict and severity
// pinned here; every other check still conforms, and the cleanup still
// leaves nothing.
func TestQuirks(t *testing.T) {
	for _, c := range quirkCases() {
		t.Run(c.name, func(t *testing.T) {
			run := runOnFake(t, c.q, true)
			got := map[string]string{}
			for _, res := range run.order {
				if res.Verdict != conforms {
					got[res.ID] = outcome(res)
				}
			}
			if !mapsEqual(got, c.want) {
				var lines []string
				for _, res := range run.order {
					if res.Verdict != conforms {
						lines = append(lines, res.ID+": "+outcome(res)+": "+strings.Join(res.Findings, " | ")+res.Error)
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
		{"r2FoldNFC", quirks{r2FoldNFC: true}, map[string]string{"order-unnormalized": "deviates silent", "nfd-nfc-distinct": "deviates silent", "prefixes-encoded-order": "deviates silent", "order-random": "deviates silent"}},
		{"r2Dots", quirks{r2Dots: true}, map[string]string{"key-charset": "differs"}},
		{"minioFolder", quirks{minioFolder: true}, map[string]string{"start-after-in-folder": "deviates silent"}},
		{"b2Bound", quirks{b2Bound: true}, map[string]string{"long-key-bounds": "deviates stop"}},
		{"b2Control", quirks{b2Control: true}, map[string]string{"key-charset": "differs"}}, // token-resume: on the keys it stores, U+FFFF among them
		{"b2MarkersFirst", quirks{b2MarkersFirst: true}, map[string]string{"versions-interleave": "differs"}},
		{"b2LatestEachPage", quirks{b2LatestEachPage: true}, map[string]string{"versions-latest": "deviates silent"}},
		{"b2EncodedCPOrder", quirks{b2EncodedCPOrder: true}, map[string]string{"delimiter-spellings": "deviates stop", "prefixes-encoded-order": "deviates stop"}},
		{"b2NoConditional", quirks{b2NoConditional: true}, map[string]string{"conditional-put": "deviates stop"}},
		{"completionOrder", quirks{completionOrder: true}, map[string]string{"overwrite-order": "differs"}},
		{"tigrisTextTokens", quirks{tigrisTextTokens: true}, map[string]string{"token-resume": "deviates silent"}},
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
		// A 200 that is not XML is the store's fault, named, not a check error.
		{"rawMarkers", quirks{rawMarkers: true}, map[string]string{"versions-order": "deviates stop", "versions-interleave": "deviates stop", "versions-latest": "deviates stop"}},
		{"truncatedNoToken", quirks{truncatedNoToken: true}, map[string]string{"start-after-tokens": "deviates stop", "delimiter-paginated": "deviates stop", "long-key-bounds": "deviates stop", "token-resume": "deviates stop", "page-shape": "deviates stop", "max-keys-cap": "deviates stop"}},
		{"literalPlus", quirks{literalPlus: true}, map[string]string{"bounds-special": "deviates silent", "prefixes-encoded-order": "deviates silent", "encoding-roundtrip": "deviates silent"}},
		{"ignoreIfNoneMatch", quirks{ignoreIfNoneMatch: true}, map[string]string{"conditional-put": "deviates silent"}},
		{"refuseInvalidPrefix", quirks{refuseInvalidPrefix: true}, map[string]string{}}, // as AWS, signed
		{"bytePrefix", quirks{bytePrefix: true}, map[string]string{"prefix-invalid-utf8": "differs"}},
		{"noEncodingEcho", quirks{noEncodingEcho: true}, map[string]string{"key-charset": "deviates silent", "order-prefix-key": "deviates silent", "order-unnormalized": "deviates silent", "prefix-raw-bytes": "deviates silent", "prefix-invalid-utf8": "differs", "nfd-nfc-distinct": "deviates silent", "start-after-exclusive": "deviates silent", "start-after-byte-order": "deviates silent", "start-after-in-folder": "deviates silent", "start-after-tokens": "deviates silent", "bounds-special": "deviates silent", "delimiter-spellings": "deviates silent", "prefixes-encoded-order": "deviates silent", "delimiter-paginated": "deviates silent", "delimiter-start-after": "deviates silent", "long-key-bounds": "deviates silent", "encoding-roundtrip": "deviates silent", "token-resume": "deviates silent", "page-shape": "deviates silent", "metadata": "deviates silent", "max-keys-cap": "deviates silent", "order-random": "deviates silent"}},
	}
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// TestErrorsAreNotConforms: a store that answers every listing with 500
// fails the preflight; past it, every check that lists is an error, never
// conforms; without the versioned bucket the versions checks are skipped.
func TestErrorsAreNotConforms(t *testing.T) {
	run := runOnFake(t, quirks{}, false)
	for _, res := range run.order {
		if want := map[bool]verdict{true: skipped, false: conforms}[strings.HasPrefix(res.ID, "versions-")]; res.Verdict != want {
			t.Errorf("%s: %s, want %s", res.ID, res.Verdict, want)
		}
	}
	run = runOnFake(t, quirks{}, true, func(f *fake) { f.q.fail500 = true })
	for _, res := range run.order {
		want := failed // every check that lists can only fail
		if slices.Contains([]string{"conditional-put", "overwrite-order"}, res.ID) {
			want = conforms // they do not list
		}
		if res.Verdict != want {
			t.Errorf("%s on a store that answers every listing with 500: %s %v, want %s", res.ID, outcome(res), res.Findings, want)
		}
	}
	assertClean(t, run)
}

// TestErrorBodyIsNotAPage: a listing answered 200 with an <Error> body is
// an error, not an empty, final page.
func TestErrorBodyIsNotAPage(t *testing.T) {
	run := runOnFake(t, quirks{}, false, func(f *fake) { f.q.error200 = true })
	for _, res := range run.order {
		want := failed
		switch {
		case slices.Contains([]string{"conditional-put", "overwrite-order"}, res.ID):
			continue // they do not list
		case strings.HasPrefix(res.ID, "versions-"):
			want = skipped // no versions bucket in this run
		}
		if res.Verdict != want {
			t.Errorf("%s on listings answered 200 <Error>: %s %v, want %s", res.ID, outcome(res), res.Findings, want)
		}
	}
}
