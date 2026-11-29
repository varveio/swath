// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/base64"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// lastModified is the fake's clock in a listing body: the one part of a
// run against it that changes from one run to the next.
var lastModified = regexp.MustCompile(`<LastModified>[^<]*</LastModified>`)

// TestReportGolden: -report renders a receipt, here of a run against a
// fake with a measured deviation (MinIO's start-after inside a folder), a
// missing feature (B2's 501 to conditional writes) and a difference (a
// prefix that is not UTF-8 matched as bytes), as testdata's golden
// Markdown. It reads nothing but the receipt: no endpoint, no
// credentials, and leaves out where each check was seen before. Run with
// UPDATE=1 to rewrite it.
func TestReportGolden(t *testing.T) {
	const golden = "testdata/report.golden"
	run := runOnFake(t, quirks{minioFolder: true, b2NoConditional: true, bytePrefix: true}, true)
	rc := &receipt{Tool: "swath-s3check", Version: "v0.5.0 0123456789abcdef", Started: nowForTest,
		Endpoint: "https://s3.ACCOUNT.example.com", Region: "us-east-1", Bucket: "bkt", Versions: "vbkt",
		Prefix: run.root, Results: run.order}
	rc.tally()
	for _, res := range rc.Results {
		for i, e := range res.Exchanges {
			res.Exchanges[i].Body = lastModified.ReplaceAllString(e.Body, "<LastModified>2026-11-29T12:00:00.000Z</LastModified>")
		}
	}
	path := filepath.Join(t.TempDir(), "run.json")
	if err := rc.write(path); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if code := (&options{report: path}).main(&out, io.Discard); code != 0 {
		t.Fatalf("-report exits %d", code)
	}
	got := out.String()
	if strings.Contains(got, canary) {
		t.Error("the report holds the access key id")
	}
	// The report goes to one provider: where other stores were seen to
	// differ is not in it.
	for _, res := range rc.Results {
		if res.Seen != "" && res.Seen != "-" && strings.Contains(got, res.Seen) {
			t.Errorf("the report names where %s was seen before: %q", res.ID, res.Seen)
		}
	}
	if os.Getenv("UPDATE") != "" {
		if err := os.WriteFile(golden, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != got {
		t.Fatalf("the report changed: run UPDATE=1 go test ./cmd/swath-s3check -run TestReportGolden\ngot:\n%s", got)
	}
}

// TestReportText: what a store sent cannot break the report's Markdown or
// reach the reader's terminal: control characters are escaped, markup
// characters in prose are literal, a fence outlasts the backticks it
// holds, and only a plain URL becomes a link.
func TestReportText(t *testing.T) {
	if got, want := mdText("a|b *c* <d>\x01"), `a\|b \*c\* \<d\>\x01`; got != want {
		t.Errorf("mdText: %q, want %q", got, want)
	}
	if got, want := code("a`b"), "`` a`b ``"; got != want {
		t.Errorf("code: %q, want %q", got, want)
	}
	if got := fenced([]string{"x ```` y"}); !strings.HasPrefix(got, "`````\n") {
		t.Errorf("fenced: %q", got)
	}
	if got, want := link(docListV2), "<"+docListV2+">"; got != want {
		t.Errorf("link: %q, want %q", got, want)
	}
	if got, want := link("https://x/> [y](z)"), `https://x/\> \[y\](z)`; got != want {
		t.Errorf("link: %q, want %q", got, want)
	}
	lines := exchangeLines([]exchange{{Method: "PUT", Key: "a", Status: 200}, {Method: "PUT", Key: "b", Status: 200},
		{Method: "GET", Query: "list-type=2", Status: 200, Body: "<K>\x1f\n</K>"},
		{Method: "GET", Status: 200, Body: base64.StdEncoding.EncodeToString([]byte("<P>\xc3</P>")), Base64: true}})
	want := []string{"2 x PUT /a ... /b -> 200", `GET /?list-type=2 -> 200: <K>\x1f\x0a</K>`, `GET / -> 200, not UTF-8: <P>\xc3</P>`}
	if strings.Join(lines, "\n") != strings.Join(want, "\n") {
		t.Errorf("exchangeLines: %q, want %q", lines, want)
	}
}

// TestReportRefusesWhatIsNotAReceipt: a file that is not a receipt is an
// error (exit 2), not an empty report.
func TestReportRefusesWhatIsNotAReceipt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.json")
	if err := os.WriteFile(path, []byte(`{"tool":"x"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if code := (&options{report: path}).main(&out, io.Discard); code != 2 || out.Len() > 0 {
		t.Errorf("exit %d, output %q", code, out.String())
	}
}
