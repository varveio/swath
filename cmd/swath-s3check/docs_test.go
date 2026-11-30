// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/varveio/swath/docs"
)

// TestDocsS3checkSamples: the samples of output in the page for
// implementers are what the command prints, from runs against the fake
// (the endpoint, the program, the build and the run's prefix made
// neutral) and from the golden report. Run with UPDATE=1 to write them.
func TestDocsS3checkSamples(t *testing.T) {
	path := docs.Path(t, "sources/s3check.md")
	page, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	got := string(page)
	for name, sample := range s3checkSamples(t) {
		begin, end := "<!-- sample:"+name+":begin -->\n", "<!-- sample:"+name+":end -->"
		head, rest, ok := strings.Cut(got, begin)
		_, tail, ok2 := strings.Cut(rest, end)
		if !ok || !ok2 {
			t.Fatalf("%s has no %q and %q markers", path, strings.TrimSpace(begin), end)
		}
		got = head + begin + sample + end + tail
	}
	switch {
	case os.Getenv("UPDATE") != "":
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
	case got != string(page):
		t.Errorf("%s: a sample of output is not what the command prints: run UPDATE=1 go test ./cmd/swath-s3check -run TestDocsS3checkSamples", path)
	}
}

// runStamp is a run's prefix's stamp and random bits.
var runStamp = regexp.MustCompile(`\d{8}T\d{6}Z-[0-9a-f]{16}`)

// s3checkSamples are the page's samples by name, each a fenced block.
func s3checkSamples(t *testing.T) map[string]string {
	golden, err := os.ReadFile("testdata/report.golden")
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir()) // the journals and receipts go here, by their default names
	c := newCLIOn(t, quirks{minioFolder: true}, map[string]bool{"bkt": false, "vbkt": true})
	neutral := func(out string) string {
		return strings.NewReplacer(c.endpoint, "https://s3.example.com", program(), "./swath-s3check",
			name+" "+buildVersion()+":", name+" 0.5.0:").Replace(runStamp.ReplaceAllString(out, "20261130T094512Z-3f9c0a1b2c3d4e5f"))
	}
	block := func(lang string, lines []string) string {
		return "```" + lang + "\n" + strings.Join(lines, "\n") + "\n```\n"
	}
	store := []string{"--endpoint", c.endpoint, "--bucket", "bkt", "--versions-bucket", "vbkt"}

	_, out := c.exec(append([]string{"run", "--target", "Example Store 4.2"}, store...)...)
	start, progress, _ := strings.Cut(neutral(out), "planting fixtures")
	lines := strings.Split(strings.TrimSuffix("planting fixtures"+progress, "\n"), "\n")
	last := 0 // the last check's line
	for i, l := range lines {
		if strings.HasPrefix(l, "[") {
			last = i
		}
	}
	var shown []string // the first checks' lines, those that deviate, the last's, and what follows
	for i, l := range lines {
		switch {
		case !strings.HasPrefix(l, "[") || i <= 4 || i == last || strings.Contains(l, "deviates"):
			shown = append(shown, l)
		case shown[len(shown)-1] != "…":
			shown = append(shown, "…")
		}
	}
	samples := map[string]string{
		"run-start":    block("text", strings.Split(strings.TrimSuffix(start, "\n"), "\n")),
		"run-progress": block("text", shown),
	}

	c.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodDelete && strings.HasSuffix(key, "/b") {
			xmlError(w, 403, "AccessDenied")
			return true
		}
		return false
	})
	_, out = c.exec(append([]string{"run", "--only", "start-after-exclusive"}, store...)...)
	_, left, _ := strings.Cut(neutral(out), "cleaning up:")
	samples["cleanup-left"] = block("text", strings.Split(strings.TrimSuffix("cleaning up:"+left, "\n"), "\n"))
	c.f.setAnswer(nil)

	if err := os.WriteFile("s3check.expect", []byte("start-after-in-folder  deviates silent\ndelimiter-paginated    deviates silent\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, out = c.exec(append([]string{"run", "--only", "start-after-in-folder,delimiter-paginated", "--expect", "s3check.expect"}, store...)...)
	_, against, _ := strings.Cut(neutral(out), "against expectations")
	samples["expect-mismatch"] = block("text", strings.Split(strings.TrimSuffix("against expectations"+against, "\n"), "\n"))

	excerpt, _, _ := strings.Cut(string(golden), "<details>")
	samples["report-excerpt"] = "````markdown\n" + strings.TrimSuffix(excerpt, "\n") + "\n````\n"
	return samples
}
