// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	"github.com/varveio/swath/docs"
)

// TestDocsS3checkSamples runs the displayed commands against the fake and
// routes each generated block to its page. Run with UPDATE=1 to write them.
func TestDocsS3checkSamples(t *testing.T) {
	samples := s3checkSamples(t)
	for page, names := range map[string][]string{
		"sources/s3check.md":        {"source-install", "make-buckets", "iam-policy", "run-command", "run-start", "run-progress", "cleanup-left"},
		"reference/s3check.md":      {"report-command", "report-excerpt"},
		"guide/automate-s3check.md": {"expect-command", "ci-command", "compare-command", "expect-mismatch", "actions-job"},
	} {
		path := docs.Path(t, page)
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		got := string(body)
		for _, n := range names {
			sample, ok := samples[n]
			if !ok {
				t.Fatalf("%s: missing producer for %s", page, n)
			}
			delete(samples, n)
			begin, end := "<!-- sample:"+n+":begin -->\n", "<!-- sample:"+n+":end -->"
			head, rest, ok := strings.Cut(got, begin)
			_, tail, ok2 := strings.Cut(rest, end)
			if !ok || !ok2 {
				t.Fatalf("%s has no %q and %q markers", path, strings.TrimSpace(begin), end)
			}
			got = head + begin + sample + end + tail
		}
		if os.Getenv("UPDATE") != "" {
			if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
				t.Fatal(err)
			}
		} else if got != string(body) {
			t.Errorf("%s: a sample differs from the checker: run UPDATE=1 go test ./cmd/swath-s3check -run TestDocsS3checkSamples", page)
		}
	}
	if len(samples) != 0 {
		t.Error("unrouted checker samples:", samples)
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
	policy, err := os.ReadFile("testdata/checker-policy.json")
	if err != nil {
		t.Fatal(err)
	}
	job, err := os.ReadFile("testdata/checker-job.yml.tmpl")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, name)
	bash := "bash"
	if runtime.GOOS == "windows" {
		bin += ".exe"
		// Git for Windows supplies Bash beside its mingw64/libexec/git-core.
		// A PATH lookup for bash.exe can select the WSL launcher instead.
		core, err := exec.Command("git", "--exec-path").Output()
		if err != nil {
			t.Fatalf("locate Git Bash: %v", err)
		}
		bash = filepath.Join(strings.TrimSpace(string(core)), "..", "..", "..", "bin", "bash.exe")
	}
	if out, err := exec.Command("go", "build", "-buildvcs=false", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build checker: %s: %v", out, err)
	}
	t.Chdir(dir)
	c := newCLIOn(t, quirks{minioFolder: true}, map[string]bool{"bkt": false, "vbkt": true})
	t.Setenv("ENDPOINT", c.endpoint)
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	runShell := func(command string, want int) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), bash, "-eu", "-o", "pipefail", "-c", command)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != want || stderr.Len() != 0 {
			t.Fatalf("%s: %v, want exit %d and empty stderr\nstdout: %s\nstderr: %s", command, err, want, out, stderr.String())
		}
		return string(out)
	}
	version := strings.TrimSpace(runShell("./swath-s3check version", 0))
	neutral := func(out string) string {
		return strings.NewReplacer(c.endpoint, "https://s3.example.com", version+":", name+" 0.5.0:",
			programAt(bin), "./swath-s3check", programAt(filepath.ToSlash(bin)), "./swath-s3check",
			"./swath-s3check.exe ", "./swath-s3check ").Replace(
			runStamp.ReplaceAllString(out, "20261130T094512Z-3f9c0a1b2c3d4e5f"))
	}
	block := func(lang string, lines []string) string {
		return "```" + lang + "\n" + strings.Join(lines, "\n") + "\n```\n"
	}
	const command = `./swath-s3check run --endpoint "$ENDPOINT" --region us-east-1 \
  --bucket bkt --versions-bucket vbkt --target "Example Store 4.2"`
	out := runShell(command, 1)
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
	const buckets = `aws --endpoint-url "$ENDPOINT" s3api create-bucket --bucket bkt
aws --endpoint-url "$ENDPOINT" s3api create-bucket --bucket vbkt
aws --endpoint-url "$ENDPOINT" s3api put-bucket-versioning --bucket vbkt \
  --versioning-configuration Status=Enabled`
	samples := map[string]string{
		"source-install": block("sh", []string{"go install github.com/varveio/swath/cmd/swath-s3check@v0.5.0-rc.2"}),
		"make-buckets":   block("sh", []string{buckets}),
		"iam-policy":     block("json", []string{strings.TrimSuffix(string(policy), "\n")}),
		"run-command":    block("sh", []string{command}),
		"run-start":      block("text", strings.Split(strings.TrimSuffix(start, "\n"), "\n")),
		"run-progress":   block("text", shown),
	}

	c.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodDelete && strings.HasSuffix(key, "/b") {
			xmlError(w, 403, "AccessDenied")
			return true
		}
		return false
	})
	out = runShell(`./swath-s3check run --endpoint "$ENDPOINT" --bucket bkt --versions-bucket vbkt --only start-after-exclusive`, 2)
	_, left, _ := strings.Cut(neutral(out), "cleaning up:")
	samples["cleanup-left"] = block("text", strings.Split(strings.TrimSuffix("cleaning up:"+left, "\n"), "\n"))
	c.f.setAnswer(nil)
	_, advice, ok := strings.Cut(out, "finish the cleanup with: ")
	if !ok {
		t.Fatal("missing cleanup command:", out)
	}
	retry, _, _ := strings.Cut(advice, "\n")
	runShell(retry, 0)

	// The baseline comes from the same checks that CI selects. Change one
	// expectation only after the matched run and its offline check.
	const ci = `./swath-s3check run --endpoint "$ENDPOINT" --bucket bkt --versions-bucket vbkt \
  --costly --target "$GITHUB_REPOSITORY@$GITHUB_SHA" \
  --expect s3check.expect --junit s3check.xml --receipt s3check.json`
	// Keep both workflow steps identical to the standalone examples.
	indent := func(command string) string { return strings.ReplaceAll(command, "\n", "\n          ") }
	workflow := strings.NewReplacer("{{BUCKETS}}", indent(buckets), "{{CHECK}}", indent(ci)).Replace(string(job))
	samples["actions-job"] = block("yaml", []string{strings.TrimSuffix(workflow, "\n")})
	t.Setenv("GITHUB_REPOSITORY", "example/store")
	t.Setenv("GITHUB_SHA", "abc123")
	runShell(`./swath-s3check run --endpoint "$ENDPOINT" --bucket bkt --versions-bucket vbkt --costly --receipt baseline.json`, 1)
	const expect = "./swath-s3check expect baseline.json > s3check.expect"
	const compare = "./swath-s3check expect --check s3check.expect s3check.json"
	for _, step := range []struct{ id, command string }{
		{"expect-command", expect}, {"ci-command", ci}, {"compare-command", compare},
	} {
		runShell(step.command, 0)
		samples[step.id] = block("sh", []string{step.command})
	}
	if _, err := os.Stat("s3check.xml"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("s3check.expect", []byte("start-after-in-folder  deviates silent\ndelimiter-paginated    deviates silent\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out = runShell(ci, 1)
	_, against, _ := strings.Cut(neutral(out), "against expectations")
	samples["expect-mismatch"] = block("text", strings.Split(strings.TrimSuffix("against expectations"+against, "\n"), "\n"))

	// Render the full report through the installed command before quoting
	// its opening. TestReportGolden also checks the underlying renderer.
	rc := fakeReceipt(runOnFake(t, quirks{minioFolder: true, ignoreIfNoneMatch: true, bytePrefix: true}, true))
	if err := rc.write("example.json"); err != nil {
		t.Fatal(err)
	}
	const report = "./swath-s3check report example.json > report.md"
	runShell(report, 0)
	body, err := os.ReadFile("report.md")
	if err != nil || string(body) != string(golden) {
		t.Fatalf("report command did not produce testdata/report.golden: %v", err)
	}
	samples["report-command"] = block("sh", []string{report})
	excerpt, _, _ := strings.Cut(string(golden), "<details>")
	samples["report-excerpt"] = "````markdown\n" + strings.TrimSuffix(excerpt, "\n") + "\n````\n"
	return samples
}
