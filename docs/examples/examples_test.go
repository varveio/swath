// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package examples runs the displayed Markdown in the docs tier. The fast
// link and page-budget job never builds the CLI.
package examples

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/docs"
	"github.com/varveio/swath/docs/internal/manual"
)

type exampleCase struct {
	ID string `json:"id"`
	// Digest selects an existing unmarked fence until the writer can mark it.
	Digest         string `json:"digest,omitempty"`
	Fixture        string `json:"fixture,omitempty"`
	Shell          string `json:"shell,omitempty"`
	Exit           int    `json:"exit,omitempty"`
	Stdout, Stderr string
	Exists         string `json:"exists,omitempty"`
	From, Stream   string
	Evidence       string   `json:"evidence,omitempty"`
	Example        string   `json:"example,omitempty"`
	Carry          []string `json:"carry,omitempty"`
	Bindings       []binding
	TTY            []int `json:"tty,omitempty"`
}

type fixtureFile struct {
	Cases []exampleCase `json:"cases"`
	// One fingerprint per occurrence, scoped to this page. Changing the
	// language or a single displayed byte requires a real case.
	Legacy []string `json:"legacy"`
}

func readJSON(t *testing.T, path string, v any) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	if err := d.Decode(new(any)); err != io.EOF {
		t.Fatalf("%s: trailing data", path)
	}
}

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func binary(t *testing.T, repo string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "swath")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-o", bin, "./cmd/swath")
	cmd.Dir = repo
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build swath: %v\n%s", err, out)
	}
	return bin
}

func TestDocsExamples(t *testing.T) {
	root := docs.Path(t, ".")
	repo := filepath.Dir(root)
	pages, err := manual.Pages(root)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{"../README.md"}
	for _, p := range pages {
		if p.Published {
			names = append(names, p.Path)
		}
	}
	bin := binary(t, repo)
	type counts struct{ discovered, run, evidence, generated, outputs, legacy int }
	var total counts
	entered := 0
	seenFiles := map[string]bool{}
	run := func(name, bodyPath, casePath string) {
		seenFiles[filepath.Clean(casePath)] = true
		t.Run(name, func(t *testing.T) {
			entered++
			body := read(t, bodyPath)
			lines := strings.Split(strings.ReplaceAll(body, "\r\n", "\n"), "\n")
			_, fences, err := manual.Markdown(body)
			if err != nil {
				t.Fatal(err)
			}
			var ff fixtureFile
			if _, err := os.Stat(casePath); !os.IsNotExist(err) {
				readJSON(t, casePath, &ff)
			}
			var c counts
			c.discovered = len(fences)
			// Bind a separate displayed output fence to its command before running it.
			cases := map[string]*exampleCase{}
			legacy := map[string]int{}
			for _, key := range ff.Legacy {
				legacy[key]++
			}
			for i := range ff.Cases {
				ex := &ff.Cases[i]
				if ex.ID == "" || cases[ex.ID] != nil {
					t.Fatalf("empty or duplicate case ID %q", ex.ID)
				}
				modes := 0
				for _, selector := range []string{ex.Fixture, ex.From, ex.Example, ex.Evidence} {
					if selector != "" {
						modes++
					}
				}
				if modes != 1 {
					t.Fatalf("%s: choose one fixture, output producer, Go example or evidence record", ex.ID)
				}
				if ex.Fixture == "" && (ex.Exit != 0 || ex.Stdout != "" || ex.Stderr != "" || ex.Exists != "" || ex.Shell != "" || len(ex.Bindings) > 0 || len(ex.TTY) > 0 || len(ex.Carry) > 0) {
					t.Fatalf("%s: execution expectations need an executed fence", ex.ID)
				}
				cases[ex.ID] = ex
			}
			ids := make([]string, len(fences))
			for i, f := range fences {
				id := f.Marker
				if id == "" && generatedFence(name, lines, f) {
					c.generated++
					continue
				}
				digest := fmt.Sprintf("%s:%x", f.Lang, sha256.Sum256([]byte(f.Body)))
				if id == "" {
					for j := range ff.Cases {
						ex := &ff.Cases[j]
						if ex.Digest == digest {
							id = ex.ID
							break
						}
					}
				}
				if id == "" && legacy[digest] > 0 {
					legacy[digest]--
					c.legacy++
					continue
				}
				ex := cases[id]
				if ex == nil {
					t.Fatalf("line %d: unclassified %q fence (marker %q)", f.Line, f.Lang, id)
				}
				if slices.Contains(ids[:i], id) {
					t.Fatalf("line %d: duplicate fence %q", f.Line, id)
				}
				ids[i] = id
				if ex.From != "" {
					producer := cases[ex.From]
					if producer == nil || producer.Fixture == "" || !slices.Contains(ids[:i], ex.From) {
						t.Fatalf("%s: missing earlier producer %q", id, ex.From)
					}
					switch ex.Stream {
					case "stdout":
						if producer.Stdout != "" {
							t.Fatalf("%s: duplicate expected stdout for %s", id, ex.From)
						}
						producer.Stdout = f.Body
					case "stderr":
						if producer.Stderr != "" {
							t.Fatalf("%s: duplicate expected stderr for %s", id, ex.From)
						}
						producer.Stderr = f.Body
					default:
						t.Fatalf("%s: unknown stream %q", id, ex.Stream)
					}
				}
			}
			for key, n := range legacy {
				if n != 0 {
					t.Fatalf("remove %d stale legacy fence(s) %s", n, key)
				}
			}
			for key := range cases {
				if !slices.Contains(ids, key) {
					t.Fatalf("missing displayed step %s", key)
				}
			}
			var values map[string]string
			var dir string
			for i, id := range ids {
				if id == "" {
					continue
				}
				f, ex := fences[i], *cases[id]
				switch {
				case ex.From != "":
					c.outputs++
				case ex.Evidence != "":
					checkEvidence(t, repo, f, ex)
					c.evidence++
				case ex.Example != "":
					checkGoExample(t, repo, f, ex)
					c.run++
				default:
					switch ex.Fixture {
					case "empty", "media":
						dir = newFixture(t, ex.Fixture)
						values = map[string]string{}
					case "continue":
						if dir == "" {
							t.Fatalf("%s: continue before fixture", id)
						}
					default:
						t.Fatalf("%s: missing or unknown fixture %q", id, ex.Fixture)
					}
					execute(t, bin, dir, f, ex, values)
					c.run++
				}
			}
			total.discovered += c.discovered
			total.generated += c.generated
			total.run += c.run
			total.evidence += c.evidence
			total.outputs += c.outputs
			total.legacy += c.legacy
		})
	}
	for _, name := range names {
		key := strings.TrimSuffix(name, ".md")
		if name == "../README.md" {
			key = "root-README"
		}
		run(name, docs.Path(t, name), filepath.Join("testdata", "pages", filepath.FromSlash(key+".json")))
	}
	if os.Getenv("SWATH_REQUIRE_DOC_EXAMPLES") == "1" && (entered != len(names) || total.run == 0) {
		t.Errorf("required examples: visited %d/%d pages, ran %d manual commands", entered, len(names), total.run)
	}
	// A deleted or renamed page cannot leave a fixture unexecuted.
	err = filepath.WalkDir("testdata/pages", func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && !seenFiles[path] {
			t.Errorf("orphaned page fixture %s", path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("manual and root README: %d discovered, %d executed, %d evidence-backed, %d generator-checked, %d output fences, %d frozen legacy fences", total.discovered, total.run, total.evidence, total.generated, total.outputs, total.legacy)
	run("fixture-conventions", "testdata/foundation.md", "testdata/foundation.json")
	if runtime.GOOS == "linux" {
		run("linux-fixtures", "testdata/linux.md", "testdata/linux.json")
	}
}

// These complete fenced blocks already have exact producer comparisons in
// the docs tier. Match both bounding markers so an adjacent example cannot
// hitch a ride on a generator's test.
func generatedFence(page string, lines []string, f manual.Fence) bool {
	end := f.Line + strings.Count(f.Body, "\n") + 1
	if f.Line < 2 || end >= len(lines) {
		return false
	}
	first := lines[f.Line-2]
	name, ok := strings.CutPrefix(first, "<!-- ")
	name, closed := strings.CutSuffix(name, ":begin -->")
	if !ok || !closed || lines[end] != "<!-- "+name+":end -->" {
		return false
	}
	switch page {
	case "commands/swath-list.md", "commands/swath-du.md", "commands/swath-resume.md", "commands/swath-show.md", "commands/swath-completion.md":
		return name == "synopsis"
	case "reference/log-events.md":
		return name == "events"
	case "sources/s3check.md":
		return slices.Contains([]string{"sample:run-start", "sample:run-progress", "sample:cleanup-left", "sample:report-excerpt", "sample:expect-mismatch"}, name)
	}
	return false
}

func newFixture(t *testing.T, name string) string {
	t.Helper()
	root := t.TempDir()
	for _, sub := range []string{"work", "home", "tmp"} {
		if err := os.Mkdir(filepath.Join(root, sub), 0700); err != nil {
			t.Fatal(err)
		}
	}
	dir := filepath.Join(root, "work")
	if name == "media" {
		media := filepath.Join(dir, "media")
		if err := os.MkdirAll(filepath.Join(media, "empty"), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(media, "song"), []byte("abc"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(filepath.Join(media, "song"), filepath.Join(media, "copy")); err != nil {
			t.Fatalf("media fixture requires hard links: %v", err)
		}
		mtime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		for _, p := range []string{"song", "empty", "."} {
			if err := os.Chtimes(filepath.Join(media, p), mtime, mtime); err != nil {
				t.Fatal(err)
			}
		}
	}
	return dir
}

func execute(t *testing.T, bin, dir string, f manual.Fence, ex exampleCase, values map[string]string) {
	t.Helper()
	body := f.Body
	shell := ex.Shell
	if shell == "" {
		shell = f.Lang
	}
	if f.Lang == "console" {
		if shell == "console" {
			shell = "bash"
		}
		lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
		var ok bool
		body, ok = strings.CutPrefix(lines[0], "$ ")
		if !ok {
			t.Fatalf("%s: expected $ command", ex.ID)
		}
		for _, line := range lines[1:] {
			if strings.HasPrefix(line, "$ ") {
				t.Fatalf("%s: use one invocation per console fence", ex.ID)
			}
			if s, ok := strings.CutPrefix(line, "stderr> "); ok {
				ex.Stderr += s + "\n"
			} else {
				ex.Stdout += line + "\n"
			}
		}
	}
	if len(ex.Carry) > 0 && (shell != "bash" || ex.Exit != 0) {
		t.Fatalf("%s: carry requires a successful bash step", ex.ID)
	}
	if shell == "bash" {
		state := `if [[ -f "$SWATH_EXAMPLE_STATE" ]]; then source "$SWATH_EXAMPLE_STATE"; fi`
		body = state + "\n" + body
		if ex.Exit == 0 {
			body += "\nprintf 'cd -- %q\n' \"$PWD\" >> \"$SWATH_EXAMPLE_STATE\""
			for _, name := range ex.Carry {
				if !regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`).MatchString(name) {
					t.Fatalf("%s: invalid shell variable %q", ex.ID, name)
				}
				body += "\ndeclare -p " + name + " >> \"$SWATH_EXAMPLE_STATE\""
			}
		}
	}
	var args []string
	switch shell {
	case "bash":
		args = []string{"bash", "--noprofile", "--norc", "-e", "-o", "pipefail", "-c", body}
	case "sh", "zsh":
		args = []string{shell, "-e", "-c", body}
	case "fish":
		args = []string{shell, "-c", body}
	case "powershell", "pwsh":
		args = []string{"pwsh", "-NoProfile", "-NonInteractive", "-Command", "$ErrorActionPreference='Stop'\n" + body + "\nexit $LASTEXITCODE"}
	case "python":
		args = []string{"python3", "-I", "-c", body}
	case "sql":
		args = []string{"duckdb", "-batch", "-bail", "-c", body}
	default:
		t.Fatalf("%s: unknown shell %q", ex.ID, shell)
	}
	if len(ex.TTY) != 0 {
		if len(ex.TTY) != 2 || ex.TTY[0] <= 0 || ex.TTY[1] <= 0 || shell != "bash" {
			t.Fatalf("%s: tty requires bash and [columns,rows]", ex.ID)
		}
		// util-linux script provides the terminal in the Linux docs tier.
		script := filepath.Join(filepath.Dir(dir), "terminal.sh")
		command := fmt.Sprintf("stty cols %d rows %d\n", ex.TTY[0], ex.TTY[1]) + body
		if err := os.WriteFile(script, []byte(command), 0600); err != nil {
			t.Fatal(err)
		}
		args = []string{"script", "-q", "-e", "-c", "bash -eo pipefail ../terminal.sh", "/dev/null"}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Dir = dir
	cmd.WaitDelay = time.Second
	root := filepath.Dir(dir)
	home, tmp := filepath.Join(root, "home"), filepath.Join(root, "tmp")
	cmd.Env = []string{
		"HOME=" + home, "USERPROFILE=" + home, "VARVE_HOME=" + filepath.Join(home, "varve"),
		"SWATH_EXAMPLE_STATE=" + filepath.Join(tmp, "bash-state"),
		"TMPDIR=" + tmp, "TMP=" + tmp, "TEMP=" + tmp,
		"TZ=UTC", "LC_ALL=C", "TERM=xterm-256color", "AWS_EC2_METADATA_DISABLED=true",
		"PATH=" + filepath.Dir(bin) + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
	if runtime.GOOS == "windows" {
		cmd.Env = append(cmd.Env, "SystemRoot="+os.Getenv("SystemRoot"))
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	code := 0
	if err != nil {
		var exit *exec.ExitError
		if ctx.Err() != nil || !errors.As(err, &exit) {
			t.Fatalf("%s: %v", ex.ID, err)
		}
		code = exit.ExitCode()
	}
	if code != ex.Exit {
		t.Fatalf("%s: exit %d, want %d\n%s", ex.ID, code, ex.Exit, stderr.String())
	}
	for _, b := range ex.Bindings {
		pattern, ok := valueTypes[b.Type]
		if !ok || b.Name == "" || b.Shown == "" || !regexp.MustCompile("^"+pattern+"$").MatchString(b.Shown) ||
			(!strings.Contains(ex.Stdout, b.Shown) && !strings.Contains(ex.Stderr, b.Shown)) {
			t.Fatalf("%s: invalid or unused %s binding %q", ex.ID, b.Type, b.Name)
		}
	}
	for _, s := range []struct{ name, want, got string }{{"stdout", ex.Stdout, stdout.String()}, {"stderr", ex.Stderr, stderr.String()}} {
		want := strings.ReplaceAll(s.want, "{{workdir}}", dir)
		got := strings.ReplaceAll(s.got, "\r\n", "\n")
		if err := matchOutput(want, got, ex.Bindings, values); err != nil {
			t.Fatalf("%s %s: %v\n got %q\nwant %q", ex.ID, s.name, err, got, want)
		}
	}
	if ex.Exists != "" {
		if !filepath.IsLocal(ex.Exists) {
			t.Fatalf("invalid fixture path %s", ex.Exists)
		}
		if _, err := os.Stat(filepath.Join(dir, ex.Exists)); err != nil {
			t.Fatalf("%s: %v", ex.ID, err)
		}
	}
}

// A receipt carries the provenance with the exact excerpt. Its identifier
// is the repository-relative JSON path. This route never runs a live command.
func checkEvidence(t *testing.T, repo string, f manual.Fence, ex exampleCase) {
	t.Helper()
	if !filepath.IsLocal(ex.Evidence) {
		t.Fatalf("%s: invalid evidence path", ex.ID)
	}
	var rec struct{ Date, Build, Command, Output, Transcript, SHA256 string }
	readJSON(t, filepath.Join(repo, ex.Evidence), &rec)
	if _, err := time.Parse("2006-01-02", rec.Date); err != nil || rec.Build == "" || rec.Command == "" {
		t.Fatalf("%s: incomplete dated evidence", ex.ID)
	}
	if !filepath.IsLocal(rec.Transcript) || rec.Output == "" {
		t.Fatalf("%s: missing evidence transcript", ex.ID)
	}
	raw := read(t, filepath.Join(repo, rec.Transcript))
	if fmt.Sprintf("%x", sha256.Sum256([]byte(raw))) != rec.SHA256 || !strings.Contains(raw, rec.Output) {
		t.Fatalf("%s: output or digest differs from stored transcript", ex.ID)
	}
	if f.Body != rec.Command+"\n" && f.Body != rec.Output && f.Body != "$ "+rec.Command+"\n"+rec.Output {
		t.Fatalf("%s: fence differs from evidence %s", ex.ID, ex.Evidence)
	}
}

func checkGoExample(t *testing.T, repo string, f manual.Fence, ex exampleCase) {
	t.Helper()
	file, symbol, ok := strings.Cut(ex.Example, "#")
	if !ok || !filepath.IsLocal(file) || !strings.HasSuffix(file, "_test.go") || !regexp.MustCompile(`^Example\w*$`).MatchString(symbol) {
		t.Fatalf("invalid Go example %q", ex.Example)
	}
	source := read(t, filepath.Join(repo, file))
	fset := token.NewFileSet()
	parsed, err := parser.ParseFile(fset, file, source, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	var fn string
	for _, decl := range parsed.Decls {
		if fun, ok := decl.(*ast.FuncDecl); ok && fun.Recv == nil && fun.Name.Name == symbol && fun.Body != nil {
			start, end := fset.Position(fun.Body.Pos()).Offset, fset.Position(fun.Body.End()).Offset
			fn = strings.ReplaceAll(source[start:end], "\n\t", "\n")
		}
	}
	snippet := strings.TrimSpace(f.Body)
	if f.Lang != "go" || snippet == "" || !strings.Contains(fn, "// Output:") || !strings.Contains(fn, snippet) {
		t.Fatalf("%s: fence is not from executable %s", ex.ID, ex.Example)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "test", "-count=1", "-v", "-run", "^"+symbol+"$", "./"+filepath.ToSlash(filepath.Dir(file)))
	cmd.Dir = repo
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "--- PASS: "+symbol+" (") {
		t.Fatalf("%s: %s did not pass: %v\n%s", ex.ID, symbol, err, out)
	}
}
