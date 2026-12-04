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
	Requires       string `json:"requires,omitempty"`
	Shell          string `json:"shell,omitempty"`
	Setup          string `json:"setup,omitempty"`
	Exit           int    `json:"exit,omitempty"`
	Stdout, Stderr string
	Exists         string `json:"exists,omitempty"`
	From, Stream   string
	Evidence       string   `json:"evidence,omitempty"`
	Example        string   `json:"example,omitempty"`
	Carry          []string `json:"carry,omitempty"`
	Bindings       []binding
	NoColor        bool  `json:"no_color,omitempty"`
	TTY            []int `json:"tty,omitempty"`
}

type fixtureFile struct {
	Passages  []string      `json:"passages"` // Exact published evidence tables or quotations.
	Cases     []exampleCase `json:"cases"`
	Generated []string      `json:"generated"`
	// One fingerprint per occurrence, scoped to this page. Changing the
	// language or a single displayed byte requires a real case.
	Legacy []string `json:"legacy"`
}

// Only admit requirements supplied by a CI job that runs this package.
// go-docs owns the Linux cases; the Windows and macOS go-xos rest legs
// own their native cases. The same selection applies to a local go test.
func caseTier(t *testing.T, ex exampleCase) string {
	t.Helper()
	if ex.Fixture == "" && ex.Example == "" && ex.Requires != "" {
		t.Fatalf("%s: requires belongs on the executing case", ex.ID)
	}
	switch ex.Requires {
	case "":
		if ex.Fixture != "" {
			t.Fatalf("%s: executable fixture needs a requires field", ex.ID)
		}
		return "" // portable Go example, evidence, or a producer's output
	case "unix", "sh":
		return ex.Requires // macOS and Linux, plus Git Bash on Windows for sh
	case "linux", "bash", "python":
		return "linux"
	case "fish", "pandas", "duckdb":
		return "go-docs" // CI provisions these runtimes for the docs-tier script.
	case "windows", "pwsh":
		return "windows"
	case "darwin", "zsh":
		return "darwin"
	default:
		t.Fatalf("%s: no owning CI job for requirement %q", ex.ID, ex.Requires)
		return ""
	}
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
	complete := manual.Complete(pages)
	baseline := map[string]map[string]int{}
	for _, line := range strings.Split(read(t, "testdata/legacy-baseline.tsv"), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		page, key, ok := strings.Cut(line, "\t")
		if !ok || page == "" || key == "" {
			t.Fatalf("invalid legacy baseline row %q", line)
		}
		if baseline[page] == nil {
			baseline[page] = map[string]int{}
		}
		baseline[page][key]++
	}
	for _, p := range pages {
		if p.Published {
			names = append(names, p.Path)
		}
	}
	bin := binary(t, repo)
	required := os.Getenv("SWATH_REQUIRE_DOC_EXAMPLES") == "1"
	unixTier := runtime.GOOS == "darwin" || runtime.GOOS == "linux"
	activeTiers := map[string]bool{
		"":           true,
		runtime.GOOS: true,
		"unix":       unixTier,
		"sh":         unixTier || runtime.GOOS == "windows",
		"go-docs":    required && runtime.GOOS == "linux",
	}
	type counts struct{ discovered, run, otherTier, evidence, generated, outputs, legacy int }
	var total counts
	entered := 0
	seenFiles := map[string]bool{}
	run := func(name, bodyPath, casePath string) {
		seenFiles[filepath.Clean(casePath)] = true
		t.Run(name, func(t *testing.T) {
			entered++
			body := strings.ReplaceAll(read(t, bodyPath), "\r\n", "\n")
			lines := strings.Split(body, "\n")
			_, fences, err := manual.Markdown(body)
			if err != nil {
				t.Fatal(err)
			}
			var ff fixtureFile
			if _, err := os.Stat(casePath); !os.IsNotExist(err) {
				readJSON(t, casePath, &ff)
			}
			for _, passage := range ff.Passages {
				if passage == "" || !strings.Contains(body, passage) {
					t.Fatalf("missing fixture passage: %s", passage)
				}
			}
			var c counts
			c.discovered = len(fences)
			// Bind a separate displayed output fence to its command before running it.
			cases := map[string]*exampleCase{}
			legacy := map[string]int{}
			for _, key := range ff.Legacy {
				legacy[key]++
				if legacy[key] > baseline[name][key] {
					t.Fatalf("legacy fence %s exceeds frozen count %d for this page", key, baseline[name][key])
				}
			}
			if complete && len(legacy) != 0 {
				t.Fatal("legacy fences remain after all planned pages landed")
			}
			generated := map[string]bool{}
			for _, marker := range ff.Generated {
				if marker == "" || generated[marker] {
					t.Fatalf("empty or duplicate generated marker %q", marker)
				}
				generated[marker] = true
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
				if ex.Fixture == "" && (ex.Exit != 0 || ex.Stdout != "" || ex.Stderr != "" || ex.Exists != "" || ex.Shell != "" || ex.Setup != "" || ex.NoColor || len(ex.Bindings) > 0 || len(ex.TTY) > 0 || len(ex.Carry) > 0) {
					t.Fatalf("%s: execution expectations need an executed fence", ex.ID)
				}
				cases[ex.ID] = ex
			}
			ids := make([]string, len(fences))
			boundStreams := map[*string]bool{}
			for i, f := range fences {
				id := f.Marker
				if marker := generatedMarker(lines, f); id == "" && generated[marker] {
					delete(generated, marker)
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
					var want *string
					switch ex.Stream {
					case "stdout":
						want = &producer.Stdout
					case "stderr":
						want = &producer.Stderr
					default:
						t.Fatalf("%s: unknown stream %q", id, ex.Stream)
					}
					if boundStreams[want] {
						t.Fatalf("%s: second output fence for %s %s", id, ex.From, ex.Stream)
					}
					boundStreams[want] = true
					if *want == "" {
						*want = f.Body
					} else if strings.Count(*want, "{{display}}") == 1 {
						*want = strings.Replace(*want, "{{display}}", f.Body, 1)
					} else {
						t.Fatalf("%s: duplicate expected %s for %s", id, ex.Stream, ex.From)
					}
				}
			}
			if len(generated) != 0 {
				t.Fatalf("missing generated fences: %v", generated)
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
			var dir, fixtureTier string
			for i, id := range ids {
				if id == "" {
					continue
				}
				f, ex := fences[i], *cases[id]
				target := caseTier(t, ex)
				if ex.From != "" {
					target = caseTier(t, *cases[ex.From])
				}
				switch ex.Fixture {
				case "": // separate output, evidence or Go example
				case "continue":
					if fixtureTier != target {
						t.Fatalf("%s: continue needs an earlier fixture in tier %s", id, target)
					}
				case "media", "empty":
					fixtureTier = target
				default:
					t.Fatalf("%s: unknown fixture %q", id, ex.Fixture)
				}
				if !activeTiers[target] {
					c.otherTier++
					continue
				}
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
					if ex.Fixture != "continue" {
						dir = newFixture(t, ex.Fixture)
						values = map[string]string{}
					}
					execute(t, bin, dir, f, ex, values)
					c.run++
				}
			}
			total.discovered += c.discovered
			total.generated += c.generated
			total.run += c.run
			total.otherTier += c.otherTier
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
	if required && (entered != len(names) || total.run == 0) {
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
	t.Logf("manual and root README: %d discovered, %d executed, %d owned by another tier, %d evidence-backed, %d generator-checked, %d output fences, %d frozen legacy fences", total.discovered, total.run, total.otherTier, total.evidence, total.generated, total.outputs, total.legacy)
	run("fixture-conventions", "testdata/foundation.md", "testdata/foundation.json")
	run("linux-fixtures", "testdata/linux.md", "testdata/linux.json")
}

// These complete fenced blocks already have exact producer comparisons in
// the docs tier. Match both bounding markers so an adjacent example cannot
// hitch a ride on a generator's test.
func generatedMarker(lines []string, f manual.Fence) string {
	end := f.Line + strings.Count(f.Body, "\n") + 1
	if f.Line < 2 || end >= len(lines) {
		return ""
	}
	first := lines[f.Line-2]
	name, ok := strings.CutPrefix(first, "<!-- ")
	name, closed := strings.CutSuffix(name, ":begin -->")
	if !ok || !closed || lines[end] != "<!-- "+name+":end -->" {
		return ""
	}
	return name
}

func newFixture(t *testing.T, name string) string {
	t.Helper()
	root := docs.ResolvedTempDir(t)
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
		args = []string{docs.UnixShell(t, shell), "--noprofile", "--norc", "-e", "-o", "pipefail", "-c", body}
	case "sh":
		args = []string{docs.UnixShell(t, shell), "-e", "-c", body}
	case "zsh":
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
		// Both script implementations run the same shell with a fixed terminal.
		script := filepath.Join(filepath.Dir(dir), "terminal.sh")
		command := fmt.Sprintf("stty cols %d rows %d\n", ex.TTY[0], ex.TTY[1]) + body
		if err := os.WriteFile(script, []byte(command), 0600); err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS == "darwin" {
			args = []string{"script", "-q", "/dev/null", "bash", "-eo", "pipefail", script}
		} else {
			args = []string{"script", "-q", "-e", "-c", "bash -eo pipefail ../terminal.sh", "/dev/null"}
		}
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
	if ex.NoColor {
		cmd.Env = append(cmd.Env, "NO_COLOR=1")
	}
	if len(ex.TTY) != 0 && runtime.GOOS == "darwin" {
		// BSD script echoes an end-of-file keystroke when stdin is /dev/null.
		input, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		defer input.Close()
	}
	if ex.Setup != "" {
		var setup *exec.Cmd
		if shell == "pwsh" || shell == "powershell" {
			setup = exec.CommandContext(ctx, "pwsh", "-NoProfile", "-NonInteractive", "-Command", "$ErrorActionPreference='Stop'\n"+ex.Setup)
		} else {
			setup = exec.CommandContext(ctx, docs.UnixShell(t, "sh"), "-ec", ex.Setup)
		}
		setup.Dir, setup.Env = dir, cmd.Env
		if out, err := setup.CombinedOutput(); err != nil || len(out) != 0 {
			t.Fatalf("%s setup: %v, output %q", ex.ID, err, out)
		}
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
		want := workPath.ReplaceAllStringFunc(s.want, func(path string) string {
			return dir + filepath.FromSlash(strings.TrimPrefix(path, "{{workdir}}"))
		})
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

// Only paths rooted at the placeholder use native separators. Keys and URLs
// elsewhere in the same stream retain their literal slashes.
var workPath = regexp.MustCompile(`\{\{workdir\}\}(?:/[^[:space:]]*)?`)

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
