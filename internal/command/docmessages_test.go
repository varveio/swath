// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/swath/docs"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
)

// TestDocsTroubleshootingMessages keeps the refusals docs/troubleshooting.md
// quotes equal to what swath prints for them: each case runs the command
// line the page describes, requires exit 2, and requires the page to hold
// the complete refusal, including any command-specific help hint.
func TestDocsTroubleshootingMessages(t *testing.T) {
	// Profiling side paths would be checked, and written, by the runs here.
	t.Setenv("SWATH_CPUPROFILE", "")
	t.Setenv("SWATH_MEMPROFILE", "")
	t.Setenv("SWATH_MEMPROFILERATE", "")
	dir := t.TempDir()
	t.Chdir(dir)
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "a"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	// "inventory" holds a dataset, "other" a stranger's file.
	if err := run(context.Background(), []string{src, "-o", "inventory", "-q"}, io.Discard, false); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir("other", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join("other", "f"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	// "tree/inventory" holds a dataset inside the tree it lists.
	if err := os.Mkdir("tree", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join("tree", "a"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"tree", "-o", filepath.Join("tree", "inventory"), "-q"}, io.Discard, false); err != nil {
		t.Fatal(err)
	}
	// "stopped" holds an interrupted run: a journal and no manifest.
	j, err := journal.Create("stopped", journal.Identity{Tool: "swath"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	j.Close()
	// "tree/stopped" holds one inside the tree.
	if j, err = journal.Create(filepath.Join("tree", "stopped"), journal.Identity{Tool: "swath"}, nil); err != nil {
		t.Fatal(err)
	}
	j.Close()
	for _, c := range []struct {
		name string
		args []string
		// rename maps the case's own names to the page's.
		rename [2]string
	}{
		{"unknown flag", []string{"list", src, "--region", "x"}, [2]string{}},
		{"du spelling", []string{"du", src, "--summarize"}, [2]string{}},
		{"provider option", []string{"list", "gs://bucket", "--s3-profile", "p"}, [2]string{}},
		{"output not empty", []string{"list", src, "-o", "inventory"}, [2]string{}},
		{"overwrite a stranger", []string{"list", src, "-o", "other", "--overwrite"}, [2]string{"other", "inventory"}},
		{"output inside the tree", []string{"list", "tree", "-o", filepath.Join("tree", "inventory")}, [2]string{filepath.Join("tree", "inventory"), "tree/inventory"}},
		{"overwrite inside the tree", []string{"list", "tree", "-o", filepath.Join("tree", "inventory"), "--overwrite"}, [2]string{filepath.Join("tree", "inventory"), "tree/inventory"}},
		{"interrupted run inside the tree", []string{"list", "tree", "-o", filepath.Join("tree", "stopped")}, [2]string{filepath.Join("tree", "stopped"), "tree/inventory"}},
		{"csv output", []string{"list", src, "-o", "x.csv"}, [2]string{}},
		{"interrupted run", []string{"list", src, "-o", "stopped"}, [2]string{"stopped", "inventory"}},
	} {
		stderr := captureSyncStderr(t)
		code := conclude(dispatch(context.Background(), c.args, io.Discard))
		if code != exitUsage {
			t.Errorf("%s: %v exits %d, want %d", c.name, c.args, code, exitUsage)
		}
		message := stderr.String()
		if !strings.HasPrefix(message, "swath: ") {
			t.Errorf("%s: stderr begins %q, not a refusal", c.name, message)
			continue
		}
		if c.rename[0] != "" {
			message = strings.Replace(message, c.rename[0], c.rename[1], 1)
		}
		docBlock(t, "troubleshooting.md", strings.ReplaceAll(c.name, " ", "-"), "text", message)
	}
}

// TestDocsCredentialAndResumeMessages uses the public command entry points.
// Credentials are deliberately incomplete and both provider endpoints are
// loopback. EnvironmentCredential cannot probe a metadata service or a CLI.
func TestDocsCredentialAndResumeMessages(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.Mkdir("inv", 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_ACCESS_KEY_ID", "example")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AZURE_TOKEN_CREDENTIALS", "EnvironmentCredential")
	for _, name := range []string{"AZURE_TENANT_ID", "AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET", "AZURE_STORAGE_KEY", "AZURE_STORAGE_SAS_TOKEN"} {
		t.Setenv(name, "")
	}
	for _, c := range []struct {
		marker string
		args   []string
		code   int
	}{
		{"key-pair", []string{"list", "s3://bucket", "--endpoint-url", "http://127.0.0.1:9", "--s3-region", "us-east-1"}, exitFatal},
		{"entra-chain", []string{"list", "az://replay/corpus", "--endpoint-url", "http://127.0.0.1:9"}, exitFatal},
		{"no-journal", []string{"resume", "inv"}, exitUsage},
		{"fixed-on-resume", []string{"resume", "inv", "--metadata", "stat"}, exitUsage},
	} {
		t.Run(c.marker, func(t *testing.T) {
			stderr := captureSyncStderr(t)
			if code := conclude(dispatch(context.Background(), c.args, io.Discard)); code != c.code {
				t.Fatalf("exit %d, want %d: %s", code, c.code, stderr.String())
			}
			docBlock(t, "troubleshooting.md", c.marker, "text", stderr.String())
		})
	}
}

// TestDocsTroubleshootingQuotes checks both whole errors and the excerpts
// an operator can recognize inside a longer diagnostic.
func TestDocsTroubleshootingQuotes(t *testing.T) {
	page, err := os.ReadFile(docs.Path(t, "troubleshooting.md"))
	if err != nil {
		t.Fatal(err)
	}
	region := &journal.MismatchError{Field: "region", Stored: "us-east-1", Requested: "eu-west-1"}
	for _, err := range []error{
		explain(region),
		inventory.ErrUnenforced,
		dataset.ErrPriorRelease,
		journal.ErrLocked,
		inventory.ErrAmbiguousTail,
	} {
		if !strings.Contains(string(page), "`"+err.Error()+"`") {
			t.Errorf("missing quoted diagnostic %q", err)
		}
	}
	narrowed := &journal.MismatchError{Field: "source", Stored: "az://replay/corpus", Requested: "az://replay/corpus/d/"}
	for _, tc := range []struct {
		err     error
		excerpt string
	}{
		{&client.Error{Status: 301, Code: "PermanentRedirect", Region: "eu-west-1"}, "give --s3-region eu-west-1"},
		{explain(&narrowedResume{error: narrowed}), "this swath narrows the listing to the --include's literal prefix"},
		{&journal.VersionError{Found: 99, Want: journal.Version}, "journal version 99 is not supported"},
	} {
		if !strings.Contains(tc.err.Error(), tc.excerpt) || !strings.Contains(string(page), "`"+tc.excerpt+"`") {
			t.Errorf("quoted excerpt %q must appear in both %q and the page", tc.excerpt, tc.err)
		}
	}
}

// TestDocsRunMessages renders the same terminal messages as a listing, with
// a controlled clock, request exchanges and progress samples. No requests
// are made and no test waits for a network retry or a full disk.
func TestDocsRunMessages(t *testing.T) {
	const page = "guide/troubleshoot-a-run.md"
	t.Chdir(t.TempDir())
	makeJournal := func(dir string) {
		t.Helper()
		j, err := journal.Create(dir, journal.Identity{Tool: "swath"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		j.Close()
	}
	makeJournal("inv")
	makeJournal("inventory")
	stderr := captureSyncStderr(t)
	setLog(termOptions{logFormat: logText}, "")
	consumed := 0
	compare := func(marker string) {
		t.Helper()
		got := stderr.String()
		docBlock(t, page, marker, "text", got[consumed:])
		consumed = len(got)
	}
	finish := func(err, cause error, dir, failing string, code int) {
		t.Helper()
		out := classify(err, cause, dir)
		result := finishList(io.Discard, options{}, dir, inventory.Report{}, err, out, runEnd{settled: true, failing: failing}, nil)
		if got := conclude(result); got != code {
			t.Fatalf("%v: exit %d, want %d", err, got, code)
		}
	}

	finish(errDeadline, errDeadline, "inv", "", exitDeadline)
	finish(errDeadline, errDeadline, "", "", exitDeadline)
	compare("deadlines")

	// Leave the listing idle until the real watchdog issues its halfway warning.
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		stop := supervise(ctx, cancel, &inventory.Progress{}, "", time.Minute, nil, func(code, msg string) {
			if code != warnNoProgress {
				t.Errorf("first watchdog warning = %s, want %s", code, warnNoProgress)
			}
			elog().warn(code, msg)
			cancel(nil)
		}, nil, nil)
		<-ctx.Done()
		stop()
	})
	compare("stall-warning")
	stalled := &stuckError{stuckCause(inventory.ProgressSnapshot{}, inventory.ProgressSnapshot{Timeouts: 1})}
	finish(stalled, stalled, "inv", "", exitStuck)
	compare("stall-outcome")

	at := time.Unix(1_000_000, 0)
	// The last exchange crosses the warning threshold. The earlier ones
	// take place at the initial instant, as with concurrent requests.
	exchanges := func(host string, status int, err error, count int, span time.Duration) *failureWatch {
		w := newFailureWatch("S3", 10*time.Minute)
		e := source.Exchange{URL: &url.URL{Scheme: "http", Host: host}, Method: http.MethodGet, Status: status, Err: err}
		for range count - 1 {
			w.exchange(e, at)
		}
		w.exchange(e, at.Add(span))
		return w
	}
	exchanges("127.0.0.1:9", http.StatusServiceUnavailable, nil, 14, persistFor)
	compare("request-warning")
	failed := exchanges("127.0.0.1:1", 0, errConnRefused, 30, time.Second)
	finish(errDeadline, errDeadline, "", failed.outstanding(at.Add(time.Second)), exitDeadline)
	compare("deadline-failing")

	// The example quotes the POSIX connect errno. Winsock has its own
	// errno and localized system message (covered by TestUnreachableEndpoint).
	if runtime.GOOS != "windows" {
		_, disarm := source.ArmUnreachable(10 * time.Minute)
		defer disarm()
		exchanges("127.0.0.1:9000", 0, syscall.ECONNREFUSED, 25, persistFor)
		fetch := func(context.Context, *keyrange.Query) (*keyrange.Page[struct{}], error) {
			return nil, &objhttp.UnreachableError{Endpoint: "http://127.0.0.1:9000", For: 30400 * time.Millisecond, Err: syscall.ECONNREFUSED}
		}
		listing := keyrange.Description[struct{}]{Target: "s3://bucket/", Listing: source.Capabilities{Seek: source.SeekFabricable, Order: source.OrderBytes}}
		engine, err := keyrange.New(keyrange.Options{Sequential: true}, listing, fetch)
		if err != nil {
			t.Fatal(err)
		}
		finish(engine.Expand(t.Context(), engine.Root(), nil), nil, "", "", exitStuck)
		compare("unreachable")
	}

	for _, c := range []struct {
		marker  string
		fixed   bool
		timeout time.Duration
	}{
		{"spill-pressure", false, 0},
		{"fixed-cap", true, 0},
		{"spill-timeout", true, 30 * time.Minute},
	} {
		w := &spillWatch{dir: "inventory", fixed: c.fixed, wait: c.timeout}
		if err := w.check(pressured(at, 0), at); err != nil {
			t.Fatal(err)
		}
		span := max(c.timeout, spillPressureFor)
		err := w.check(pressured(at, 9800*int64(span.Seconds())), at.Add(span))
		if c.timeout == 0 && err != nil {
			t.Fatal(err)
		}
		if c.timeout != 0 {
			if err == nil {
				t.Fatal("expected the spill wait to stop the run")
			}
			finish(err, err, "inventory", "", exitDiskFull)
		}
		compare(c.marker)
	}
}

// TestDocsCLIPages keeps docs/commands/ in step with the command tree,
// beside TestDocsCLIFlags (the option lists): every command the root help
// lists has a page and a row in swath.md's table, and each page's
// synopsis is the usage lines its --help prints. UPDATE=1 rewrites the
// synopsis blocks.
func TestDocsCLIPages(t *testing.T) {
	table, err := os.ReadFile(docs.Path(t, "commands/swath.md"))
	if err != nil {
		t.Fatal(err)
	}
	usages := map[string][]string{
		"list":       helpOf(command{}).usage,
		"du":         helpOf(command{count: true, du: true}).usage,
		"resume":     resumeHelp.usage,
		"show":       showHelp.usage,
		"import":     importHelp.usage,
		"completion": completionHelp.usage,
	}
	for _, c := range rootCommands {
		word, _, _ := strings.Cut(c[0], ",")
		switch word {
		case "help", "version":
			continue // the same as --help and --version: rows of the table, no page
		case "diag":
			if !strings.Contains(string(table), "`swath diag`") {
				t.Errorf("docs/commands/swath.md does not mention swath diag")
			}
			continue // documented with the internals (TestDocsCLIFlags' diag blocks)
		}
		page := "swath-" + word + ".md"
		if !strings.Contains(string(table), "[`swath "+word+"`]("+page+")") {
			t.Errorf("docs/commands/swath.md's command table has no row for swath %s linking %s", word, page)
		}
		u, ok := usages[word]
		if !ok {
			t.Errorf("swath %s has no usage here: add it to usages", word)
			continue
		}
		var b strings.Builder
		for _, l := range u {
			b.WriteString("swath " + l + "\n")
		}
		docBlock(t, "commands/"+page, "synopsis", "text", b.String())
	}
	// Each kind of swath import has its own page, which the import page's
	// table of kinds links.
	overview, err := os.ReadFile(docs.Path(t, "commands/swath-import.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range importKinds {
		page := "swath-import-" + k.Name + ".md"
		if !strings.Contains(string(overview), "[`swath import "+k.Name+"`]("+page+")") {
			t.Errorf("docs/commands/swath-import.md does not link %s", page)
		}
		docBlock(t, "commands/"+page, "synopsis", "text", "swath "+kindHelp(k).usage[0]+"\n")
	}
}
