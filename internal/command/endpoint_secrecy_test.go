// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"fmt"
	"html"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source/azblob/azblobtest"
	"github.com/varveio/swath/internal/source/gcs/gcstest"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// Endpoint userinfo is refused, and must also be removed from the recorded
// argv. A successful run can receive old recorded arguments through runWith
// (resume); those need the same protection as a new CLI failure.
func TestEndpointUserinfoReports(t *testing.T) {
	captureStderr(t)
	s3 := httptest.NewServer(s3test.Handler(s3test.Backend(t, []string{"a", "b"})))
	defer s3.Close()
	az := azblobtest.Serve(t, []string{"a", "b"})
	for _, c := range []struct{ provider, root, endpoint string }{
		{"s3", "s3://bkt", s3.URL},
		{"gcs", "gs://bkt", gcstest.Bucket(t, []string{"a", "b"}, 0)},
		{"azblob", "az://replay/corpus", azEndpoint(az)},
	} {
		for _, eq := range []bool{false, true} {
			for _, success := range []bool{false, true} {
				t.Run(c.provider+"/equals="+strconv.FormatBool(eq)+"/success="+strconv.FormatBool(success), func(t *testing.T) {
					u, err := url.Parse(c.endpoint)
					if err != nil {
						t.Fatal(err)
					}
					u.User = url.UserPassword("PRIVATE_USER", "PRIVATE_PASSWORD")
					flagArgs := func(ep string) []string {
						if eq {
							return []string{"--endpoint-url=" + ep}
						}
						return []string{"--endpoint-url", ep}
					}
					dir := filepath.Join(t.TempDir(), "ds")
					report := filepath.Join(t.TempDir(), "report.json")
					base := []string{c.root, "--anonymous", "-o", dir, "--report", report}
					args := append(slices.Clone(base), flagArgs(u.String())...)
					var out bytes.Buffer
					if success {
						// Current options are clean; the recorded command may predate
						// the refusal. Listing must sanitize its own copy as well.
						err = runWith(context.Background(), command{diag: false}, append(slices.Clone(base), flagArgs(c.endpoint)...), &out, append([]string{"list"}, args...), false, nil)
					} else {
						err = run(context.Background(), args, io.Discard, false)
					}
					if (err == nil) != success {
						t.Fatalf("success=%v: %v", success, err)
					}
					var rep inventory.Report
					readJSON(t, report, &rep)
					if rep.Invocation.Argv == nil {
						t.Fatal("report lacks recorded arguments")
					}
					paths := []string{report}
					if success {
						paths = append(paths, filepath.Join(dir, dataset.ReportName))
					}
					for _, path := range paths {
						raw, err := os.ReadFile(path)
						if err != nil {
							t.Fatal(err)
						}
						if bytes.Contains(raw, []byte("PRIVATE_PASSWORD")) || bytes.Contains(raw, []byte("PRIVATE_USER")) {
							t.Fatalf("endpoint userinfo in %s: argv=%q outcome=%+v", path, rep.Invocation.Argv, rep.Outcome)
						}
					}
				})
			}
		}
	}
}

// TestSecretsNeverEchoed: a credential typed on the command line is never
// echoed by an error about that command line: a misspelled or one-dash
// secret flag, a credential-bearing -o, SOURCE or extra argument, an
// unknown scheme. Neither stderr (text or JSON events) nor the report
// holds it.
func TestSecretsNeverEchoed(t *testing.T) {
	const secret = "TESTSECRET"
	sas := "sv=2024-01-01&sig=" + secret
	dir := t.TempDir()
	for _, args := range [][]string{
		{"list", "az://acct/c", "-azure-sas-token=" + secret},
		{"list", "az://acct/c", "--azure-sas-tokn=" + secret},
		{"list", "az://acct/c", "--azure-sas-tokn", secret},
		{"list", "az://acct/c", "-Z" + secret},
		{"list", "az://acct/c", "-Z=" + secret},
		{"list", "az://acct/c", "-o", "https://acct.blob.core.windows.net/c?" + sas},
		{"list", "az://acct/c", "-o", "az://acct/c?" + sas},
		{"list", "az://acct/c", "az://acct/d?" + sas},
		{"list", "bad://b?" + sas, "-o", filepath.Join(dir, "ds")},
		{"diag", "count", "az://acct/c", "--columns", "key", "az://acct/d?" + sas},
		{"resume", dir, "az://acct/c?" + sas},
		{"completion", "bash", "az://acct/c?" + sas},
		{"az://acct/c?" + sas},
	} {
		for _, format := range []string{logText, logJSON} {
			t.Run(format+"/"+strings.Join(args, " "), func(t *testing.T) {
				stderr := captureStderr(t)
				t.Cleanup(func() { logs.Store(nil) })
				report := filepath.Join(t.TempDir(), "report.json")
				var stdout bytes.Buffer
				argv := append([]string{"--log-format", format, "-v"}, args...)
				if args[0] == "list" || args[0] == "resume" {
					argv = append(argv, "--report", report)
				}
				if code := conclude(dispatch(context.Background(), argv, &stdout)); code == exitOK {
					t.Fatalf("exit 0; stderr %q", stderr.String())
				}
				raw, _ := os.ReadFile(report)
				for what, b := range map[string][]byte{"stderr": stderr.Bytes(), "stdout": stdout.Bytes(), "report": raw} {
					if bytes.Contains(b, []byte(secret)) {
						t.Errorf("%s holds the secret: %s", what, b)
					}
				}
				if stderr.Len() == 0 {
					t.Error("no error on stderr")
				}
			})
		}
	}
}

// TestURLWithoutSchemeSecrecy: a flag whose value is a URL (cli.ShownURL)
// hides one that holds a query or user information, given without its
// scheme too, in the
// recorded command and in the registry's second pass, and keeps a clean one
// as typed, which a resume compares.
func TestURLWithoutSchemeSecrecy(t *testing.T) {
	seen := 0
	newFlags(&options{}, true).VisitAll(func(fl *pflag.Flag) {
		if cli.Described(fl).Shown != cli.ShownURL {
			return
		}
		seen++
		for value, want := range map[string]string{
			"nn:9870/?delegation=SECRET":                    redacted,
			"nn:9870/webhdfs?user.name=x&delegation=SECRET": redacted,
			"host/?sig=SECRET":                              redacted,
			"host/#SECRET":                                  redacted,
			"user:SECRET@nn:9870":                           redacted, // user parses as the scheme
			"SECRET@nn":                                     redacted,
			"http:/user:SECRET@nn":                          redacted,
			"":                                              "",
			"HTTP://nn.example.com:9870/":                   "HTTP://nn.example.com:9870/",
			"http://nn.example.com:9870":                    "http://nn.example.com:9870",
			"https://host/proxy%2Ftenant/":                  "https://host/proxy%2Ftenant/",
		} {
			p, err := parseFlags(newFlags(&options{}, true), cmdDiagList, []string{"--" + fl.Name, value, "s3://b"}, nil)
			if err != nil {
				t.Fatal(err)
			}
			line := []string{"--" + fl.Name + "=" + want}
			if !slices.Equal(p.recorded, line) {
				t.Errorf("--%s %s: recorded %q, want %q", fl.Name, value, p.recorded, line)
			}
			if got := registry.RedactArgv(p.given); !slices.Equal(got, line) {
				t.Errorf("--%s %s: the registry records %q, want %q", fl.Name, value, got, line)
			}
		}
	})
	if seen < 3 {
		t.Fatalf("%d URL flags, want --endpoint-url, --output-endpoint-url and --hdfs-namenode", seen)
	}

	stderr := captureStderr(t)
	for _, addr := range []string{"nn:9870/?delegation=SECRET", "user:SECRET@nn:9870"} {
		report := filepath.Join(t.TempDir(), "report.json")
		args := []string{"list", "hdfs://ns/", "--hdfs-namenode", addr, "-o", filepath.Join(t.TempDir(), "ds"), "--report", report}
		if err := dispatch(t.Context(), args, io.Discard); exitCode(t, err) != exitUsage {
			t.Fatalf("a NameNode without a scheme: %v", err)
		}
		raw, err := os.ReadFile(report)
		if err != nil || bytes.Contains(raw, []byte("SECRET")) || strings.Contains(stderr.String(), "SECRET") {
			t.Errorf("%s: credential in the report or on stderr (%v): %s\n%s", addr, err, raw, stderr)
		}
	}

	for _, uri := range []string{"host/?sig=SECRET", "user:SECRET@host", "http:/user:SECRET@host"} {
		args := []string{"import", "listing", "l.parquet", "--source-uri", uri, "-o", filepath.Join(t.TempDir(), "ds")}
		if err := dispatch(t.Context(), args, io.Discard); err == nil || !strings.Contains(err.Error(), "--source-uri [redacted]: want an address with a scheme") {
			t.Errorf("--source-uri %s: %v", uri, err)
		}
	}
}

func TestEndpointQuerySecrecy(t *testing.T) {
	// The escaped form is the one an SDK decodes back into a query and
	// quotes in its own error.
	for _, endpoint := range []string{"https://127.0.0.1:1/?sig=SECRET", "https://127.0.0.1:1/%3Fsig=SECRET%0A"} {
		for _, root := range []string{"s3://bkt", "gs://bkt", "az://acct/ctr"} {
			for _, eq := range []bool{false, true} {
				t.Run(root+"/equals="+strconv.FormatBool(eq)+"/escaped="+strconv.FormatBool(strings.Contains(endpoint, "%")), func(t *testing.T) {
					stderr := captureStderr(t)
					dir := filepath.Join(t.TempDir(), "ds")
					report := filepath.Join(t.TempDir(), "report.json")
					args := []string{root, "--anonymous", "-o", dir, "--report", report}
					if eq {
						args = append(args, "--endpoint-url="+endpoint)
					} else {
						args = append(args, "--endpoint-url", endpoint)
					}
					ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
					defer cancel()
					var stdout bytes.Buffer
					if code := exitCode(t, run(ctx, args, &stdout, false)); code != exitUsage {
						t.Errorf("exit %d, want usage %d", code, exitUsage)
					}
					check := func(where string, raw []byte) {
						t.Helper()
						if bytes.Contains(raw, []byte("SECRET")) {
							t.Errorf("credential in %s: %s", where, raw)
						}
					}
					check("stderr", stderr.Bytes())
					check("stdout", stdout.Bytes())
					raw, err := os.ReadFile(report)
					if err != nil {
						t.Fatal(err)
					}
					check("report", raw)
					if _, err := os.Stat(dir); os.IsNotExist(err) {
						return
					}
					if err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
						if err != nil {
							return err
						}
						check("output path", []byte(path))
						if !d.IsDir() {
							raw, err := os.ReadFile(path)
							if err != nil {
								return err
							}
							check(path, raw)
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}

// TestShowEndpointSecrecy: no credential an endpoint carries reaches swath
// show (the command, -v's identity, --journal), and the stored identity and
// arguments are unchanged.
func TestShowEndpointSecrecy(t *testing.T) {
	for _, ep := range []string{"https://host/?sig=SECRET", "https://host/#SECRET", "https://user:SECRET@host", "https://clean:9000/path"} {
		dir := t.TempDir()
		j, err := journal.Create(dir, journal.Identity{Source: []journal.Field{{Name: "endpoint", Value: ep, Canonical: ep}}}, []string{"list", "s3://bkt", "--endpoint-url", ep})
		if err != nil {
			t.Fatal(err)
		}
		if err := j.Close(); err != nil {
			t.Fatal(err)
		}
		before, err := journal.Read(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, args := range [][]string{{dir}, {"-v", dir}, {"--journal", dir}} {
			var out bytes.Buffer
			if err := show(args, &out); err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(out.Bytes(), []byte("SECRET")) {
				t.Errorf("credential in show: %s", out.Bytes())
			}
			if ep == "https://clean:9000/path" && !bytes.Contains(out.Bytes(), []byte(ep)) {
				t.Errorf("clean endpoint missing in show: %s", out.Bytes())
			}
		}
		after, err := journal.Read(dir)
		if err != nil || before.Header.Identity.Hash() != after.Header.Identity.Hash() || after.Header.Identity.Source[0].Value != ep || after.Header.Argv[len(after.Header.Argv)-1] != ep {
			t.Fatalf("show changed stored identity or arguments: %v", err)
		}
	}
}

func TestRootUserinfoSecrecy(t *testing.T) {
	for i, root := range []string{"s3://user:SECRET@bkt", "gs://user:SECRET@bkt", "az://user:SECRET@acct/ctr", "unknown://user:SECRET@host", "unknown://host/?sig=SECRET", "unknown://host/#SECRET", "s3://bkt?sig=SECRET", "gs://bkt#SECRET", "az://acct?sig=SECRET/ctr"} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			stderr := captureStderr(t)
			report := filepath.Join(t.TempDir(), "report.json")
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			var stdout bytes.Buffer
			if code := exitCode(t, run(ctx, []string{root, "--anonymous", "--endpoint-url", "http://127.0.0.1:1", "--report", report}, &stdout, false)); code != exitUsage {
				t.Fatalf("exit %d, want usage", code)
			}
			raw, err := os.ReadFile(report)
			if err != nil {
				t.Fatal(err)
			}
			for _, data := range [][]byte{stderr.Bytes(), stdout.Bytes(), raw} {
				if bytes.Contains(data, []byte("SECRET")) {
					t.Errorf("credential in output: %s", data)
				}
			}
		})
	}
}

// TestSecrecyRunOutputs extends the endpoint and root secrecy above to the
// outputs a run adds with -vvv, --log-format json and --report -: the
// request and retry events, the persistent-failure warning, the outcome
// event and the report on stdout. A refused endpoint or root holds its
// credential back from all of them; so does an Azure SAS, in the root or
// --azure-sas-token, sent to an endpoint whose every answer is a 503
// quoting the request: admission asks again whenever its retries are
// spent, so the stall timeout ends the run.
func TestSecrecyRunOutputs(t *testing.T) {
	persistFor = 0 // the first failed request warns: no race with the stall timeout
	t.Cleanup(func() { persistFor = 10 * time.Second })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("x-ms-error-code", "ServerBusy")
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><Error><Code>ServerBusy</Code><Message>busy: %s</Message></Error>`, html.EscapeString(r.URL.String()))
	}))
	t.Cleanup(srv.Close)
	const sas = "sv=2026-10-06&sig=SECRET"
	for _, c := range []struct {
		name     string
		args     []string
		requests bool // the run reaches the endpoint
	}{
		{"endpoint-query", []string{"s3://bkt", "--anonymous", "--endpoint-url", "https://127.0.0.1:1/?sig=SECRET"}, false},
		{"endpoint-userinfo", []string{"gs://bkt", "--anonymous", "--endpoint-url=https://user:SECRET@127.0.0.1:1"}, false},
		{"root-userinfo", []string{"s3://user:SECRET@bkt", "--anonymous"}, false},
		{"root-sas", []string{"az://acct/ctr?" + sas, "--endpoint-url", srv.URL}, true},
		{"flag-sas", []string{"az://acct/ctr", "--endpoint-url", srv.URL, "--azure-sas-token", sas}, true},
	} {
		for _, format := range []string{logText, logJSON} {
			t.Run(c.name+"/"+format, func(t *testing.T) {
				stderr := captureSyncStderr(t)
				argv := append([]string{"--log-format", format, "-vvv", "list"}, c.args...)
				argv = append(argv, "--stall-timeout", "1s", "--report", "-", "-o", filepath.Join(t.TempDir(), "ds"))
				var stdout bytes.Buffer
				if code := conclude(dispatch(t.Context(), argv, &stdout)); code == exitOK {
					t.Fatalf("exit 0; stderr %q", stderr.String())
				}
				for what, b := range map[string][]byte{"stderr": []byte(stderr.String()), "stdout": stdout.Bytes()} {
					if bytes.Contains(b, []byte("SECRET")) {
						t.Errorf("%s holds the credential: %s", what, b)
					}
				}
				if !bytes.Contains(stdout.Bytes(), []byte(`"report_version"`)) {
					t.Errorf("no report on stdout: %s", stdout.Bytes())
				}
				if !c.requests {
					return
				}
				for _, ev := range []string{evRequest, evRetry, evWarning, evOutcome} {
					want := `"event":"` + ev + `"`
					if format == logText {
						want = map[string]string{evRequest: "swath: request GET ", evRetry: "swath: attempt 1 ", evWarning: "swath: warning: Azure Blob ", evOutcome: "stopped: no progress within --stall-timeout"}[ev]
					}
					if !strings.Contains(stderr.String(), want) {
						t.Errorf("no %s event (%q) on stderr: %s", ev, want, stderr.String())
					}
				}
			})
		}
	}
}

// TestSecretValuesNeverEchoed: a credential in a value that can carry
// one, a SOURCE's SAS or userinfo and each flag the table marks
// (cli.Flag.Shown: --azure-sas-token, --s3-bearer-token-command,
// --endpoint-url, --hdfs-namenode, --vercel-token-env, a URL given to -o), in every spelling (--name=V,
// --name V, -xV, -x V), is nowhere: not in the recorded command (what the
// journal records), and not when the run gets as far as using it and
// fails: not on stderr (text or JSON events), stdout, the report or
// error.json.
func TestSecretValuesNeverEchoed(t *testing.T) {
	const value = "https://user:TESTSECRET@acct.blob.core.windows.net/c?sv=1&sig=TESTSECRET"
	roots := map[string]string{"s3": "s3://bkt", "gs": "gs://bkt", "az": "az://acct/c", "vercel": "vercel://store_test", "hdfs": "hdfs://ns"}
	type run struct {
		flag, root string
		args       []string
	}
	runs := []run{{"", "az://acct/c?sv=1&sig=TESTSECRET", nil}, {"", "s3://user:TESTSECRET@bkt", nil}}
	var o options
	newFlags(&o, true).VisitAll(func(fl *pflag.Flag) {
		if cli.Described(fl).Shown == "" {
			return
		}
		root := roots["s3"]
		if own := o.owners[fl.Name]; len(own) > 0 {
			root = roots[own[0]]
		}
		runs = append(runs, run{fl.Name, root, []string{"--" + fl.Name + "=" + value}}, run{fl.Name, root, []string{"--" + fl.Name, value}})
		if fl.Shorthand != "" {
			runs = append(runs, run{fl.Name, root, []string{"-" + fl.Shorthand + value}}, run{fl.Name, root, []string{"-" + fl.Shorthand, value}})
		}
	})
	for _, r := range runs {
		o, _, _ := parseList(append([]string{r.root}, r.args...), io.Discard, command{diag: true})
		if strings.Contains(strings.Join(o.argv, " "), "TESTSECRET") {
			t.Errorf("%s %q: recorded %q", r.root, r.args, o.argv)
		}
		for _, format := range []string{logText, logJSON} {
			stderr := captureSyncStderr(t)
			dir := filepath.Join(t.TempDir(), "ds")
			report := filepath.Join(t.TempDir(), "report.json")
			args := append([]string{"--log-format", format, "-vv", "diag", "list", r.root}, r.args...)
			if r.flag != "endpoint-url" && r.root != roots["hdfs"] { // HDFS refuses it, before it reads a NameNode's address
				args = append(args, "--endpoint-url", "http://127.0.0.1:1")
			}
			if r.flag == "" || r.flag == "endpoint-url" || r.flag == "output" {
				args = append(args, "--anonymous")
			}
			if r.flag != "output" {
				args = append(args, "-o", dir)
			}
			args = append(args, "--report", report, "--max-duration", "2s")
			var stdout bytes.Buffer
			if code := conclude(dispatch(context.Background(), args, &stdout)); code == exitOK {
				t.Errorf("%s %s %q: exit 0", format, r.root, r.args)
			}
			if r.root == roots["hdfs"] && !strings.Contains(stderr.String(), "a NameNode's web address") {
				t.Errorf("%s %s %q: not refused for the NameNode's address: %s", format, r.root, r.args, stderr.String())
			}
			logs.Store(nil)
			raw, _ := os.ReadFile(report)
			errJSON, _ := os.ReadFile(filepath.Join(dir, errorName))
			for what, b := range map[string][]byte{"stderr": []byte(stderr.String()), "stdout": stdout.Bytes(), "report": raw, errorName: errJSON} {
				if bytes.Contains(b, []byte("TESTSECRET")) {
					t.Errorf("%s %s %q: %s holds the secret: %s", format, r.root, r.args, what, b)
				}
			}
		}
	}
}
