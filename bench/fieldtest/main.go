// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Command fieldtest checks that swath lists real object stores exactly right,
// against a corpus that stands in each of them (docs/internals/fieldtest.md).
//
//	fieldtest plan TARGET                     what a fill writes and a check asks, offline
//	fieldtest fill TARGET [-record FILE]      write the corpus and its fill record (a filler's credentials)
//	fieldtest check TARGET -swath BIN [-record FILE] [-out DIR] [-verify-store]
//	                                          list it with BIN and compare (a lister's credentials)
//
// It exits 0 when done, or when the check passed; 1 when the fill stopped
// after its first request or the check failed; 2 when it was refused before
// it sent any or the check is incomplete, which says nothing of swath.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
)

const usage = `usage: fieldtest plan TARGET
       fieldtest fill TARGET [-record FILE]
       fieldtest check TARGET -swath BIN [-record FILE] [-out DIR] [-verify-store]
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := command(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func command(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	refuse := func(err error) int {
		fmt.Fprintf(stderr, "fieldtest: %v\n", err)
		return 2
	}
	if len(args) < 2 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	t, err := lookup(args[1])
	if err != nil {
		return refuse(err)
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, usage) }
	var record, bin, dir string
	var verify bool
	switch args[0] {
	case "check":
		fs.StringVar(&bin, "swath", "", "the swath binary to check")
		fs.StringVar(&dir, "out", "", "an empty or absent directory for the report and what it rests on")
		fs.BoolVar(&verify, "verify-store", false, "first compare the store itself with the record")
		fallthrough
	case "fill":
		fs.StringVar(&record, "record", t.recordPath(), "the fill record")
	case "plan":
	default:
		fmt.Fprint(stderr, usage)
		return 2
	}
	if err := fs.Parse(args[2:]); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		return refuse(fmt.Errorf("unexpected argument %q", fs.Arg(0)))
	}

	switch args[0] {
	case "plan":
		plan(t, stdout)
		return 0
	case "fill":
		c, err := t.credentialsFor(filler)
		if err != nil {
			return refuse(err)
		}
		if err := fill(ctx, t, c, record, stdout); err != nil {
			var before notBegun
			if errors.As(err, &before) {
				return refuse(err)
			}
			fmt.Fprintf(stderr, "fieldtest: %v\n", err)
			return 1
		}
		return 0
	}
	if bin == "" {
		return refuse(fmt.Errorf("-swath names the binary to check"))
	}
	c, err := t.credentialsFor(lister)
	if err != nil {
		return refuse(err)
	}
	r, err := check(ctx, t, c, bin, record, dir, verify)
	if err != nil {
		return refuse(err)
	}
	for _, c := range r.Runs {
		fmt.Fprintf(stdout, "%-10s  %-10s  %5d rows  %4d requests  %s\n", c.Case, c.Verdict, c.Rows, c.Requests, c.Reason)
		if c.differences != nil {
			for _, s := range c.Sample {
				fmt.Fprintln(stdout, " ", s)
			}
		}
	}
	fmt.Fprintf(stdout, "%s %s: %s, %d of %d requests; the report is in %s\n", t.name, t.revision, r.Verdict, r.Requests, r.Cap, r.dir)
	return map[string]int{pass: 0, fail: 1, incomplete: 2}[r.Verdict]
}

// emptyDir is dir as an absolute path, made if absent, or a new temporary
// directory for "".
func emptyDir(dir string) (string, error) {
	if dir == "" {
		return os.MkdirTemp("", "swath-fieldtest-check-")
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	e, err := os.ReadDir(dir)
	if err == nil && len(e) > 0 {
		err = fmt.Errorf("%s is not empty", dir)
	}
	return dir, err
}

// plan prints, without a request, what a fill of t writes and what a check asks.
func plan(t target, out io.Writer) {
	accept, refuse := t.objects()
	where := "s3://" + t.bucket + "/" + t.prefix()
	if t.bucket == "" {
		where = "not provisioned: fill and check refuse"
	}
	fmt.Fprintf(out, "target %s, revision %s: %s\ncorpus sha256 %s\n\n", t.name, t.revision, where, t.digest())
	count := map[string]int{}
	var bytes int64
	var multipart int
	for _, o := range accept {
		count[o.suite]++
		bytes += o.size
		if o.multipart {
			multipart++
		}
	}
	for _, o := range refuse {
		count[o.suite]++
	}
	for _, s := range suites {
		answer := "accept"
		if r, ok := t.refuses[s.name]; ok {
			answer = r.String()
		} else if why, ok := t.without[s.name]; ok {
			answer = "not written: " + why
		}
		fmt.Fprintf(out, "%5d  %-22s %s\n", count[s.name], s.name, answer)
	}
	writes, lists := t.fillRequests()
	pages := lists - 1
	fmt.Fprintf(out, "\nobjects kept   %d, one version each, %d bytes, storage class %s, %d as one-part uploads\n", len(accept), bytes, standard, multipart)
	fmt.Fprintf(out, "fill requests  %d writes and %d lists; cap %d\n", writes, lists, t.caps.fillRequests)
	fmt.Fprintf(out, "check requests at least %d lists (%d pages in each of 3 runs, and a refused one); cap %d\n", 3*pages+1, pages, t.caps.checkRequests)
}

// fillRequests is what a fill that meets nothing unexpected sends.
func (t target) fillRequests() (writes, lists int) {
	accept, refuse := t.objects()
	writes = len(accept) + len(refuse)
	for _, o := range accept {
		if o.multipart {
			writes += 2 // an upload is three requests
		}
	}
	// A page of the read-back holds 1,000 keys; the first list finds the
	// prefix empty.
	return writes, (len(accept)+999)/1000 + 1
}
