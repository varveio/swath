// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Command fieldtest checks that swath lists a real object store exactly
// right, against a known corpus in a bucket of the caller's
// (docs/internals/fieldtest.md).
//
//	fieldtest plan s3://BUCKET/PREFIX -store KIND
//	                 what a fill writes and a check asks; sends nothing
//	fieldtest fill s3://BUCKET/PREFIX -store KIND -record FILE
//	                 write the corpus under PREFIX, which must be empty, and the fill record
//	fieldtest check s3://BUCKET/PREFIX -store KIND -record FILE -swath BIN [-out DIR] [-verify-store]
//	                 list it with BIN and compare with the record
//
// It exits 0 when done, or when the check passed; 1 when the fill stopped
// after its first request or the check failed; 2 when it was refused before
// it sent the store any, the check is incomplete, which says nothing of
// swath, or a check that passed could not write its report.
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

const usage = `usage: fieldtest plan s3://BUCKET/PREFIX -store KIND
       fieldtest fill s3://BUCKET/PREFIX -store KIND -record FILE [options]
       fieldtest check s3://BUCKET/PREFIX -store KIND -record FILE -swath BIN [-out DIR] [-verify-store] [options]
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
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return 2
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprint(stderr, usage)
		fs.PrintDefaults()
	}
	var kind, endpoint, region, owner, record, bin, dir string
	var verify bool
	fs.StringVar(&kind, "store", "", "the `KIND` of store the bucket is on")
	switch args[0] {
	case "check":
		fs.StringVar(&bin, "swath", "", "the swath binary to check")
		fs.StringVar(&dir, "out", "", "an empty or absent directory for the report and what it rests on")
		fs.BoolVar(&verify, "verify-store", false, "first compare the store itself with the record")
		fallthrough
	case "fill":
		fs.StringVar(&record, "record", "", "the fill record: fill writes it, check reads it")
		fs.StringVar(&endpoint, "endpoint-url", "", "the store's endpoint, for the tool and for swath (default: as the AWS SDK finds it)")
		fs.StringVar(&region, "s3-region", "", "the bucket's region, for the tool and for swath (default: as the AWS SDK finds it, else us-east-1)")
		fs.StringVar(&owner, "expected-bucket-owner", "", "the account `ID` that must own the bucket, sent with the tool's own requests")
	case "plan":
	default:
		fmt.Fprint(stderr, usage)
		return 2
	}
	var where []string
	for rest := args[1:]; ; { // options may stand on either side of the argument
		if err := fs.Parse(rest); err != nil {
			return 2
		}
		if fs.NArg() == 0 {
			break
		}
		where, rest = append(where, fs.Arg(0)), fs.Args()[1:]
	}
	if len(where) != 1 {
		return refuse(fmt.Errorf("want one s3://BUCKET/PREFIX, got %d", len(where)))
	}
	k, err := lookup(kind)
	if err != nil {
		return refuse(err)
	}
	s, err := siteAt(where[0], k)
	if err != nil {
		return refuse(err)
	}
	if args[0] == "plan" {
		plan(s, stdout)
		return 0
	}

	switch {
	case record == "":
		return refuse(errors.New("-record names the fill record"))
	case args[0] == "check" && bin == "":
		return refuse(errors.New("-swath names the binary to check"))
	case args[0] == "check" && owner != "" && !verify:
		return refuse(errors.New("-expected-bucket-owner has no effect without -verify-store: swath sends none"))
	}
	s.endpoint, s.region, s.owner = endpoint, region, owner
	ctx, cancel := s.timed(ctx, args[0])
	defer cancel()
	if err := s.resolve(ctx); err != nil {
		if ctx.Err() != nil {
			err = fmt.Errorf("%w: %w", context.Cause(ctx), err)
		}
		return refuse(err)
	}
	at := s.endpoint
	if at == "" {
		at = "the provider's own endpoint"
	}
	fmt.Fprintf(stdout, "%s at %s, region %s\n", s.source(), at, s.region)
	if args[0] == "fill" {
		if err := fill(ctx, s, record, stdout); err != nil {
			var before notBegun
			if errors.As(err, &before) {
				return refuse(err)
			}
			fmt.Fprintf(stderr, "fieldtest: %v\n", err)
			return 1
		}
		return 0
	}
	r, err := check(ctx, s, bin, record, dir, verify)
	if r == nil {
		return refuse(err)
	}
	for _, c := range r.Runs {
		fmt.Fprintf(stdout, "%-10s  %-10s  %5d rows  %4d requests  %s\n", c.Case, c.Verdict, c.Rows, c.Requests, c.Reason)
		if c.differences != nil {
			for _, line := range c.Sample {
				fmt.Fprintln(stdout, " ", line)
			}
		}
	}
	fmt.Fprintf(stdout, "%s: %s, %d of %d requests; the report is in %s\n", s.source(), r.Verdict, r.Requests, r.Cap, r.dir)
	code := map[string]int{pass: 0, fail: 1, incomplete: 2}[r.Verdict]
	if err != nil {
		fmt.Fprintf(stderr, "fieldtest: %v\n", err)
		if code == 0 {
			code = 2 // a pass that nothing tells of
		}
	}
	return code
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

// plan prints, without a request, what a fill of s writes and what a check asks.
func plan(s site, out io.Writer) {
	accept, refuse := s.objects()
	fmt.Fprintf(out, "store %s: %s\ncorpus sha256 %s\n\n", s.kind, s.source(), s.digest())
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
	for _, suite := range suites {
		answer := "accept"
		if r, ok := s.refuses[suite.name]; ok {
			answer = r.String()
		} else if why, ok := s.without[suite.name]; ok {
			answer = "not written: " + why
		}
		fmt.Fprintf(out, "%5d  %-22s %s\n", count[suite.name], suite.name, answer)
	}
	writes, lists := s.fillRequests()
	pages := lists - 1
	fmt.Fprintf(out, "\nobjects kept   %d, one version each, %d bytes, storage class %s, %d as one-part uploads\n", len(accept), bytes, standard, multipart)
	fmt.Fprintf(out, "fill requests  %d writes and %d lists; cap %d\n", writes, lists, s.caps.fillRequests)
	fmt.Fprintf(out, "check requests at least %d lists (%d pages in each of 3 runs, and a refused one); cap %d\n", 3*pages+1, pages, s.caps.checkRequests)
}

// fillRequests is what a fill that meets nothing unexpected sends.
func (s site) fillRequests() (writes, lists int) {
	accept, refuse := s.objects()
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
