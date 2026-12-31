// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Command fieldtest checks that swath lists a real object store exactly
// right, against known objects in a bucket of the caller's: the corpus that a
// fill writes, or what a manifest tells of
// (docs/internals/fieldtest.md).
//
//	fieldtest plan SOURCE -store KIND [-keys]
//	                 what a fill writes and a check asks, or every object of
//	                 it as a line of JSON; sends nothing
//	fieldtest fill SOURCE -store KIND
//	                 write the corpus under SOURCE's prefix; again, to go on after a stop
//	fieldtest check SOURCE -store KIND -swath BIN [-manifest FILE] [-filled FROM/TO]
//	                [-anonymous=false] [-out DIR]
//	                 list it with BIN and compare with the corpus, or with the
//	                 objects that FILE holds, in the lines of plan -keys
//
// SOURCE is what swath takes: s3://BUCKET/PREFIX, gs://BUCKET/PREFIX or
// az://ACCOUNT/CONTAINER/PREFIX.
//
// It exits 0 when done, or when the check passed; 1 when the fill did not come
// to its end, whether or not it began, or the check failed; 2 when the command
// line was refused, a check could not begin or is incomplete, which says
// nothing of swath, or a check that passed could not write its report.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	azlog "github.com/Azure/azure-sdk-for-go/sdk/azcore/log"

	"github.com/varveio/swath/objfile"
)

const usage = `usage: fieldtest plan SOURCE -store KIND [-keys]
       fieldtest fill SOURCE -store KIND [options]
       fieldtest check SOURCE -store KIND -swath BIN [-manifest FILE] [-filled FROM/TO] [-anonymous=false] [-out DIR] [options]
SOURCE: s3://BUCKET/PREFIX, gs://BUCKET/PREFIX or az://ACCOUNT/CONTAINER/PREFIX
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := command(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func command(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	azlog.SetListener(nil) // the Azure SDK's log quotes request URLs, a SAS included
	complain := func(err error) { fmt.Fprintf(stderr, "fieldtest: %v\n", objfile.RedactError(err)) }
	refuse := func(err error) int {
		complain(err)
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
	var kind, endpoint, region, filled, bin, dir, manifest string
	var keys, anonymous bool
	fs.StringVar(&kind, "store", "", "the `KIND` of store the bucket is on")
	switch args[0] {
	case "check":
		fs.StringVar(&bin, "swath", "", "the swath binary to check")
		fs.StringVar(&dir, "out", "", "an empty or absent directory for the report and what it rests on")
		fs.StringVar(&filled, "filled", "", "when the objects were written, `FROM/TO` as the fill prints it (default: any time up to now)")
		fs.Func("manifest", "compare with the objects in this `FILE`, in the lines of plan -keys, and not with the corpus", func(path string) error {
			if manifest = path; path == "" {
				return errors.New("no file is named") // and the corpus is not meant
			}
			return nil
		})
		fs.BoolVar(&anonymous, anonymousCase, true, "also check that a listing without credentials is refused; false for a public bucket")
		fallthrough
	case "fill":
		fs.StringVar(&endpoint, "endpoint-url", "", "the store's endpoint, for the tool and for swath (default: the provider's own)")
		fs.StringVar(&region, "s3-region", "", "the bucket's region, for the tool and for swath (default: auto for r2, else as the AWS SDK finds it, else us-east-1)")
	case "plan":
		fs.BoolVar(&keys, "keys", false, "print each object of the corpus instead, as a JSON line of its key, size and MD5")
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
		return refuse(fmt.Errorf("want one SOURCE, got %d", len(where)))
	}
	k, err := lookup(kind)
	if err != nil {
		return refuse(err)
	}
	siteOn := siteAt
	if manifest != "" {
		siteOn = locate
	}
	s, err := siteOn(where[0], k)
	if err != nil {
		return refuse(err)
	}
	if args[0] == "plan" {
		if !keys {
			plan(s, stdout)
		} else if err := printKeys(s, stdout); err != nil {
			return refuse(err)
		}
		return 0
	}

	if args[0] == "check" && bin == "" {
		return refuse(errors.New("-swath names the binary to check"))
	}
	when, err := parseWindow(filled)
	if err != nil {
		return refuse(err)
	}
	if err := s.reach(endpoint, region); err != nil {
		return refuse(err)
	}
	o := checkOptions{bin: bin, dir: dir, when: when, skipsAnonymous: !anonymous}
	if manifest != "" {
		if o.want, err = s.manifest(manifest); err != nil {
			return refuse(err)
		}
	} else if args[0] == "check" {
		o.want = s.expectation()
	}
	ctx, cancel := s.timed(ctx, args[0])
	defer cancel()
	if args[0] == "fill" {
		if err := fill(ctx, s, stdout); err != nil {
			complain(err)
			return 1
		}
		return 0
	}
	r, err := check(ctx, s, o)
	if r == nil {
		return refuse(err)
	}
	fmt.Fprintf(stdout, "held to %s\n", r.Expected)
	verdict := r.Verdict
	for _, c := range r.Runs {
		if c.Verdict == skipped {
			verdict += " without the " + c.Case + " case"
		}
		fmt.Fprintf(stdout, "%-10s  %-10s  %5d rows  %4d requests  %s\n", c.Case, c.Verdict, c.Rows, c.Requests, c.Reason)
		if c.differences != nil {
			for _, line := range c.Sample {
				fmt.Fprintln(stdout, " ", line)
			}
		}
	}
	fmt.Fprintf(stdout, "%s: %s, %d of %d requests; the report is in %s\n", s.source(), verdict, r.Requests, r.Cap, r.dir)
	code := map[string]int{pass: 0, fail: 1, incomplete: 2}[r.Verdict]
	if err != nil {
		complain(err)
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

// printKeys prints the corpus of s for other programs' tests: a JSON object a
// line, in unsigned byte order of the key. JSON, as a key may hold line breaks.
func printKeys(s site, out io.Writer) error {
	b := bufio.NewWriter(out)
	enc := json.NewEncoder(b)
	enc.SetEscapeHTML(false)
	for _, r := range s.expectation().rows {
		if err := enc.Encode(struct {
			Key  string `json:"key"`
			Size int64  `json:"size"`
			MD5  string `json:"md5"`
		}{r.key, r.size, r.md5}); err != nil {
			return err
		}
	}
	return b.Flush()
}

// plan prints, without a request, what a fill of s writes and what a check asks.
func plan(s site, out io.Writer) {
	fmt.Fprintf(out, "store %s: %s\n%s\n\n", s.kind, s.source(), s.expectation())
	objects, count := s.objects(), map[string]int{}
	for _, o := range objects {
		count[o.suite]++
	}
	for _, suite := range suites {
		what := suite.what
		if why, ok := s.without[suite.name]; ok {
			what = "not written: " + why
		}
		fmt.Fprintf(out, "%5d  %-22s %s\n", count[suite.name], suite.name, what)
	}
	pages := (len(objects) + 999) / 1000 // of 1,000 keys
	fmt.Fprintf(out, "\nobjects kept   %d, %d bytes\n", len(objects), size(objects))
	fmt.Fprintf(out, "fill requests  %d writes, a read for each object there already, and at most %d retries of either\n", len(objects), s.caps.fillRetries)
	fmt.Fprintf(out, "check requests at least %d lists (%d pages in each of 3 runs, and a refused one); cap %d\n", 3*pages+1, pages, s.caps.checkRequests)
}
