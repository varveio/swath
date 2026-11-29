// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Command s3compat checks an S3-compatible store against the S3 behaviour
// swath depends on. It plants small fixtures under a fresh prefix of a
// scratch bucket, sends listing (and a few write) requests, compares each
// answer with what S3 does, prints a verdict a check, and deletes what it
// wrote. It uses none of swath's code: requests are signed with the AWS
// SDK's SigV4 signer and sent and parsed here, so answers are judged as
// the store sent them.
//
// Run it on AWS S3 first, as the control: a check that fails there is a
// bug in the check.
//
//	go run ./bench/s3compat -endpoint https://t3.storage.dev -region auto \
//	  -bucket scratch [-versions-bucket scratch-versioned] -receipt run.json
//
// A store that cannot be written to (swath-replay) is judged on a fixture:
// -fixture FILE -root ROOT writes the keys the listing checks plant, and
// -read-only -root ROOT runs those checks against a store that holds them.
//
// A verdict is conforms, deviates (a documented rule is broken; severity
// silent, stop or minor), differs (AWS does otherwise but promises
// nothing), skipped or error. Exit status: 0, 1 if a check deviates, 2 if
// a check could not be judged, the setup failed, or the cleanup left
// objects (it names the journal to finish it with -cleanup).
package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/config"
)

type options struct {
	endpoint, region, bucket, versions, prefix string
	only, skip                                 string
	costly                                     bool
	seed                                       uint64
	receipt, journal, cleanup, fixture, root   string
	keep, list, virtualHost, recordEndpoint    bool
	readOnly                                   bool
	timeout                                    time.Duration
}

func main() {
	var o options
	flag.StringVar(&o.endpoint, "endpoint", "", "the store's S3 endpoint URL")
	flag.StringVar(&o.region, "region", "us-east-1", "the region requests are signed for")
	flag.StringVar(&o.bucket, "bucket", "", "a scratch bucket the checks write to")
	flag.StringVar(&o.versions, "versions-bucket", "", "a scratch bucket with versioning on, for the versions checks")
	flag.StringVar(&o.prefix, "prefix", "s3compat/", "the folder each run's prefix is made under")
	flag.StringVar(&o.only, "run", "", "run only these checks (comma-separated ids)")
	flag.StringVar(&o.skip, "skip", "", "skip these checks (comma-separated ids)")
	flag.BoolVar(&o.costly, "costly", false, "also run the checks that write hundreds of objects")
	flag.Uint64Var(&o.seed, "seed", 20261127, "the seed of order-random's corpus")
	flag.StringVar(&o.receipt, "receipt", "", "write the receipt (every exchange, as JSON) to this file")
	flag.StringVar(&o.journal, "journal", "", "the journal of the run's writes (default s3compat-RUN.journal)")
	flag.StringVar(&o.cleanup, "cleanup", "", "delete what an earlier run's journal records, and exit")
	flag.BoolVar(&o.keep, "keep", false, "leave the run's objects in place")
	flag.StringVar(&o.fixture, "fixture", "", "write the keys the checks that only list would plant under -root, as a swath-replay .tsv fixture, and exit")
	flag.BoolVar(&o.readOnly, "read-only", false, "the store already holds -fixture's keys under -root: write nothing, skip the checks that write")
	flag.StringVar(&o.root, "root", "", "the run's prefix, with -fixture and -read-only (default: a fresh one under -prefix)")
	flag.BoolVar(&o.list, "list", false, "print the checks and exit")
	flag.BoolVar(&o.virtualHost, "virtual-host", false, "address the bucket in the host name, not the path")
	flag.BoolVar(&o.recordEndpoint, "record-endpoint", false, "record the endpoint host as given (default: account-like labels masked)")
	flag.DurationVar(&o.timeout, "timeout", 30*time.Second, "how long a request may take")
	flag.Parse()
	os.Exit(o.main(os.Stdout))
}

func (o *options) main(w io.Writer) int {
	checks, err := o.selected()
	if err != nil {
		return fail(err)
	}
	if o.list {
		printCatalogue(w, catalogue(o.seed))
		return 0
	}
	if (o.fixture != "" || o.readOnly) && (o.root == "" || !strings.HasSuffix(o.root, "/")) {
		return fail(fmt.Errorf("-fixture and -read-only need -root, a folder ending in /"))
	}
	if o.fixture != "" {
		n, err := writeFixture(o.fixture, o.root, checks)
		if err != nil {
			return fail(err)
		}
		fmt.Fprintf(w, "%d keys under %s in %s\n", n, o.root, o.fixture)
		return 0
	}
	if o.endpoint == "" || o.bucket == "" {
		return fail(fmt.Errorf("-endpoint and -bucket are required (see -h)"))
	}
	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	stores, creds, err := o.stores(ctx)
	if err != nil {
		return fail(err)
	}
	if o.cleanup != "" {
		es, err := readJournal(o.cleanup)
		if err != nil {
			return fail(err)
		}
		left := cleanup(context.Background(), stores, es)
		for _, l := range left {
			fmt.Fprintln(w, "left:", l)
		}
		fmt.Fprintf(w, "cleaned up %s: %d entries, %d left\n", o.cleanup, len(es), len(left))
		return map[bool]int{true: 0, false: 2}[len(left) == 0]
	}

	var rnd [2]byte
	rand.Read(rnd[:])
	started := time.Now()
	root, err := runRoot(o.prefix, started, binary.BigEndian.Uint16(rnd[:]))
	if err != nil {
		return fail(err)
	}
	if o.readOnly {
		root = o.root
	}
	jpath := o.journal
	if jpath == "" {
		jpath = "s3compat-" + strings.ReplaceAll(strings.TrimSuffix(strings.TrimPrefix(root, o.prefix), "/"), "/", "-") + ".journal"
	}
	var j *journal
	if !o.readOnly {
		if j, err = createJournal(jpath); err != nil {
			return fail(err)
		}
		defer j.close()
	}

	u, _ := url.Parse(o.endpoint)
	r := &runner{bucket: stores["bucket"], vers: stores["versions"], root: root, j: j,
		scrub: scrubber(creds.AccessKeyID, account.FindAllString(u.Host, -1)), timeout: o.timeout}
	if o.readOnly {
		r.planted = func([]string) error { return nil }
		jpath = "none (-read-only)"
	}
	fmt.Fprintf(w, "s3compat %s: %s bucket %s, prefix %s, journal %s\n", buildVersion(), redactHost(u.Scheme, u.Host, o.recordEndpoint), o.bucket, root, jpath)
	if err := r.preflight(ctx); err != nil {
		return fail(err)
	}
	results := r.run(ctx, checks)
	interrupted := ctx.Err() != nil

	var left []string
	if !o.keep && !o.readOnly {
		es, err := readJournal(jpath)
		if err != nil {
			return fail(err)
		}
		cctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute) // also after an interrupt
		left = cleanup(cctx, stores, es)
		cancel()
	}
	rc := &receipt{Tool: "s3compat", Version: buildVersion(), Started: started, Endpoint: redactHost(u.Scheme, u.Host, o.recordEndpoint),
		Region: o.region, Bucket: o.bucket, Versions: o.versions, Prefix: root, Results: results, Leftovers: left}
	for _, res := range results {
		rc.Puts += res.Puts
		rc.Requests += res.Requests
	}
	rc.summary(w)
	if interrupted {
		fmt.Fprintln(w, "interrupted: the remaining checks were not run")
	}
	for _, l := range left {
		fmt.Fprintln(w, "left:", l)
	}
	if len(left) > 0 {
		fmt.Fprintf(w, "finish the cleanup with: s3compat -endpoint %s -bucket %s -cleanup %s\n", o.endpoint, o.bucket, jpath)
	} else if !o.keep && !o.readOnly {
		os.Remove(jpath)
	}
	if o.receipt != "" {
		if err := rc.write(o.receipt); err != nil {
			return fail(err)
		}
	}
	return exit(results, left, interrupted)
}

// selected is the catalogue narrowed by -run, -skip and -costly.
func (o *options) selected() ([]check, error) {
	all := catalogue(o.seed)
	ids := func(s string) ([]string, error) {
		if s == "" {
			return nil, nil
		}
		out := strings.Split(s, ",")
		for _, id := range out {
			if !slices.ContainsFunc(all, func(c check) bool { return c.id == id }) {
				return nil, fmt.Errorf("no check %q (see -list)", id)
			}
		}
		return out, nil
	}
	only, err := ids(o.only)
	if err != nil {
		return nil, err
	}
	skip, err := ids(o.skip)
	if err != nil {
		return nil, err
	}
	var out []check
	for _, c := range all {
		switch {
		case slices.Contains(skip, c.id):
		case len(only) > 0:
			if slices.Contains(only, c.id) {
				out = append(out, c)
			}
		case c.costly && !o.costly:
		default:
			out = append(out, c)
		}
	}
	return out, nil
}

// stores builds the stores the run uses and the credentials they sign
// with (the AWS SDK's default chain: environment, shared files).
func (o *options) stores(ctx context.Context) (map[string]*store, aws.Credentials, error) {
	u, err := url.Parse(o.endpoint)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, aws.Credentials{}, fmt.Errorf("-endpoint %q: not a URL", o.endpoint)
	}
	cfg, err := config.LoadDefaultConfig(ctx, config.WithRegion(o.region))
	if err != nil {
		return nil, aws.Credentials{}, err
	}
	creds, err := cfg.Credentials.Retrieve(ctx)
	if err != nil {
		return nil, aws.Credentials{}, fmt.Errorf("credentials: %w", err)
	}
	signer := v4.NewSigner(func(s *v4.SignerOptions) { s.DisableURIPathEscaping = true })
	mk := func(name, bucket string) *store {
		return &store{name: name, http: httpClient(o.timeout), signer: signer, creds: cfg.Credentials, endpoint: u,
			region: o.region, bucket: bucket, virtualHost: o.virtualHost}
	}
	stores := map[string]*store{"bucket": mk("bucket", o.bucket)}
	if o.versions != "" {
		stores["versions"] = mk("versions", o.versions)
	}
	return stores, creds, nil
}

func printCatalogue(w io.Writer, checks []check) {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tBASIS\tRULE\tSEEN")
	for _, c := range checks {
		basis := string(c.basis)
		if c.versions {
			basis += ", versions"
		}
		if c.costly {
			basis += ", -costly"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", c.id, basis, c.rule, c.seen)
	}
	tw.Flush()
}

func fail(err error) int {
	fmt.Fprintln(os.Stderr, "s3compat:", err)
	return 2
}
