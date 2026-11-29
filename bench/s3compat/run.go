// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
)

// runner runs checks against a bucket and, for the versions checks, a
// versioned bucket.
type runner struct {
	bucket, vers *store // vers may be nil
	root         string // the run's prefix
	j            *journal
	scrub        func(exchange) exchange
	timeout      time.Duration
	// planted, if set, runs the checks on fixtures the store already holds
	// (T.planted); the checks that write are skipped.
	planted func(keys []string) error
}

// run runs the checks in order and returns their results. A check that
// needs the versioned bucket when there is none is skipped; one the
// context ends is not run.
func (r *runner) run(ctx context.Context, checks []check) []*result {
	var out []*result
	for _, c := range checks {
		if ctx.Err() != nil {
			break
		}
		res := &result{ID: c.id, Rule: c.rule, Basis: c.basis, Verdict: conforms}
		out = append(out, res)
		switch {
		case c.writes && r.planted != nil:
			res.Verdict, res.Error = skipped, "writes objects: not in a read-only run"
			continue
		case c.versions && r.vers == nil:
			res.Verdict, res.Error = skipped, "needs -versions-bucket"
			continue
		}
		t := &T{ctx: ctx, bucket: r.bucket, vers: r.vers, prefix: r.root + c.id + "/", res: res, j: r.j, scrub: r.scrub, planted: r.planted}
		err := c.run(t)
		switch {
		case errors.Is(err, errPlanted):
			out = out[:len(out)-1]
		case errors.Is(err, errTimeout):
			t.deviate(stop, "a request got no answer within %s: %v", r.timeout, err)
		case err != nil:
			res.Verdict, res.Error = failed, err.Error()
		}
	}
	return out
}

// preflight checks that the bucket answers a listing of the run's prefix,
// and that the versioned bucket, if given, has versioning on.
func (r *runner) preflight(ctx context.Context) error {
	t := &T{ctx: ctx, bucket: r.bucket, prefix: r.root, res: &result{}, j: r.j, scrub: r.scrub}
	p, err := t.list(listQuery{Prefix: r.root, MaxKeys: 1})
	if err != nil {
		return fmt.Errorf("bucket %s: %w", r.bucket.bucket, err)
	}
	switch {
	case r.planted == nil && len(p.Keys) > 0:
		return fmt.Errorf("bucket %s: the run's prefix %q already holds objects", r.bucket.bucket, r.root)
	case r.planted != nil && len(p.Keys) == 0:
		return fmt.Errorf("bucket %s: -read-only, but %q holds no fixture (write one with -fixture)", r.bucket.bucket, r.root)
	}
	if r.vers == nil {
		return nil
	}
	resp, err := r.vers.send(ctx, &request{Method: http.MethodGet, Query: [][2]string{{"versioning", ""}}})
	if err != nil {
		return fmt.Errorf("versions bucket %s: %w", r.vers.bucket, err)
	}
	if resp.Status != http.StatusOK || !strings.Contains(string(resp.Body), "<Status>Enabled</Status>") {
		return fmt.Errorf("versions bucket %s: versioning is not on (%d)", r.vers.bucket, resp.Status)
	}
	return nil
}

// exit is the process's exit status for results: 2 if a check could not
// be judged or the cleanup left objects, else 1 if one deviates, else 0.
func exit(results []*result, leftovers []string, interrupted bool) int {
	switch {
	case interrupted, len(leftovers) > 0, slices.ContainsFunc(results, func(r *result) bool { return r.Verdict == failed }):
		return 2
	case slices.ContainsFunc(results, func(r *result) bool { return r.Verdict == deviates }):
		return 1
	}
	return 0
}

// account matches a 32-hex host label (an R2 account id) and the like.
var account = regexp.MustCompile(`\b[0-9a-f]{32}\b`)

// secretElements are the fields of S3 answers that echo the request's
// signing material or the caller's identity.
var secretElements = regexp.MustCompile(`(?s)<(AWSAccessKeyId|StringToSign|StringToSignBytes|CanonicalRequest|CanonicalRequestBytes|SignatureProvided|HostId|ID|DisplayName)>.*?</(AWSAccessKeyId|StringToSign|StringToSignBytes|CanonicalRequest|CanonicalRequestBytes|SignatureProvided|HostId|ID|DisplayName)>`)

// redactHost is the endpoint as a receipt records it: scheme and host,
// with account-like labels masked unless keep.
func redactHost(scheme, host string, keep bool) string {
	if !keep {
		host = account.ReplaceAllString(host, "ACCOUNT")
	}
	return scheme + "://" + host
}

// scrubber removes from a recorded exchange what identifies the caller:
// signing echoes, owner ids, the access key id and the endpoint host's
// account-like labels (ids), wherever they appear.
func scrubber(accessKey string, ids []string) func(exchange) exchange {
	return func(e exchange) exchange {
		if e.Base64 {
			return e
		}
		b := secretElements.ReplaceAllString(e.Body, "<$1>REDACTED</$1>")
		for _, s := range append([]string{accessKey}, ids...) {
			if len(s) >= 16 { // a real key id or account id; a shorter string would scrub ordinary text
				b = strings.ReplaceAll(b, s, "REDACTED")
			}
		}
		e.Body = b
		return e
	}
}

// writeFixture writes the keys the checks would plant under root as a
// fixture for a store that cannot be written to (swath-replay's .tsv: one
// object a line, empty, percent-escaped), and returns how many.
func writeFixture(path, root string, checks []check) (int, error) {
	var keys []string
	r := &runner{root: root, scrub: func(e exchange) exchange { return e },
		planted: func(ks []string) error { keys = append(keys, ks...); return errPlanted }}
	for _, res := range r.run(context.Background(), checks) {
		if res.Verdict == failed {
			return 0, fmt.Errorf("%s: %s", res.ID, res.Error)
		}
	}
	slices.Sort(keys)
	keys = slices.Compact(keys)
	var b strings.Builder
	b.WriteString("# key\tsize\tlast_modified_us\tetag (swath-replay's TSV fixture)\n")
	now := time.Now().UnixMicro()
	for _, k := range keys {
		fmt.Fprintf(&b, "%s\t0\t%d\t%%22d41d8cd98f00b204e9800998ecf8427e%%22\n", escape(k, true), now)
	}
	return len(keys), os.WriteFile(path, []byte(b.String()), 0o644)
}
