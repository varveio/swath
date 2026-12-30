// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// A target is one store the corpus stands on. The table below is the whole
// list: no flag or environment variable names another endpoint or bucket.
type target struct {
	name     string
	endpoint string // "": AWS's own for region
	region   string
	bucket   string // "": not provisioned yet; only plan works
	// owned: the credentials' environment names the account that must own
	// the bucket, and fill sends it with every request.
	owned bool
	// revision is the prefix the corpus stands under, without its '/'. A
	// fill that did not finish, and any change to the corpus, needs the next.
	revision string
	refuses  map[string]refusal // suites the store must refuse, and how
	without  map[string]string  // suites not written, and why
	caps     caps
}

// refusal is the one answer that counts as the store's refusal of a key.
type refusal struct {
	status int
	code   string
}

func (r refusal) String() string { return fmt.Sprintf("refuse %d %s", r.status, r.code) }

// caps are the hard limits of one invocation.
type caps struct {
	fillRequests  int64 // HTTP requests, retries included; only the abort of an upload may pass it
	fillBytes     int64 // of object bodies
	fillWorkers   int
	fillRetries   int           // of one object's write, after a throttle only
	retryWait     time.Duration // before the first retry; doubled for each next
	fillTime      time.Duration
	checkRequests int64 // HTTP requests over all of a check's runs (see checker.swath)
	checkTime     time.Duration
}

// s3Caps leaves a fill of the corpus (about 3,150 requests, 6 MB) and a
// check of it (about 650 requests in a run against MinIO on 2026-12-30)
// some room.
var s3Caps = caps{
	fillRequests: 4000, fillBytes: 16 << 20, fillWorkers: 16, fillRetries: 5, retryWait: 200 * time.Millisecond, fillTime: 10 * time.Minute,
	checkRequests: 2000, checkTime: 10 * time.Minute,
}

var targets = []target{
	// No refusals: S3 documents none for these keys. The first fill proves
	// that or stops.
	{name: "aws", owned: true, revision: "r1", caps: s3Caps},
}

func lookup(name string) (target, error) {
	var names []string
	for _, t := range targets {
		if t.name == name {
			return t, nil
		}
		names = append(names, t.name)
	}
	return target{}, fmt.Errorf("no target %q: the targets are %s", name, strings.Join(names, ", "))
}

// prefix is the corpus's root in the bucket.
func (t target) prefix() string { return t.revision + "/" }

// next says how to fill again after a fill that did not finish. What it
// wrote is never completed or overwritten: on a versioned bucket that would
// leave a history the record does not tell of.
func (t target) next() string {
	return fmt.Sprintf("revision %s of target %s is spent: give it the next one in targets.go", t.revision, t.name)
}

// objects is the corpus on this target: what it is to accept and what it is
// to refuse, each in key order.
func (t target) objects() (accept, refuse []object) {
	for _, o := range corpus(t.revision) {
		if _, ok := t.without[o.suite]; ok {
			continue
		}
		if _, ok := t.refuses[o.suite]; ok {
			// One PutObject, whose answer is the refusal: an upload would ask
			// with another request.
			o.multipart = false
			refuse = append(refuse, o)
		} else {
			accept = append(accept, o)
		}
	}
	return accept, refuse
}

// digest identifies what a fill of this target writes and expects: every
// object with its size, how it is written and what the store is to answer.
func (t target) digest() string {
	h := sha256.New()
	accept, refuse := t.objects()
	for _, o := range slices.Concat(accept, refuse) {
		answer := "accept"
		if r, ok := t.refuses[o.suite]; ok {
			answer = r.String()
		}
		fmt.Fprintf(h, "%q %d %t %s\n", o.key, o.size, o.multipart, answer)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// recordPath is where the target's fill record is by default, relative to
// the repository's root.
func (t target) recordPath() string {
	return filepath.Join("bench", "fieldtest", "records", t.name+"-"+t.revision+".jsonl")
}

// Credential roles. A lister may list the corpus bucket and nothing else; a
// filler writes it, and only the owner runs one.
const (
	lister = "lister"
	filler = "filler"
)

// credentials are one role's on one target.
type credentials struct {
	id, secret string
	account    string // that must own the bucket; "" unless the target is owned
}

// credentialsFor reads the role's credentials from the environment (env/
// names the variables) and nothing else of the host's: no profile, no shared
// file, no metadata server, and no AWS_SESSION_TOKEN, which would be another
// login's: a target's keys are static. The environment must say it is this target's and
// this role's, so that a filler's never serves a check.
func (t target) credentialsFor(role string) (credentials, error) {
	if t.bucket == "" {
		return credentials{}, fmt.Errorf("target %s has no bucket yet: only plan works", t.name)
	}
	for _, v := range []struct{ name, want string }{{"SWATH_FIELDTEST_TARGET", t.name}, {"SWATH_FIELDTEST_ROLE", role}} {
		if got := os.Getenv(v.name); got != v.want {
			return credentials{}, fmt.Errorf("%s is %q, want %q: run with the environment of bench/fieldtest/env/%s-%s.env.tpl", v.name, got, v.want, t.name, role)
		}
	}
	c := credentials{id: os.Getenv("AWS_ACCESS_KEY_ID"), secret: os.Getenv("AWS_SECRET_ACCESS_KEY")}
	if c.id == "" || c.secret == "" {
		return credentials{}, errors.New("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are not both set")
	}
	if t.owned {
		if c.account = os.Getenv("SWATH_FIELDTEST_ACCOUNT"); c.account == "" {
			return credentials{}, errors.New("SWATH_FIELDTEST_ACCOUNT, the account that must own the bucket, is not set")
		}
	}
	return c, nil
}
