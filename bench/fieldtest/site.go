// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// A store is a kind of store: which of the corpus's keys it takes, and what
// one command may ask of it. It says nothing of any bucket.
type store struct {
	kind    string
	refuses map[string]refusal // suites the store must refuse, and how
	without map[string]string  // suites not written, and why
	caps    caps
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

// stores are the kinds that -store takes.
var stores = []store{
	// No refusals: S3 documents none for these keys. The first fill proves
	// that or stops.
	{kind: "aws", caps: s3Caps},
}

func lookup(kind string) (store, error) {
	var kinds []string
	for _, s := range stores {
		if s.kind == kind {
			return s, nil
		}
		kinds = append(kinds, s.kind)
	}
	known := "the kinds are " + strings.Join(kinds, ", ")
	if kind == "" {
		return store{}, errors.New("-store names the kind of store: " + known)
	}
	return store{}, fmt.Errorf("no kind of store %q: %s", kind, known)
}

// A site is where one corpus stands: a prefix of a bucket on some kind of
// store, and how to reach it.
type site struct {
	store
	bucket string
	prefix string // the corpus's root, with its last '/'
	// endpoint and region are the options' or, once resolved, what the
	// environment has. swath is given the same.
	endpoint    string // "": the provider's own for region
	region      string
	owner       string // the account that must own the bucket; "": not asked
	credentials aws.CredentialsProvider
}

// maxPrefix is the longest prefix in bytes, its '/' included. It leaves the
// longest keys, which are cut to maxKey, most of their length for what their
// suites test.
const maxPrefix = 256

var (
	bucketName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
	notPlain   = regexp.MustCompile(`[^A-Za-z0-9._=/-]`)
)

// siteAt is the site s3://BUCKET/PREFIX on a store of kind k. The prefix is
// held to plain names: a store that treats a character or an empty or dot
// segment apart would do so to every key of the corpus, not to one suite.
// An error repeats nothing that was refused: a URL can hold a password.
func siteAt(where string, k store) (site, error) {
	rest, ok := strings.CutPrefix(where, "s3://")
	if !ok {
		return site{}, errors.New("the source is not s3://BUCKET/PREFIX")
	}
	bucket, prefix, _ := strings.Cut(rest, "/")
	if !bucketName.MatchString(bucket) {
		return site{}, errors.New("the source names no bucket: want s3://BUCKET/PREFIX")
	}
	if prefix = strings.TrimSuffix(prefix, "/"); prefix == "" {
		return site{}, fmt.Errorf("%q has no prefix: the corpus takes one of its own, s3://BUCKET/PREFIX", where)
	}
	if c := notPlain.FindString(prefix); c != "" {
		return site{}, fmt.Errorf("the prefix has a %q: want ASCII letters, digits, '.', '_', '=' and '-' between slashes", c)
	}
	for s := range strings.SplitSeq(prefix, "/") {
		if s == "" || s == "." || s == ".." {
			return site{}, fmt.Errorf("the prefix has the segment %q", s)
		}
	}
	if prefix += "/"; len(prefix) > maxPrefix {
		return site{}, fmt.Errorf("the prefix is %d bytes with its '/', over the %d that leave room for the longest keys", len(prefix), maxPrefix)
	}
	return site{store: k, bucket: bucket, prefix: prefix}, nil
}

// source is the site as swath is given it.
func (s site) source() string { return "s3://" + s.bucket + "/" + s.prefix }

// resolve settles which store the site is on and who asks, once for the tool
// and for the swath it runs: the options, else what the SDK's default chain
// finds in the environment and the shared configuration, with swath's own
// default region. It sends the store nothing; credentials may be fetched
// from where they come.
func (s *site) resolve(ctx context.Context) error {
	cfg, err := config.LoadDefaultConfig(ctx, config.WithDefaultRegion("us-east-1"))
	if err != nil {
		return err
	}
	if s.region == "" {
		s.region = cfg.Region
	}
	if s.endpoint == "" {
		s.endpoint = aws.ToString(s3.NewFromConfig(cfg).Options().BaseEndpoint)
	}
	if s.endpoint != "" {
		// The endpoint is printed and reported: it must hold no password
		// and no signature.
		u, err := url.Parse(s.endpoint)
		if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Host == "" || u.User != nil || strings.ContainsAny(s.endpoint, "?#") {
			return errors.New("the endpoint is not http[s]://HOST[:PORT][/PATH], without a user, a query or a fragment")
		}
	}
	if _, err := cfg.Credentials.Retrieve(ctx); err != nil {
		return fmt.Errorf("no credentials: %w", err)
	}
	s.credentials = cfg.Credentials
	return nil
}

// spent says how to fill again after a fill that did not finish. What it
// wrote is never completed or overwritten: on a versioned bucket that would
// leave a history the record does not tell of.
func (s site) spent() string {
	return fmt.Sprintf("%s is spent: fill another prefix", s.source())
}

// objects is the corpus on this site: what the store is to accept and what
// it is to refuse, each in key order.
func (s site) objects() (accept, refuse []object) {
	for _, o := range corpus(s.prefix) {
		if _, ok := s.without[o.suite]; ok {
			continue
		}
		if _, ok := s.refuses[o.suite]; ok {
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

// digest identifies what a fill of this site writes and expects: every
// object with its size, how it is written and what the store is to answer.
func (s site) digest() string {
	h := sha256.New()
	accept, refuse := s.objects()
	for _, o := range slices.Concat(accept, refuse) {
		answer := "accept"
		if r, ok := s.refuses[o.suite]; ok {
			answer = r.String()
		}
		fmt.Fprintf(h, "%q %d %t %s\n", o.key, o.size, o.multipart, answer)
	}
	return hex.EncodeToString(h.Sum(nil))
}
