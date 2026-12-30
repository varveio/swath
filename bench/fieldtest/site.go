// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader"
)

// A store is a kind of store: which of the corpus's keys it takes, and how
// swath lists it. It says nothing of any bucket.
type store struct {
	kind    string
	scheme  string // of the source
	schema  reader.SchemaID
	md5     string // the schema's column that holds the content's MD5
	signFor string // the region without -s3-region; "": as the AWS SDK finds it
	ownHost bool   // each account has an endpoint of its own, which must be named, and keys that are not Amazon's
	// refusals are how a listing without credentials may end.
	refusals []refusal
	without  map[string]string // suites not written, and why
	caps     caps
}

// A refusal is swath's exit status and cause for one and, where swath has no
// cause for the store's answer, how swath words its status and code.
type refusal struct {
	exit   int
	cause  string
	answer string
}

// is reports whether a run that ended so, with the error why, was refused as w
// says. After the answer come its message, or notes, if there are any.
func (w refusal) is(exit int, cause, why string) bool {
	if w.answer != "" {
		rest, ok := strings.CutPrefix(why, w.answer)
		if !ok || rest != "" && !strings.HasPrefix(rest, ": ") && !strings.HasPrefix(rest, " (") {
			return false
		}
	}
	return w.exit == exit && w.cause == cause
}

// caps are the hard limits of one invocation.
type caps struct {
	fillBytes     int64 // of object bodies
	fillWorkers   int
	fillRetries   int64 // of all writes and reads together
	fillTime      time.Duration
	readTime      time.Duration // of one read in a fill, its token and retries included
	answerTime    time.Duration // for a fill's request to be answered; all tries of a read fit in readTime
	checkRequests int64         // HTTP requests over all of a check's runs (see checker.swath)
	checkTime     time.Duration
}

// defaultCaps leaves a fill of the corpus (about 3,100 writes, 6 MB) and a
// check of it some room: a check lists S3 with about 650 requests, and R2,
// which swath walks folder by folder, with about 1,550.
var defaultCaps = caps{
	fillBytes: 16 << 20, fillWorkers: 16, fillRetries: 200, fillTime: 10 * time.Minute, readTime: 2 * time.Minute, answerTime: 20 * time.Second,
	checkRequests: 2000, checkTime: 20 * time.Minute,
}

// stores are the kinds that -store takes.
var stores = []store{
	{kind: "aws", scheme: "s3", schema: reader.S3ObjectsV1, md5: "etag", refusals: []refusal{{1, "access_denied", ""}}, caps: defaultCaps},
	{kind: "r2", scheme: "s3", schema: reader.S3ObjectsV1, md5: "etag", signFor: "auto", ownHost: true,
		refusals: []refusal{{1, "", "S3 400 InvalidArgument"}}, without: coreOnly, caps: defaultCaps},
	{kind: "gcs", scheme: "gs", schema: reader.GCSObjectsV1, md5: "md5", refusals: []refusal{{1, "auth", ""}, {1, "access_denied", ""}}, without: coreOnly, caps: defaultCaps},
	{kind: "azure", scheme: "az", schema: reader.AzureObjectsV1, md5: "md5",
		// swath asks for the account's namespace first: refused that, it exits
		// 2. An account may tell it all the same, and then refuses the listing.
		refusals: []refusal{{2, "unsupported", ""}, {1, "auth", ""}, {1, "access_denied", ""}}, without: coreOnly, caps: defaultCaps},
}

// coreOnly leaves out every suite but core.
var coreOnly = func() map[string]string {
	out := map[string]string{}
	for _, s := range suites {
		if s.name != "core" {
			out[s.name] = "keys that stores treat apart are written on aws only"
		}
	}
	return out
}()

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
	at objfile.Location // its prefix is the corpus's root, with its last '/'
	// endpoint and region are the options'; swath is given the same.
	endpoint string // "": the provider's own
	region   string
}

// maxPrefix is the longest prefix in bytes, its '/' included. It leaves the
// longest keys, which are cut to maxKey, most of their length for what their
// suites test.
const maxPrefix = 256

// reserved is a prefix that GCS takes no object under.
const reserved = ".well-known/acme-challenge/"

var notPlain = regexp.MustCompile(`[^A-Za-z0-9._=/-]`)

// siteAt is the site at where, a source as swath takes it, on a store of kind
// k. The prefix is held to plain names: a store that treats a character
// apart would do so to every key of the corpus, not to one suite.
func siteAt(where string, k store) (site, error) {
	at, err := objfile.ParseLocation(where) // whose errors repeat no credential
	if err != nil {
		return site{}, err
	}
	if at.Scheme != k.scheme {
		return site{}, fmt.Errorf("a store of kind %s has %s:// sources, not %s://", k.kind, k.scheme, at.Scheme)
	}
	if at.Prefix == "" {
		return site{}, fmt.Errorf("%q has no prefix: the corpus takes one of its own", where)
	}
	if c := notPlain.FindString(at.Prefix); c != "" {
		return site{}, fmt.Errorf("the prefix has a %q: want ASCII letters, digits, '.', '_', '=' and '-' between slashes", c)
	}
	if strings.Contains(at.Prefix, "./") {
		return site{}, errors.New("the prefix has a segment that ends in a '.', which Azure drops")
	}
	if strings.HasPrefix(at.Prefix, reserved) {
		return site{}, fmt.Errorf("the prefix begins with %s, which GCS keeps for itself", reserved)
	}
	if len(at.Prefix) > maxPrefix {
		return site{}, fmt.Errorf("the prefix is %d bytes with its '/', over the %d that leave room for the longest keys", len(at.Prefix), maxPrefix)
	}
	return site{store: k, at: at}, nil
}

const sasVariable = "AZURE_STORAGE_SAS_TOKEN"

// redactable reports whether the redaction of errors, which takes some
// characters for the end of a URL, finds the whole query after url.
func redactable(url, query string) bool {
	return objfile.RedactText(url+"?"+query) == objfile.RedactText(url)+"?[redacted]"
}

// reach sets how the site is reached, from the options.
func (s *site) reach(endpoint, region string) error {
	if region != "" && s.scheme != "s3" {
		return fmt.Errorf("-s3-region has no effect on a store of kind %s", s.kind)
	}
	if endpoint == "" && s.ownHost {
		return fmt.Errorf("a store of kind %s needs its -endpoint-url", s.kind)
	}
	if endpoint != "" {
		// The endpoint is printed and reported: it must hold no password
		// and no signature. A path whose escapes decode to a query is
		// refused too: the S3 resolver parses it decoded.
		u, err := url.Parse(endpoint)
		if err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Host == "" || u.User != nil || strings.ContainsAny(endpoint, "?#") ||
			strings.ContainsAny(u.Path+u.Host, "?#%") || !redactable("http://"+u.Host+u.Path, "q") {
			return errors.New("the endpoint is not http[s]://HOST[:PORT][/PATH], without a user, a query, a fragment, a quote, a space or the like")
		}
	}
	if sas := os.Getenv(sasVariable); s.scheme == "az" && sas != "" && !redactable("http://h/", sas) {
		return errors.New(sasVariable + " holds a quote, a space, a line break or the like, which no shared access signature does")
	}
	if region == "" {
		region = s.signFor
	}
	s.endpoint, s.region = endpoint, region
	return nil
}

// source is the site as swath is given it.
func (s site) source() string { return s.at.String() }

// objects is the corpus on this site, in key order.
func (s site) objects() []object {
	var out []object
	for _, o := range corpus(s.at.Prefix) {
		if _, ok := s.without[o.suite]; !ok {
			out = append(out, o)
		}
	}
	return out
}

// size is the objects' bytes.
func size(objects []object) (n int64) {
	for _, o := range objects {
		n += o.size
	}
	return n
}

// digest identifies what a fill of this site writes: every object with its
// size and its content's MD5. The key's bytes go in as they are, after their
// count: a quoted form would change with Go's Unicode tables.
func (s site) digest() string {
	h := sha256.New()
	for _, r := range expected(s.objects()) {
		fmt.Fprintf(h, "%d:%s %d %s\n", len(r.key), r.key, r.size, r.md5)
	}
	return hex.EncodeToString(h.Sum(nil))
}
