// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"crypto/md5"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"

	"github.com/varveio/swath/internal/source/s3/s3test"
)

// fakeStore is the repository's gofakes3 bucket (s3test) behind what S3 does
// and gofakes3 v1.4.0 does not, all of which a fill or a check asks for:
//
//   - encoding-type=url. gofakes3 ignores it, and XML cannot carry most
//     control characters: it lists each as U+FFFD;
//   - the storage class a write names, which gofakes3 leaves out of its
//     listings;
//   - the ETag of an upload (HEX-1), which it answers the upload with and
//     then lists as the body's MD5;
//   - AccessDenied for an unsigned request;
//   - the answer to the start of an upload whose key has a control character:
//     AWS sends the key as it is, and the answer cannot be parsed;
//   - the refusals of the test's kind of store: gofakes3 takes every key.
//
// The rest is gofakes3's: the keys and their order, create-only writes, the
// uploads, pages, delimiters and start-after.
type fakeStore struct {
	*s3mem.Backend
	handler http.Handler
	clock   *clock
	// picky: refuse the keys the kind of serve is to refuse.
	picky bool

	mu       sync.Mutex
	requests int
	aborts   int // of uploads, among the requests
	// before, if set, sees each request first, with its number from 1, and
	// may change it, answer it or hold it.
	before func(n int, w http.ResponseWriter, r *http.Request) (answered bool)
	// listed, if set, changes the objects of each page before they are sent.
	listed func([]*gofakes3.Content)
}

// clock gives each write a second of its own, so that a listing's times tell
// its objects apart.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(time.Second)
	return c.t
}

func (c *clock) Since(t time.Time) time.Duration { return c.Now().Sub(t) }

// fake is a kind of store for the tests: it refuses two suites and does
// without a third.
func fake() store {
	return store{
		kind: "fake", caps: s3Caps,
		refuses: map[string]refusal{
			"cases/empty-segments": {400, "InvalidObjectName"},
			"cases/dot-segments":   {400, "InvalidURI"},
		},
		without: map[string]string{"cases/parents": "to have a suite that is not written"},
	}
}

// serve starts a store that refuses what the kind fake is to, and returns
// the site r1/ of its bucket. The environment, which swath runs in, holds the
// site's credentials and nothing else of the host's for S3.
func serve(t *testing.T) (*fakeStore, site) {
	t.Helper()
	s := &fakeStore{clock: &clock{t: time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)}, picky: true}
	s.Backend = s3test.Backend(t, nil, s3mem.WithTimeSource(s.clock))
	s.handler = gofakes3.New(s).Server()
	kind := fake()
	kind.caps.retryWait = 0
	hostEnv(t)
	t.Setenv("AWS_ACCESS_KEY_ID", testKey)
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	return s, site{store: kind, bucket: s3test.Name, prefix: "r1/", endpoint: s3test.Serve(t, s), region: "us-east-1", credentials: static(testKey)}
}

// testKey is the access key ID of serve's credentials.
const testKey = "AKIDTEST"

func static(id string) aws.CredentialsProvider {
	return credentials.NewStaticCredentialsProvider(id, "secret", "")
}

// hostEnv leaves the test, and the swath it runs, no AWS setting of the
// host's.
func hostEnv(t *testing.T) {
	t.Helper()
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); strings.HasPrefix(name, "AWS_") {
			t.Setenv(name, "") // which puts it back at the end
			os.Unsetenv(name)
		}
	}
	none := filepath.Join(t.TempDir(), "none")
	t.Setenv("AWS_CONFIG_FILE", none)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", none)
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

func refuse(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>` + code + `</Code><Message>refused</Message></Error>`))
}

// uploadMark is the metadata that tells an object written as an upload.
const uploadMark = "X-Amz-Meta-Upload"

func (s *fakeStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests++
	if r.Method == http.MethodDelete {
		s.aborts++
	}
	n, before := s.requests, s.before
	s.mu.Unlock()
	if before != nil && before(n, w, r) {
		return
	}
	key, q := keyOf(r), r.URL.Query()
	segments := strings.Split(key, "/")
	switch {
	case r.Header.Get("Authorization") == "":
		refuse(w, http.StatusForbidden, "AccessDenied")
		return
	case s.picky && strings.Contains(key, "//"):
		refuse(w, 400, "InvalidObjectName")
		return
	case s.picky && (slices.Contains(segments, ".") || slices.Contains(segments, "..")):
		refuse(w, 400, "InvalidURI")
		return
	case q.Has("uploads") && strings.ContainsFunc(key, func(r rune) bool { return r < 0x20 && r != '\t' && r != '\n' && r != '\r' }):
		// As AWS answers: with the key as it is, which no XML parser takes.
		w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>` + "\n" + `<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>` + key + `</Key><UploadId>lost</UploadId></InitiateMultipartUploadResult>`))
		return
	case q.Has("uploads"):
		r.Header.Set(uploadMark, "1")
	case key == "" && q.Get("encoding-type") == "url":
		// ListBucket below has encoded the names; this says so.
		rec := httptest.NewRecorder()
		s.handler.ServeHTTP(rec, r)
		w.WriteHeader(rec.Code)
		w.Write(bytes.Replace(rec.Body.Bytes(), []byte("<IsTruncated>"), []byte("<EncodingType>url</EncodingType><IsTruncated>"), 1))
		return
	}
	s.handler.ServeHTTP(w, r)
}

// keyOf is the request's object key, "" for the bucket.
func keyOf(r *http.Request) string {
	_, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	return key
}

// ListBucket is gofakes3's page with each object's class and ETag as it was
// written, and with its names URL-encoded: every client here asks for that.
func (s *fakeStore) ListBucket(name string, prefix *gofakes3.Prefix, page gofakes3.ListBucketPage) (*gofakes3.ObjectList, error) {
	l, err := s.Backend.ListBucket(name, prefix, page)
	if err != nil {
		return nil, err
	}
	for _, c := range l.Contents {
		o, err := s.HeadObject(name, c.Key)
		if err != nil {
			return nil, err
		}
		c.StorageClass = gofakes3.StorageClass(o.Metadata["X-Amz-Storage-Class"])
		if o.Metadata[uploadMark] != "" {
			c.ETag = uploadETag(o.Hash)
		}
	}
	s.mu.Lock()
	if s.listed != nil {
		s.listed(l.Contents)
	}
	s.mu.Unlock()
	for _, c := range l.Contents {
		c.Key = url.QueryEscape(c.Key)
	}
	for i, p := range l.CommonPrefixes {
		l.CommonPrefixes[i].Prefix = url.QueryEscape(p.Prefix)
	}
	return l, nil
}

// uploadETag is the quoted ETag of an upload of one part with this MD5.
func uploadETag(part []byte) string {
	sum := md5.Sum(part)
	return gofakes3.FormatETag(sum[:])[:33] + `-1"`
}

// hook sets what sees each request first, from the next one on.
func (s *fakeStore) hook(before func(n int, w http.ResponseWriter, r *http.Request) (answered bool)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.before = before
}

// relist sets what changes the objects of each page, from the next one on.
func (s *fakeStore) relist(listed func([]*gofakes3.Content)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listed = listed
}

// add puts an empty STANDARD object in the store behind the tool's back. It
// may be called from a hook.
func (s *fakeStore) add(t *testing.T, key string) {
	t.Helper()
	if _, err := s.PutObject(s3test.Name, key, map[string]string{"X-Amz-Storage-Class": standard}, bytes.NewReader(nil), 0, nil); err != nil {
		t.Errorf("add %q: %v", key, err)
	}
}

// remove deletes an object behind the tool's back.
func (s *fakeStore) remove(t *testing.T, key string) {
	t.Helper()
	if _, err := s.DeleteObject(s3test.Name, key); err != nil {
		t.Fatal(err)
	}
}

// count is how many objects the store holds and how many requests it saw.
func (s *fakeStore) count(t *testing.T) (objects, requests int) {
	t.Helper()
	l, err := s.Backend.ListBucket(s3test.Name, nil, gofakes3.ListBucketPage{})
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(l.Contents), s.requests
}
