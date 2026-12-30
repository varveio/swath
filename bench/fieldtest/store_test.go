// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"crypto/md5"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"

	"github.com/varveio/swath/internal/source/azblob/azblobtest"
	azclient "github.com/varveio/swath/internal/source/azblob/client"
	"github.com/varveio/swath/internal/source/gcs/gcstest"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/objfile/azblob/azfake"
	"github.com/varveio/swath/objfile/gcs/gcsfake"
)

// fakeStore is the repository's gofakes3 bucket (s3test) behind what S3 does
// and gofakes3 v1.4.0 does not, both of which a check asks for:
//
//   - encoding-type=url. gofakes3 ignores it, and XML cannot carry most
//     control characters: it lists each as U+FFFD;
//   - a refusal of an unsigned request, as the kind of store words it.
//
// The rest is gofakes3's: the keys and their order, create-only writes,
// pages, delimiters and start-after.
type fakeStore struct {
	*s3mem.Backend
	handler http.Handler

	kind string // of store

	mu       sync.Mutex
	requests int
	// before, if set, sees each request first, with its number from 1, and
	// may change it, answer it or hold it.
	before func(n int, w http.ResponseWriter, r *http.Request) (answered bool)
	// listed, if set, changes the objects of each page before they are sent.
	listed func([]*gofakes3.Content)
}

// serve starts an S3 store, and returns the site r1/ of its bucket, of the
// kind. The environment, which swath runs in, holds the site's credentials
// and nothing else of the host's for S3.
func serve(t *testing.T, kind string) (*fakeStore, site) {
	t.Helper()
	s := &fakeStore{Backend: s3test.Backend(t, nil), kind: kind}
	s.handler = gofakes3.New(s).Server()
	hostEnv(t)
	t.Setenv("AWS_ACCESS_KEY_ID", testKey)
	t.Setenv("AWS_SECRET_ACCESS_KEY", testSecret)
	return s, siteOf(t, kind, "s3://"+s3test.Name+"/r1", s3test.Serve(t, s), "us-east-1")
}

// siteOf is the site at where, as the command makes it.
func siteOf(t *testing.T, kind, where, endpoint, region string) site {
	t.Helper()
	k, err := lookup(kind)
	if err != nil {
		t.Fatal(err)
	}
	st, err := siteAt(where, k)
	if err == nil {
		err = st.reach(endpoint, region)
	}
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// testKey is the access key ID of serve's credentials. testSecret is what
// each store's credentials keep to themselves: S3's secret key, GCS's token,
// the signature of Azure's SAS.
const (
	testKey    = "AKIDTEST"
	testSecret = "hidden-0123456789"
)

// hostEnv leaves the test, and the swath it runs, no setting of the host's
// for a store.
func hostEnv(t *testing.T) {
	t.Helper()
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		for _, provider := range []string{"AWS_", "AZURE_", "GOOGLE_", "STORAGE_EMULATOR_"} {
			if strings.HasPrefix(name, provider) {
				t.Setenv(name, "") // which puts it back at the end
				os.Unsetenv(name)
			}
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

func (s *fakeStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests++
	n, before := s.requests, s.before
	s.mu.Unlock()
	switch {
	case before != nil && before(n, w, r):
	case r.Header.Get("Authorization") == "" && s.kind == "r2":
		refuse(w, http.StatusBadRequest, "InvalidArgument")
	case r.Header.Get("Authorization") == "":
		refuse(w, http.StatusForbidden, "AccessDenied")
	case keyOf(r) == "" && r.URL.Query().Get("encoding-type") == "url":
		// ListBucket below has encoded the names; this says so.
		rec := httptest.NewRecorder()
		s.handler.ServeHTTP(rec, r)
		w.WriteHeader(rec.Code)
		w.Write(bytes.Replace(rec.Body.Bytes(), []byte("<IsTruncated>"), []byte("<EncodingType>url</EncodingType><IsTruncated>"), 1))
	default:
		s.handler.ServeHTTP(w, r)
	}
}

// keyOf is the request's object key, "" for the bucket.
func keyOf(r *http.Request) string {
	_, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	return key
}

// ListBucket is gofakes3's page with its names URL-encoded: every client here
// asks for that.
func (s *fakeStore) ListBucket(name string, prefix *gofakes3.Prefix, page gofakes3.ListBucketPage) (*gofakes3.ObjectList, error) {
	l, err := s.Backend.ListBucket(name, prefix, page)
	if err != nil {
		return nil, err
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

// add puts an object in the store behind the tool's back. It may be called
// from a hook.
func (s *fakeStore) add(t *testing.T, key, body string) {
	t.Helper()
	if _, err := s.PutObject(s3test.Name, key, nil, strings.NewReader(body), int64(len(body)), nil); err != nil {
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

// seen is how many requests the store saw.
func (s *fakeStore) seen() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests
}

// contents is every object the store holds, by key.
func (s *fakeStore) contents(t *testing.T) map[string]string {
	t.Helper()
	l, err := s.Backend.ListBucket(s3test.Name, nil, gofakes3.ListBucketPage{})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, c := range l.Contents {
		o, err := s.GetObject(s3test.Name, c.Key, nil)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(o.Contents)
		o.Contents.Close()
		if err != nil {
			t.Fatal(err)
		}
		out[c.Key] = string(b)
	}
	return out
}

// provider is one store of the test that fills and checks each kind: the
// requests it saw by method, and what it holds.
type provider struct {
	noToken  atomic.Bool // GCS: the token endpoint is down
	site     site
	contents func() map[string]string
	add      func(key, body string)
	noMD5    string // the blob Azure lists without an MD5

	mu      sync.Mutex
	methods map[string]int
	// before, if set, sees each request that is counted first, and may answer
	// it; handler is what else does.
	before  func(w http.ResponseWriter, r *http.Request) (answered bool)
	handler http.Handler
}

// hook sets what sees each request first, from the next one on.
func (p *provider) hook(before func(w http.ResponseWriter, r *http.Request) (answered bool)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.before = before
}

// cut ends a request's connection without an answer: the client's error then
// names the URL, with whatever it holds.
func cut(w http.ResponseWriter) {
	conn, _, err := w.(http.Hijacker).Hijack()
	if err != nil {
		panic(err)
	}
	conn.Close()
}

func (p *provider) sent() map[string]int {
	p.mu.Lock()
	defer p.mu.Unlock()
	m := p.methods
	p.methods = map[string]int{}
	return m
}

// count is h with its requests counted by method, but for a token's.
func (p *provider) count(h http.Handler) http.Handler {
	p.methods, p.handler = map[string]int{}, h
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/token" {
			p.mu.Lock()
			p.methods[r.Method]++
			before := p.before
			p.mu.Unlock()
			if before != nil && before(w, r) {
				return
			}
		}
		h.ServeHTTP(w, r)
	})
}

func serveAWS(t *testing.T) *provider {
	s, st := serve(t, "aws")
	p := &provider{contents: func() map[string]string { return s.contents(t) }, add: func(key, body string) { s.add(t, key, body) }}
	st.endpoint = s3test.Serve(t, p.count(s))
	p.site = st
	return p
}

func base64MD5(b []byte) string {
	sum := md5.Sum(b)
	return base64.StdEncoding.EncodeToString(sum[:])
}

// serveGCS is the bucket that objfile's own tests write to, gcsfake, with
// the listing that swath's own tests read, gcstest's, over what it holds.
func serveGCS(t *testing.T) *provider {
	bucket := gcsfake.New("bkt")
	var once sync.Once
	var listing *gcstest.Strict // of what the bucket holds at the first list
	p := &provider{add: func(key, body string) { bucket.Put(key, []byte(body)) }, contents: func() map[string]string {
		out := map[string]string{}
		for _, k := range bucket.Names() {
			o, _ := bucket.Get(k)
			out[k] = string(o.Data)
		}
		return out
	}}
	srv := httptest.NewServer(p.count(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/token" && p.noToken.Load():
			w.WriteHeader(http.StatusServiceUnavailable)
		case r.URL.Path == "/token":
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"access_token":"`+testSecret+`","token_type":"Bearer","expires_in":3600}`)
		case r.Header.Get("Authorization") != "Bearer "+testSecret:
			w.WriteHeader(http.StatusUnauthorized)
			io.WriteString(w, `{"error":{"code":401,"message":"Anonymous caller","errors":[{"reason":"required"}]}}`)
		case r.URL.Path == "/storage/v1/b/bkt/o":
			once.Do(func() {
				at := time.Now().UTC().Format(time.RFC3339Nano)
				listing = gcstest.NewStrict(bucket.Names())
				listing.Resource = func(i int, k string) map[string]any {
					o, _ := bucket.Get(k)
					res := gcstest.Object(i, k)
					res["size"], res["updated"], res["md5Hash"] = strconv.Itoa(len(o.Data)), at, base64MD5(o.Data)
					return res
				}
			})
			listing.ServeHTTP(w, r)
		default:
			bucket.ServeHTTP(w, r)
		}
	})))
	t.Cleanup(srv.Close)
	hostEnv(t)
	// A service account's key: the SDK asks its token_uri, where it would ask
	// Google for a token of any other kind of credentials.
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(map[string]string{"type": "service_account", "project_id": "p", "private_key_id": "k", "client_id": "1", "token_uri": srv.URL + "/token",
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})), "client_email": "w@p.iam.gserviceaccount.com"})
	if err != nil {
		t.Fatal(err)
	}
	adc := filepath.Join(t.TempDir(), "adc.json")
	if err := os.WriteFile(adc, b, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", adc)
	p.site = siteOf(t, "gcs", "gs://bkt/r1", srv.URL+gcstest.Path, "")
	return p
}

// serveAzure is the container that objfile's own tests write to, azfake,
// with the listing that swath's own tests read, azblobtest's, over what it
// holds.
func serveAzure(t *testing.T) *provider {
	const account, container = "acct", "bkt"
	blobs := azfake.New(account, container)
	var once sync.Once
	var listing http.Handler // of what the container holds at the first list
	p := &provider{add: func(key, body string) { blobs.Put(key, []byte(body)) }}
	p.contents = func() map[string]string {
		out := map[string]string{}
		for _, k := range blobs.Names() {
			b, _ := blobs.Get(k)
			out[k] = string(b.Data)
		}
		return out
	}
	srv := httptest.NewServer(p.count(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch q := r.URL.Query(); {
		case q.Get("sig") != testSecret:
			w.Header().Set("x-ms-error-code", "PublicAccessNotPermitted")
			refuse(w, http.StatusConflict, "PublicAccessNotPermitted")
		case q.Get("restype") == "account":
			w.Header().Set("x-ms-is-hns-enabled", "false")
		case q.Get("comp") == "list":
			once.Do(func() {
				var items []azclient.Item
				for _, k := range blobs.Names() {
					b, _ := blobs.Get(k)
					it := azclient.Item{Name: k}
					it.Size, it.LastModified, it.BlobType = int64(len(b.Data)), time.Now().UnixMicro(), "BlockBlob"
					if k != p.noMD5 {
						it.ContentMD5 = base64MD5(b.Data)
					}
					items = append(items, it)
				}
				listing = azblobtest.Handler(azblobtest.NewEntryStore(items), account, container)
			})
			listing.ServeHTTP(w, r)
		default:
			blobs.ServeHTTP(w, r)
		}
	})))
	t.Cleanup(srv.Close)
	hostEnv(t)
	t.Setenv("AZURE_STORAGE_SAS_TOKEN", "sv=2026-02-06&sig="+testSecret)
	p.site = siteOf(t, "azure", fmt.Sprintf("az://%s/%s/r1", account, container), srv.URL, "")
	return p
}

// stock puts the site's corpus in an S3 store without a fill.
func stock(t *testing.T, s *fakeStore, st site) {
	t.Helper()
	for _, o := range st.objects() {
		s.add(t, o.key, string(o.body()))
	}
}
