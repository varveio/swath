// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package refresh_test

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/command"
	"github.com/varveio/swath/internal/replay/server"
	"github.com/varveio/swath/internal/replay/store"
	"github.com/varveio/swath/internal/replay/store/memstore"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/reader/view"
	"github.com/varveio/swath/refresh"
	"github.com/varveio/swath/source"
	"github.com/varveio/swath/source/azblob"
	"github.com/varveio/swath/source/gcs"
	"github.com/varveio/swath/source/s3"
)

// bucketName is the bucket, and Azure container, the fixture serves.
const bucketName = "corpus"

// object is what the fixture's bucket holds at a key.
type object struct {
	size  int64
	class string
	etag  string
	mtime time.Time
}

// state is a bucket's objects by key.
type state map[string]object

// put sets each key to a new object: its size its key's length plus
// grow, in class.
func (s state) put(class string, grow int64, keys ...string) {
	for _, k := range keys {
		s[k] = object{size: int64(len(k)) + grow, class: class, etag: fmt.Sprintf("%032x", len(s)*7919+len(k)+int(grow)),
			mtime: time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(len(k)+int(grow)) * time.Second)}
	}
}

// del removes each key, which must be there.
func (s state) del(t *testing.T, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if _, ok := s[k]; !ok {
			t.Fatalf("no object %q to delete", k)
		}
		delete(s, k)
	}
}

// bucket is one bucket served over S3, GCS and Azure Blob by the
// repository's replay server, from objects a test sets and changes
// (set), behind a proxy whose fail hook refuses a request with 403.
type bucket struct {
	objects atomic.Pointer[memstore.Store]
	// endpoint is the proxy's URL: the S3 endpoint, and the Azure one
	// without the account; the GCS one is endpoint + "/storage/v1/".
	endpoint string
	fail     atomic.Pointer[func(*http.Request) bool]
}

// serveBucket serves s until the test ends.
func serveBucket(t *testing.T, s state) *bucket {
	t.Helper()
	b := &bucket{}
	b.set(t, s)
	srv, err := server.New(server.Config{
		Bucket: bucketName, Host: "127.0.0.1", MetricsPort: -1,
		MaxConcurrentRequests: server.DefaultMaxConcurrentRequests,
		ResponseBufferBudget:  server.DefaultResponseBufferBudget, MaxResponseBytes: server.DefaultMaxResponseBytes,
		StopTimeout: server.DefaultStopTimeout, IdleTimeout: server.DefaultIdleTimeout, WriteTimeout: server.DefaultWriteTimeout,
		SlowRequestLog: -1, Store: (*swapStore)(b), ServingMode: "SORTED", FixtureIdentity: "refresh-test",
		Protocols:    []string{server.ProtocolS3, server.ProtocolGCS, server.ProtocolAzure},
		AzureAccount: server.DefaultAzureAccount, Log: io.Discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = srv.Serve()
	}()
	t.Cleanup(func() {
		srv.Shutdown(time.Second)
		<-served
	})

	target, _ := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", srv.Port()))
	proxy := httputil.NewSingleHostReverseProxy(target)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if f := b.fail.Load(); f != nil && (*f)(r) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(front.Close)
	b.endpoint = front.URL
	return b
}

// set makes the bucket hold s.
func (b *bucket) set(t *testing.T, s state) {
	t.Helper()
	objs := make([]store.Object, 0, len(s))
	for k, o := range s {
		class, etag, mtime := o.class, o.etag, o.mtime
		size := o.size
		owner, name := "owner-"+class, "name-"+class
		algorithm, kind := "CRC32", "FULL_OBJECT"
		obj := store.Object{Key: []byte(k), Size: &size, LastModified: &mtime, ETag: &etag, StorageClass: &class,
			OwnerID: &owner, OwnerDisplayName: &name}
		if size%2 == 1 {
			obj.ChecksumAlgorithm, obj.ChecksumType = &algorithm, &kind
		}
		objs = append(objs, obj)
	}
	st, err := memstore.New(objs, memstore.Options{Rollup: true})
	if err != nil {
		t.Fatal(err)
	}
	b.objects.Store(st)
}

// failWhen refuses with 403 every request f selects; nil refuses none.
func (b *bucket) failWhen(f func(*http.Request) bool) {
	if f == nil {
		b.fail.Store(nil)
		return
	}
	b.fail.Store(&f)
}

// swapStore is a bucket's current objects as the replay's store.
type swapStore bucket

func (s *swapStore) Rows(ctx context.Context, from []byte, fromInclusive bool, toExclusive []byte, limit int, proj store.Projection) ([]store.Object, error) {
	return s.objects.Load().Rows(ctx, from, fromInclusive, toExclusive, limit, proj)
}

func (s *swapStore) DelimitedRollup(ctx context.Context, from []byte, fromInclusive bool, toExclusive []byte, prefix, delimiter []byte, limit int,
	proj store.Projection, suppressPrefixAtOrBeforeFloor bool) ([]store.DelimitedEntry, bool, error) {
	return s.objects.Load().DelimitedRollup(ctx, from, fromInclusive, toExclusive, prefix, delimiter, limit, proj, suppressPrefixAtOrBeforeFloor)
}

func (s *swapStore) Close() error { return nil }

// provider is one object store's API onto a bucket: how swath's command
// lists it and how a program opens it.
type provider struct {
	name string
	// uri is the bucket's address for the command.
	uri string
	// list sets the command's options for b.
	list func(o *command.ListOptions, b *bucket)
	// open opens b.
	open func(ctx context.Context, b *bucket) (*source.Source, error)
}

var providers = []provider{
	{"s3", "s3://" + bucketName,
		func(o *command.ListOptions, b *bucket) {
			o.EndpointURL, o.Anonymous, o.S3Region = b.endpoint, true, "us-east-1"
		},
		func(ctx context.Context, b *bucket) (*source.Source, error) {
			return s3.Open(ctx, bucketName, s3.Options{Endpoint: b.endpoint, PathStyle: true, Anonymous: true, Region: "us-east-1"})
		}},
	{"gcs", "gs://" + bucketName,
		func(o *command.ListOptions, b *bucket) {
			o.EndpointURL, o.Anonymous = b.endpoint+"/storage/v1/", true
		},
		func(ctx context.Context, b *bucket) (*source.Source, error) {
			return gcs.Open(ctx, bucketName, gcs.Options{Endpoint: b.endpoint + "/storage/v1/", Anonymous: true})
		}},
	{"azure", "az://" + server.DefaultAzureAccount + "/" + bucketName,
		func(o *command.ListOptions, b *bucket) {
			o.EndpointURL, o.Anonymous = b.endpoint, true
		},
		func(ctx context.Context, b *bucket) (*source.Source, error) {
			return azblob.Open(ctx, server.DefaultAzureAccount, bucketName, azblob.Options{Endpoint: b.endpoint, Anonymous: true})
		}},
}

// noCredentials hides the host's cloud credentials from the test: every
// source here is anonymous.
func noCredentials(t *testing.T) {
	for _, k := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE",
		"AZURE_STORAGE_SAS_TOKEN", "AZURE_STORAGE_KEY", "GOOGLE_APPLICATION_CREDENTIALS"} {
		t.Setenv(k, "")
	}
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_CONFIG_FILE", "/nonexistent")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent")
}

// listBucket lists b through p with swath's own command into a new
// dataset directory, in parts of at most 50 rows, so that a refresh cuts
// parts.
func listBucket(t *testing.T, p provider, b *bucket, opts ...func(*command.ListOptions)) string {
	t.Helper()
	ds := filepath.Join(t.TempDir(), "ds")
	o := command.ListOptions{Source: p.uri, Output: ds, PartMaxRows: 50, Stdout: io.Discard, Stderr: io.Discard}
	p.list(&o, b)
	for _, f := range opts {
		f(&o)
	}
	if r, err := command.List(context.Background(), o); err != nil {
		t.Fatalf("swath list %s: %v (%+v)", p.uri, err, r)
	}
	return ds
}

// openBucket opens b through p.
func openBucket(t *testing.T, p provider, b *bucket) *source.Source {
	t.Helper()
	src, err := p.open(context.Background(), b)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	return src
}

// objectReads reads inv every way the view answers an object store: a
// Lookup of each of keys, every page of each prefix's level at a limit of
// 7, a walk of everything and of each prefix, and a summary of each
// prefix's keys split by storage class and size.
func objectReads(t *testing.T, inv *view.Inventory, keys, prefixes []string) snapshot {
	t.Helper()
	ctx := context.Background()
	out := snapshot{}

	var walked []string
	if _, err := inv.Walk(ctx, listing.WalkRequest{Workers: 1}, func(b listing.WalkBatch) error {
		for _, e := range b.Entries {
			walked = append(walked, describe(e))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	out["walk"] = strings.Join(walked, "\n")

	for _, k := range keys {
		r, err := inv.Lookup(ctx, []byte(k))
		if err != nil {
			t.Fatal(err)
		}
		s := fmt.Sprint(r.State, r.Reason)
		if r.Entry != nil {
			s += " " + describe(*r.Entry)
		}
		out["lookup "+k] = s
	}

	var targets []listing.Target
	for _, p := range prefixes {
		out["page "+p] = objectPages(t, inv, p)
		w, err := inv.Walk(ctx, listing.WalkRequest{Prefix: []byte(p), Workers: 2}, func(listing.WalkBatch) error { return nil })
		out["walk "+p] = fmt.Sprint(w.Entries, w.Complete, err)
		targets = append(targets, listing.Target{Key: []byte(p), Subtree: true})
	}
	sums, _, err := inv.Summarize(ctx, targets, listing.SummaryOptions{Split: listing.Split{StorageClass: true, SizeBounds: []int64{8, 1000}}})
	if err != nil {
		t.Fatal(err)
	}
	for i, s := range sums {
		self := ""
		if s.Self != nil {
			self = describe(*s.Self)
		}
		var groups []string
		for _, g := range s.Groups {
			class := "-"
			if g.StorageClass != nil {
				class = *g.StorageClass
			}
			groups = append(groups, fmt.Sprintf("%s/%d: %s", class, g.SizeBand, totals(g.Totals)))
		}
		out["summary "+prefixes[i]] = fmt.Sprintf("%v %v %s %s [%s] %v", s.State, s.Reason, self, totals(s.Totals), strings.Join(groups, "; "), s.Complete)
	}
	return out
}

// objectPages reads every page of prefix's level, seven entries at a
// time.
func objectPages(t *testing.T, inv *view.Inventory, prefix string) string {
	t.Helper()
	var out []string
	token := ""
	for {
		p, err := inv.Page(context.Background(), listing.PageRequest{Prefix: []byte(prefix), Limit: 7, Token: token})
		if err != nil {
			return strings.Join(append(out, "error: "+errClass(err)), "\n")
		}
		if p.Self != nil {
			out = append(out, "self "+describe(*p.Self))
		}
		for _, e := range p.Entries {
			out = append(out, describe(e))
		}
		if p.Next == "" {
			return strings.Join(out, "\n")
		}
		token = p.Next
	}
}

// baseState is the bucket every case starts from: folders "a/" and
// "a/b/", an object at exactly "a/" and at "a", keys that sort just
// before and after the folder "a/" ("a.txt", "a0"), a folder "gone/" a
// case empties, "big/" over more than one list page, and keys elsewhere.
func baseState() state {
	s := state{}
	s.put("STANDARD", 0, "a", "a/", "a/b/1", "a/b/2", "a/b/c/3", "a/z", "a.txt", "a0", "gone/1", "gone/2", "keep/x", "m")
	for i := range 1200 {
		s.put([]string{"STANDARD", "GLACIER"}[i%2], 0, fmt.Sprintf("big/%04d", i))
	}
	return s
}

// probes are the keys and prefixes every comparison reads, beside every
// key of either state.
var (
	probeKeys     = []string{"a", "a/", "a/b", "a/b/", "a.txt", "a0", "gone/", "new/", "big/", "zz"}
	probePrefixes = []string{"", "a", "a/", "a/b/", "a/b/c/", "a.", "big/", "big/1", "gone/", "keep/", "new/", "m", "zz/"}
)

// stateKeys are the keys of each state and the probes, sorted and once.
func stateKeys(states ...state) []string {
	keys := slices.Clone(probeKeys)
	for _, s := range states {
		keys = slices.AppendSeq(keys, maps.Keys(s))
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

// TestPrepareBucketMatchesFreshListing: for each provider, after each
// change to the bucket and the refreshes that cover it, every view read of
// the new version answers what a fresh listing of the changed bucket
// answers, every refreshed row is the fresh listing's column for column,
// and the version the refreshes started from still answers what the first
// listing did.
func TestPrepareBucketMatchesFreshListing(t *testing.T) {
	cases := []struct {
		name      string
		change    func(t *testing.T, s state)
		refreshes []string
		absent    bool
	}{
		{"objects added, deleted and overwritten", func(t *testing.T, s state) {
			s.put("GLACIER", 1000, "a/b/1")
			s.del(t, "a/b/2")
			s.put("STANDARD_IA", 0, "a/b/new")
		}, []string{"a/b/"}, false},
		{"a/b/ then a/", func(t *testing.T, s state) {
			s.put("GLACIER", 5, "a/b/c/3", "a/z", "a/")
			s.put("STANDARD", 0, "a/y")
		}, []string{"a/b/", "a/"}, false},
		{"a prefix emptied", func(t *testing.T, s state) { s.del(t, "gone/1", "gone/2") }, []string{"gone/"}, true},
		{"a new prefix", func(t *testing.T, s state) { s.put("STANDARD", 0, "new/1", "new/2") }, []string{"new/"}, false},
		{"a prefix over several list pages", func(t *testing.T, s state) {
			s.del(t, "big/0003", "big/1100")
			s.put("GLACIER", 77, "big/0500", "big/9999")
			s.put("STANDARD", 0, "big/0500a")
		}, []string{"big/"}, false},
		{"a prefix that is an object key, not ending at a /", func(t *testing.T, s state) {
			s.put("GLACIER", 3, "a", "a.txt", "a0", "a/b/1")
			s.put("STANDARD", 0, "a-1")
		}, []string{"a"}, false},
		{"the same prefix twice", func(t *testing.T, s state) { s.put("GLACIER", 9, "a/b/2") }, []string{"a/b/", "a/b/"}, false},
	}
	for _, p := range providers {
		t.Run(p.name, func(t *testing.T) {
			noCredentials(t)
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					ctx := context.Background()
					s, changed := baseState(), baseState()
					tc.change(t, changed)
					keys := stateKeys(s, changed)
					b := serveBucket(t, s)
					ds := listBucket(t, p, b)
					first := initialDigest(t, ds)
					before := objectReads(t, openVersion(t, ds, first), keys, probePrefixes)

					b.set(t, changed)
					src := openBucket(t, p, b)
					version := first
					var res refresh.Result
					for _, prefix := range tc.refreshes {
						res = prepareBucket(t, src, ds, version, prefix)
						version = res.ManifestSHA256
					}
					if res.Absent != tc.absent {
						t.Errorf("Absent %v, want %v", res.Absent, tc.absent)
					}

					fresh := listBucket(t, p, b)
					freshFirst := initialDigest(t, fresh)
					want := objectReads(t, openVersion(t, fresh, freshFirst), keys, probePrefixes)
					compareReads(t, "the refreshed version", objectReads(t, openVersion(t, ds, version), keys, probePrefixes), want)
					compareReads(t, "the first version", objectReads(t, openVersion(t, ds, first), keys, probePrefixes), before)
					if !tc.absent {
						last := tc.refreshes[len(tc.refreshes)-1]
						compareRows(t, "the refreshed rows", rawRows(t, openDataset(t, ds, version), last), rawRows(t, openDataset(t, fresh, freshFirst), last))
					}

					d := openDataset(t, ds, version)
					if err := d.CheckSchema(ctx); err != nil {
						t.Fatal(err)
					}
					if m := d.Metadata(); m.CommittedObjectBytes != nil || m.InitialManifestSHA256 == nil || *m.InitialManifestSHA256 != first || len(m.RefreshedRanges) == 0 {
						t.Fatalf("refreshed metadata: committed %v, initial %v, refreshed %d", m.CommittedObjectBytes, m.InitialManifestSHA256, len(m.RefreshedRanges))
					}
				})
			}
		})
	}
}

// prepareBucket refreshes prefix of the listing in ds at base from src,
// at eight workers, and fails the test on error.
func prepareBucket(t *testing.T, src *source.Source, ds, base, prefix string) refresh.Result {
	t.Helper()
	res, err := refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: base, Prefix: []byte(prefix),
		Workers: 8, MaxRowBytes: 1 << 24})
	if err != nil {
		t.Fatalf("Prepare %s: %v", prefix, err)
	}
	return res
}
