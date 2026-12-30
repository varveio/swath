// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/command"
	"github.com/varveio/swath/internal/replay/server"
	"github.com/varveio/swath/internal/replay/store"
	"github.com/varveio/swath/internal/replay/store/memstore"
	"github.com/varveio/swath/reader"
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
	// lists counts the list requests the proxy passed on, by their prefix
	// parameter.
	mu    sync.Mutex
	lists map[string]int
}

// serveBucket serves s until the test ends, the server's configuration
// changed by each of edit.
func serveBucket(t *testing.T, s state, edit ...func(*server.Config)) *bucket {
	t.Helper()
	b := &bucket{lists: map[string]int{}}
	b.set(t, s)
	cfg := server.Config{
		Bucket: bucketName, Host: "127.0.0.1", MetricsPort: -1,
		MaxConcurrentRequests: server.DefaultMaxConcurrentRequests,
		ResponseBufferBudget:  server.DefaultResponseBufferBudget, MaxResponseBytes: server.DefaultMaxResponseBytes,
		StopTimeout: server.DefaultStopTimeout, IdleTimeout: server.DefaultIdleTimeout, WriteTimeout: server.DefaultWriteTimeout,
		SlowRequestLog: -1, Store: (*swapStore)(b), ServingMode: "SORTED", FixtureIdentity: "refresh-test",
		Protocols:    []string{server.ProtocolS3, server.ProtocolGCS, server.ProtocolAzure},
		AzureAccount: server.DefaultAzureAccount, Log: io.Discard,
	}
	for _, f := range edit {
		f(&cfg)
	}
	srv, err := server.New(cfg)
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
	proxy.ErrorLog = log.New(io.Discard, "", 0) // a walk cancelled by a failure drops its other requests
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if f := b.fail.Load(); f != nil && (*f)(r) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if q := r.URL.Query(); q.Has("prefix") {
			b.mu.Lock()
			b.lists[q.Get("prefix")]++
			b.mu.Unlock()
			capPage(r, q)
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

// pageCap is the most keys the proxy lets one list answer hold, so that a
// prefix of a few hundred keys spans pages in every provider's protocol.
const pageCap = 100

// capPage lowers the page size r, a list request with query q, asks for to
// pageCap: S3's max-keys and GCS's maxResults when larger, and Azure's
// maxresults, which a client may leave to the service's 5,000.
func capPage(r *http.Request, q url.Values) {
	for _, name := range []string{"max-keys", "maxResults"} {
		if v, err := strconv.Atoi(q.Get(name)); err == nil && v > pageCap {
			q.Set(name, strconv.Itoa(pageCap))
		}
	}
	if q.Get("comp") == "list" {
		if v, err := strconv.Atoi(q.Get("maxresults")); err != nil || v > pageCap {
			q.Set("maxresults", strconv.Itoa(pageCap))
		}
	}
	r.URL.RawQuery = q.Encode()
}

// takeLists returns the list requests the proxy has passed on since the
// last call, by prefix, and forgets them.
func (b *bucket) takeLists() map[string]int {
	b.mu.Lock()
	defer b.mu.Unlock()
	sent := b.lists
	b.lists = map[string]int{}
	return sent
}

// listed is how many list requests of prefix the proxy has passed on.
func (b *bucket) listed(prefix string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lists[prefix]
}

// continued reports whether r continues a listing: it carries S3's
// continuation token or start-after, GCS's page token or start offset,
// or Azure's marker.
func continued(r *http.Request) bool {
	q := r.URL.Query()
	for _, name := range []string{"continuation-token", "start-after", "pageToken", "startOffset", "marker", "startFrom"} {
		if q.Get(name) != "" {
			return true
		}
	}
	return false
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
			o.Connection = &source.Options{Endpoint: b.endpoint, Anonymous: true, S3: source.S3Options{Region: "us-east-1", PathStyle: true}}
		},
		func(ctx context.Context, b *bucket) (*source.Source, error) {
			return s3.Open(ctx, bucketName, s3.Options{Endpoint: b.endpoint, PathStyle: true, Anonymous: true, Region: "us-east-1"})
		}},
	{"gcs", "gs://" + bucketName,
		func(o *command.ListOptions, b *bucket) {
			o.Connection = &source.Options{Endpoint: b.endpoint + "/storage/v1/", Anonymous: true}
		},
		func(ctx context.Context, b *bucket) (*source.Source, error) {
			return gcs.Open(ctx, bucketName, gcs.Options{Endpoint: b.endpoint + "/storage/v1/", Anonymous: true})
		}},
	{"azure", "az://" + server.DefaultAzureAccount + "/" + bucketName,
		func(o *command.ListOptions, b *bucket) {
			o.Connection = &source.Options{Endpoint: b.endpoint, Anonymous: true}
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
		out["page "+p] = pages(t, inv, p, 7)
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
						sent := b.listed(prefix)
						res = prepareBucket(t, src, ds, version, prefix)
						version = res.ManifestSHA256
						if prefix == "big/" && b.listed(prefix)-sent < 2 {
							t.Errorf("the refresh of big/ sent %d list requests, want several", b.listed(prefix)-sent)
						}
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

					if m := openDataset(t, ds, version).Metadata(); m.CommittedObjectBytes != nil || m.InitialManifestSHA256 == nil || *m.InitialManifestSHA256 != first || len(m.RefreshedRanges) == 0 {
						t.Fatalf("refreshed metadata: committed %v, initial %v, refreshed %d", m.CommittedObjectBytes, m.InitialManifestSHA256, len(m.RefreshedRanges))
					}
				})
			}
		})
	}
}

// prepareBucket refreshes prefix of the listing in ds at base from src,
// at eight workers, and fails the test on error.
// TestSignedPrefix: a prefix with the query of a signed URL, which a manifest
// and a patch would record, is refused before any request, and is in no error.
func TestSignedPrefix(t *testing.T) {
	noCredentials(t)
	b := serveBucket(t, baseState())
	p := providers[0]
	ds := listBucket(t, p, b)
	src := openBucket(t, p, b)
	base := initialDigest(t, ds)
	b.takeLists()
	for _, q := range []string{"?X-Amz-Signature=", "?a=b&sig=", "#X-Amz-Credential=", "%3FX-Amz-Security-Token=", "%253ftoken%253D"} {
		for _, prefix := range []string{"a" + q + "CANARY/", "a" + q + "CANARY"} {
			_, prepared := refresh.Prepare(t.Context(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: base, Prefix: []byte(prefix), Workers: 1})
			_, _, read := refresh.ReadPatch(t.Context(), refresh.ReadPatchRequest{Source: src, PatchDir: t.TempDir(), BaseManifest: baseManifest(t, ds, base), Prefix: []byte(prefix), Workers: 1})
			for what, err := range map[string]error{"Prepare": prepared, "ReadPatch": read, "CheckPatchBase": refresh.CheckPatchBase(baseManifest(t, ds, base), []byte(prefix))} {
				if !errors.Is(err, listing.ErrInvalidRequest) || strings.Contains(err.Error(), "CANARY") {
					t.Errorf("%s %q: %v", what, prefix, err)
				}
			}
		}
	}
	if sent := b.takeLists(); len(sent) > 0 {
		t.Errorf("listed %v", sent)
	}
	if now := initialDigest(t, ds); now != base {
		t.Error("the dataset changed")
	}
}

func prepareBucket(t *testing.T, src *source.Source, ds, base, prefix string) refresh.Result {
	t.Helper()
	res, err := refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: base, Prefix: []byte(prefix),
		Workers: 8})
	if err != nil {
		t.Fatalf("Prepare %s: %v", prefix, err)
	}
	return res
}

// TestPrepareBucketRefuses: a walk that a failed page or emit stops is
// ErrIncompleteWalk, or emit's error, and leaves no version; a listing of
// another bucket or provider, of versions, filtered, without its list of
// collected columns or with one a walk does not read, or scoped to a
// prefix the request's does not begin with is ErrIncompatibleDataset; a
// prefix that is not UTF-8 is listing.ErrInvalidRequest.
func TestPrepareBucketRefuses(t *testing.T) {
	for _, p := range providers {
		t.Run(p.name, func(t *testing.T) {
			noCredentials(t)
			ctx := context.Background()
			b := serveBucket(t, baseState())
			src := openBucket(t, p, b)
			req := func(ds, prefix string) refresh.Request {
				return refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds), Prefix: []byte(prefix), Workers: 4}
			}

			ds := listBucket(t, p, b)
			b.failWhen(func(r *http.Request) bool {
				return strings.HasPrefix(r.URL.Query().Get("prefix"), "big/") && continued(r)
			})
			_, err := refresh.Prepare(ctx, req(ds, "big/"))
			b.failWhen(nil)
			if !errors.Is(err, refresh.ErrIncompleteWalk) {
				t.Fatalf("a page refused: %v, want ErrIncompleteWalk", err)
			}
			assertNothingStaged(t, ds)
			stop := errors.New("stop")
			r := req(ds, "big/")
			batches := 0
			r.Emit = func(listing.WalkBatch) error {
				if batches++; batches < 3 {
					return nil
				}
				return stop
			}
			if _, err := refresh.Prepare(ctx, r); !errors.Is(err, stop) || batches != 3 {
				t.Fatalf("emit stopped the listing: %v after %d batches, want its error at the third", err, batches)
			}
			cancelled, cancel := context.WithCancel(ctx)
			r = req(ds, "big/")
			r.Emit = func(listing.WalkBatch) error {
				cancel()
				return nil
			}
			if _, err := refresh.Prepare(cancelled, r); !errors.Is(err, context.Canceled) {
				t.Fatalf("a context cancelled during the listing: %v, want context.Canceled", err)
			}
			assertNoVersion(t, ds)
			assertNothingStaged(t, ds)
			if _, err := refresh.Prepare(ctx, req(ds, "a/\xff")); !errors.Is(err, listing.ErrInvalidRequest) {
				t.Fatalf("a prefix that is not UTF-8: %v, want ErrInvalidRequest", err)
			}

			for _, c := range []struct {
				name string
				edit func(ext map[string]any)
				list func(*command.ListOptions)
			}{
				{"another bucket", func(ext map[string]any) {
					src := ext["source"].(map[string]any)
					src["container"], src["uri"] = "other", strings.Replace(src["uri"].(string), bucketName, "other", 1)
				}, nil},
				{"another account or bucket in the URI alone", func(ext map[string]any) {
					src := ext["source"].(map[string]any)
					src["uri"] = strings.Replace(src["uri"].(string), "://", "://x", 1)
				}, nil},
				{"another kind of source", func(ext map[string]any) { ext["source"].(map[string]any)["kind"] = "local" }, nil},
				{"no list of collected columns", func(ext map[string]any) { delete(ext, "collected") }, nil},
				{"a column a walk does not read", func(ext map[string]any) { ext["collected"] = map[string]any{"columns": []string{"content_language"}} }, nil},
				{"a metadata tier", func(ext map[string]any) { ext["collected"] = map[string]any{"metadata": "stat", "columns": []string{}} }, nil},
				{"filtered", nil, func(o *command.ListOptions) { o.MinSize = new(int64(2)) }},
				{"scoped to another prefix", nil, func(o *command.ListOptions) { o.Source = p.uri + "/keep/" }},
			} {
				ds := listBucket(t, p, b, func(o *command.ListOptions) {
					if c.list != nil {
						c.list(o)
					}
				})
				if c.edit != nil {
					editManifest(t, ds, c.edit)
				}
				if _, err := refresh.Prepare(ctx, req(ds, "a/b/")); !errors.Is(err, refresh.ErrIncompatibleDataset) {
					t.Errorf("%s: %v, want ErrIncompatibleDataset", c.name, err)
				}
			}

			ds = listBucket(t, p, b)
			versions := map[string]reader.SchemaID{"s3": reader.S3VersionsV1, "gcs": reader.GCSGenerationsV1, "azure": reader.AzureVersionsV1}
			editSchemaID(t, ds, string(versions[p.name]))
			if _, err := refresh.Prepare(ctx, req(ds, "a/b/")); !errors.Is(err, refresh.ErrIncompatibleDataset) {
				t.Errorf("a listing of versions: %v, want ErrIncompatibleDataset", err)
			}

			for _, other := range providers {
				if other.name == p.name {
					continue
				}
				ds := listBucket(t, other, b)
				if _, err := refresh.Prepare(ctx, req(ds, "a/b/")); !errors.Is(err, refresh.ErrIncompatibleDataset) {
					t.Errorf("a listing through %s: %v, want ErrIncompatibleDataset", other.name, err)
				}
			}
		})
	}
}

// TestPrepareBucketScopedListing: a listing of the prefix "a/" takes a
// refresh of a prefix inside it, whose rows are a fresh listing's.
func TestPrepareBucketScopedListing(t *testing.T) {
	for _, p := range providers {
		t.Run(p.name, func(t *testing.T) {
			noCredentials(t)
			s := baseState()
			b := serveBucket(t, s)
			scoped := func(o *command.ListOptions) { o.Source = p.uri + "/a/" }
			ds := listBucket(t, p, b, scoped)
			s.put("GLACIER", 4, "a/b/2", "a/b/9")
			b.set(t, s)

			res := prepareBucket(t, openBucket(t, p, b), ds, initialDigest(t, ds), "a/b/")
			fresh := listBucket(t, p, b, scoped)
			compareRows(t, "the refreshed rows", rawRows(t, openDataset(t, ds, res.ManifestSHA256), "a/"), rawRows(t, openDataset(t, fresh, initialDigest(t, fresh)), "a/"))
		})
	}
}

// TestPrepareBucketVersions: a refresh of an unchanged prefix writes the
// part the version it builds on names, with every row of the listing's
// (S3's owner columns included when the listing collected them); a page
// token issued before a refresh continues after it, by key, over the new
// rows; Prune removes a version no longer kept and keeps the one kept.
func TestPrepareBucketVersions(t *testing.T) {
	for _, p := range providers {
		t.Run(p.name, func(t *testing.T) {
			noCredentials(t)
			ctx := context.Background()
			s := baseState()
			b := serveBucket(t, s)
			var opts []func(*command.ListOptions)
			if p.name == "s3" {
				opts = append(opts, func(o *command.ListOptions) { o.S3FetchOwner = true })
			}
			ds := listBucket(t, p, b, opts...)
			first := initialDigest(t, ds)
			initial := rawRows(t, openDataset(t, ds, first), "big/")
			src := openBucket(t, p, b)

			r1 := prepareBucket(t, src, ds, first, "big/")
			r2 := prepareBucket(t, src, ds, r1.ManifestSHA256, "big/")
			if a, b := refreshPartsOf(t, ds, r1.ManifestSHA256), refreshPartsOf(t, ds, r2.ManifestSHA256); len(a) == 0 || !slices.Equal(a, b) {
				t.Fatalf("an unchanged prefix wrote %s, then %s", a, b)
			}
			compareRows(t, "the unchanged prefix", rawRows(t, openParts(t, ds, r1.ManifestSHA256), "big/"), rawRows(t, openDataset(t, ds, first), "big/"))
			if p.name == "s3" {
				for key, cols := range rawRows(t, openParts(t, ds, r1.ManifestSHA256), "big/") {
					if !strings.HasPrefix(cols["owner_id"], "owner-") {
						t.Fatalf("%s: owner_id %q, want the listing's owner", key, cols["owner_id"])
					}
					break
				}
			}

			page, err := openVersion(t, ds, first).Page(ctx, listing.PageRequest{Prefix: []byte("big/"), Limit: 10})
			if err != nil || page.Next == "" {
				t.Fatalf("first page: %v, next %q", err, page.Next)
			}
			last := string(page.Entries[len(page.Entries)-1].Key)
			s.del(t, "big/0010", "big/0012")
			s.put("GLACIER", 8, "big/0011", "big/00105")
			b.set(t, s)
			r3 := prepareBucket(t, src, ds, r2.ManifestSHA256, "big/")
			next, err := openVersion(t, ds, r3.ManifestSHA256).Page(ctx, listing.PageRequest{Prefix: []byte("big/"), Limit: 10, Token: page.Next})
			if err != nil {
				t.Fatalf("the token after a refresh: %v", err)
			}
			fresh := listBucket(t, p, b, opts...)
			var want []string
			for _, e := range walkEntries(t, openVersion(t, fresh, initialDigest(t, fresh)), "big/") {
				if string(e.Key) > last && len(want) < 10 {
					want = append(want, describe(e))
				}
			}
			var got []string
			for _, e := range next.Entries {
				got = append(got, describe(e))
			}
			if !slices.Equal(got, want) {
				t.Fatalf("the page after %q:\n got %q\nwant %q", last, got, want)
			}

			if err := refresh.Prune(ctx, ds, []string{r3.ManifestSHA256}); err != nil {
				t.Fatal(err)
			}
			for _, v := range []string{r1.ManifestSHA256, r2.ManifestSHA256} {
				if _, err := reader.OpenDirSnapshot(ctx, ds, v, seekparquet.OpenOptions{}); err == nil {
					t.Fatalf("snapshot %s still opens after Prune", v)
				}
			}
			compareRows(t, "the kept version", rawRows(t, openDataset(t, ds, r3.ManifestSHA256), "big/"), rawRows(t, openDataset(t, fresh, initialDigest(t, fresh)), "big/"))
			compareRows(t, "manifest.json after Prune", rawRows(t, openDataset(t, ds, first), "big/"), initial)
		})
	}
}

// walkEntries is every entry at or under prefix in inv, in key order.
func walkEntries(t *testing.T, inv *view.Inventory, prefix string) []listing.Entry {
	t.Helper()
	var out []listing.Entry
	if _, err := inv.Walk(context.Background(), listing.WalkRequest{Prefix: []byte(prefix), Workers: 1}, func(b listing.WalkBatch) error {
		for _, e := range b.Entries {
			e.Key = slices.Clone(e.Key)
			out = append(out, e)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(out, func(a, b listing.Entry) int { return strings.Compare(string(a.Key), string(b.Key)) })
	return out
}

// editSchemaID rewrites manifest.json's schema_id.
func editSchemaID(t *testing.T, ds, id string) {
	t.Helper()
	path := filepath.Join(ds, seekparquet.ManifestName)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	m, err := seekparquet.ParseManifest(raw, seekparquet.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	m.SchemaID = id
	if raw, err = seekparquet.MarshalManifest(m); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestPrepareBucketProvesRefreshedPrefix: where the listing proves nothing
// absent (it could not read some objects), the refreshed prefix is proven
// by the refresh's complete walk: a key gone from it is absent, its walk
// and summary are complete; a key outside it stays unknown.
func TestPrepareBucketProvesRefreshedPrefix(t *testing.T) {
	for _, p := range providers {
		t.Run(p.name, func(t *testing.T) {
			noCredentials(t)
			ctx := context.Background()
			s := baseState()
			b := serveBucket(t, s)
			ds := listBucket(t, p, b)
			editManifest(t, ds, func(ext map[string]any) {
				cov := ext["coverage"].(map[string]any)
				cov["complete"], cov["unreadable"] = false, 2
			})
			first := initialDigest(t, ds)
			s.del(t, "a/b/2")
			b.set(t, s)

			before := openVersion(t, ds, first)
			if r, err := before.Lookup(ctx, []byte("a/b/2")); err != nil || r.State != listing.LookupPresent {
				t.Fatalf("before: %v %v", r.State, err)
			}
			inv := openVersion(t, ds, prepareBucket(t, openBucket(t, p, b), ds, first, "a/b/").ManifestSHA256)
			for key, want := range map[string]listing.LookupState{"a/b/2": listing.LookupAbsent, "a/b/zz": listing.LookupAbsent, "keep/zz": listing.LookupUnknown, "a/zz": listing.LookupUnknown} {
				if r, err := inv.Lookup(ctx, []byte(key)); err != nil || r.State != want {
					t.Errorf("Lookup %q: %v %v, want %v", key, r.State, err, want)
				}
			}
			for prefix, want := range map[string]bool{"a/b/": true, "a/b/c/": true, "a/": false, "keep/": false} {
				w, err := inv.Walk(ctx, listing.WalkRequest{Prefix: []byte(prefix)}, func(listing.WalkBatch) error { return nil })
				if err != nil || w.Complete != want {
					t.Errorf("Walk %q: complete %v %v, want %v", prefix, w.Complete, err, want)
				}
				sums, _, err := inv.Summarize(ctx, []listing.Target{{Key: []byte(prefix), Subtree: true}}, listing.SummaryOptions{})
				if err != nil || sums[0].Complete != want {
					t.Errorf("Summarize %q: complete %v %v, want %v", prefix, sums[0].Complete, err, want)
				}
			}
		})
	}
}

// TestPrepareBucketSeveralParts: with parts cut small, a refresh of a
// prefix of over a thousand keys writes several parts, and every row of
// the new version is a fresh listing's.
func TestPrepareBucketSeveralParts(t *testing.T) {
	defer func(size int64) { *refresh.PartSize = size }(*refresh.PartSize)
	*refresh.PartSize = 256

	for _, p := range providers {
		t.Run(p.name, func(t *testing.T) {
			noCredentials(t)
			s := baseState()
			b := serveBucket(t, s)
			ds := listBucket(t, p, b)
			s.del(t, "big/0003", "big/1100")
			s.put("GLACIER", 77, "big/0500", "big/9999")
			b.set(t, s)

			res := prepareBucket(t, openBucket(t, p, b), ds, initialDigest(t, ds), "big/")
			if parts := refreshPartsOf(t, ds, res.ManifestSHA256); len(parts) < 5 {
				t.Fatalf("the refresh wrote %d parts, want several", len(parts))
			}
			fresh := listBucket(t, p, b)
			compareRows(t, "the refreshed version", rawRows(t, openDataset(t, ds, res.ManifestSHA256), ""), rawRows(t, openDataset(t, fresh, initialDigest(t, fresh)), ""))
		})
	}
}

// TestPrepareBucketFolderWalk: a bucket on a store that does not list in
// byte order (Cloudflare R2), opened as one by source.S3Options.Compat
// behind a host name that does not say so, is walked folder by folder,
// each key once, and takes a refresh by that folder walk: each folder
// under the prefix is listed by its own requests, and every row of the
// new version is a fresh listing's.
func TestPrepareBucketFolderWalk(t *testing.T) {
	noCredentials(t)
	ctx := context.Background()
	p := providers[0]
	s := baseState()
	b := serveBucket(t, s)
	ds := listBucket(t, p, b)
	src, err := source.Open(ctx, "s3://"+bucketName, source.Options{Endpoint: b.endpoint, Anonymous: true, S3: source.S3Options{PathStyle: true, Region: "us-east-1", Compat: string(s3.CompatR2)}})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	sent := b.listed("a/b/")
	var walked []string
	if _, err := src.Walk(ctx, listing.WalkRequest{Prefix: []byte("a/")}, func(w listing.WalkBatch) error {
		walked = append(walked, keysOf(w.Entries)...)
		return nil
	}); err != nil {
		t.Fatalf("a live walk of the bucket: %v", err)
	}
	slices.Sort(walked)
	if want := []string{"a/", "a/b/1", "a/b/2", "a/b/c/3", "a/z"}; !slices.Equal(walked, want) {
		t.Fatalf("the walk of a/ emitted %q, want %q", walked, want)
	}
	if b.listed("a/b/") == sent {
		t.Fatal("the walk sent no list request of the folder a/b/: it did not walk folders")
	}

	s.put("GLACIER", 5, "a/b/c/3", "a/b/c/d/4", "a/z")
	s.del(t, "a/b/2")
	b.set(t, s)
	sent = b.listed("a/b/c/")
	res := prepareBucket(t, src, ds, initialDigest(t, ds), "a/")
	if b.listed("a/b/c/") == sent {
		t.Fatal("the refresh sent no list request of the folder a/b/c/: it did not walk folders")
	}
	fresh := listBucket(t, p, b)
	compareRows(t, "the refreshed version", rawRows(t, openDataset(t, ds, res.ManifestSHA256), ""), rawRows(t, openDataset(t, fresh, initialDigest(t, fresh)), ""))
}

// TestPrepareBucketHierarchical: an Azure account with a hierarchical
// namespace, which a listing walks directory by directory, takes a
// refresh of a directory by that walk, with the directory's own row,
// which the walk of the directory does not list, read by the provider's
// lookup. Every row of the new version is a fresh listing's: of a
// directory whose content changed, of one new since the listing, its own
// row included, and of one gone, whose own row goes with it and which
// alone is Absent. A prefix that names no directory is refused.
func TestPrepareBucketHierarchical(t *testing.T) {
	noCredentials(t)
	ctx := context.Background()
	p := providers[2]
	s := state{}
	s.put("Hot", 0, "d/x", "d/sub/y", "d/sub/z", "d/sub/deep/w", "d/old/a", "e/1", "top")
	b := serveBucket(t, s, func(c *server.Config) { c.AzureHNS = true })
	ds := listBucket(t, p, b)
	first := initialDigest(t, ds)
	if rows := rawRows(t, openDataset(t, ds, first), "d/sub/"); rows["d/sub/deep/"] == nil || rows["d/sub/"] == nil {
		t.Fatalf("the listing holds no directory rows at and under d/sub/ (%d rows): the fixture was not listed as a hierarchical namespace", len(rows))
	}

	s.del(t, "d/sub/y", "d/old/a")
	s.put("Cool", 9, "d/sub/z", "d/sub/more/v", "d/new/v")
	b.set(t, s)
	src := openBucket(t, p, b)
	version := first
	for _, prefix := range []string{"d/sub/", "d/new/", "d/old/"} {
		var emitted []string
		res, err := refresh.Prepare(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: version, Prefix: []byte(prefix), Workers: 8,
			Emit: func(b listing.WalkBatch) error {
				emitted = append(emitted, keysOf(b.Entries)...)
				return nil
			}})
		if err != nil {
			t.Fatalf("Prepare %s: %v", prefix, err)
		}
		if got, want := rangeKeys(res.Replaced), []string{fmt.Sprintf("%q", prefix), fmt.Sprintf("%q", prefix[:len(prefix)-1]+"0")}; !slices.Equal(got, want) {
			t.Fatalf("%s: replaced %q, want %q: the directory's own key and every key under it", prefix, got, want)
		}
		if res.Summary.Namespace != listing.NamespaceHierarchical {
			t.Fatalf("%s: the summary's namespace is %q", prefix, res.Summary.Namespace)
		}
		gone := prefix == "d/old/"
		if res.Absent != gone || gone != (len(emitted) == 0) || !gone && emitted[0] != prefix {
			t.Fatalf("%s: Absent %v, emitted %q; want the directory's own entry first, and nothing of a directory that is gone", prefix, res.Absent, emitted)
		}
		version = res.ManifestSHA256
	}
	fresh := listBucket(t, p, b)
	compareRows(t, "the refreshed version", rawRows(t, openDataset(t, ds, version), ""), rawRows(t, openDataset(t, fresh, initialDigest(t, fresh)), ""))

	for _, digest := range []string{first, version} {
		if ns := openDataset(t, ds, digest).Metadata().Source.Namespace; ns == nil || *ns != "hierarchical" {
			t.Fatalf("version %s: source.namespace %v, want hierarchical, which a refresh keeps", digest, ns)
		}
	}

	_, err := refresh.Prepare(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: first, Prefix: []byte("d/su")})
	if !errors.Is(err, listing.ErrUnsupported) {
		t.Fatalf("a prefix that ends inside a name: %v, want listing.ErrUnsupported", err)
	}
}

// TestPrepareBucketNamespaceChanged: an account upgraded from a flat to a
// hierarchical namespace since the listing takes no refresh, whose new
// version would say flat of a listing with directory rows.
func TestPrepareBucketNamespaceChanged(t *testing.T) {
	noCredentials(t)
	p := providers[2]
	s := state{}
	s.put("Hot", 0, "d/x")
	ds := listBucket(t, p, serveBucket(t, s))
	upgraded := serveBucket(t, s, func(c *server.Config) { c.AzureHNS = true })

	_, err := refresh.Prepare(context.Background(), refresh.Request{Source: openBucket(t, p, upgraded), DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds), Prefix: []byte("d/")})
	if !errors.Is(err, refresh.ErrIncompatibleDataset) || !strings.Contains(err.Error(), "namespace was flat and is now hierarchical") {
		t.Fatalf("%v, want refresh.ErrIncompatibleDataset naming both namespaces", err)
	}
}

// TestPrepareBucketOnePage: a refresh of a prefix whose keys fit in one
// page sends one list request of that prefix, at the default concurrency
// as at one worker, and the refreshed version's rows are a fresh
// listing's.
func TestPrepareBucketOnePage(t *testing.T) {
	const prefix = "a/b/"
	for _, p := range providers {
		for _, workers := range []int{0, 1} {
			t.Run(fmt.Sprintf("%s/workers %d", p.name, workers), func(t *testing.T) {
				noCredentials(t)
				s := baseState()
				b := serveBucket(t, s)
				ds := listBucket(t, p, b)
				s.put("GLACIER", 4, "a/b/2", "a/b/9")
				b.set(t, s)
				src := openBucket(t, p, b)

				sent := b.listed(prefix)
				res, err := refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds),
					Prefix: []byte(prefix), Workers: workers})
				if err != nil {
					t.Fatal(err)
				}
				if n := b.listed(prefix) - sent; n != 1 {
					t.Errorf("the refresh sent %d list requests of %s, want one", n, prefix)
				}
				fresh := listBucket(t, p, b)
				compareRows(t, "the refreshed version", rawRows(t, openDataset(t, ds, res.ManifestSHA256), ""), rawRows(t, openDataset(t, fresh, initialDigest(t, fresh)), ""))
			})
		}
	}
}

// TestPrepareBucketLiteralPrefix: a refresh's prefix is a key's own bytes,
// never read as part of an address: what a URL would escape or cut at, and
// what an az:// root would take for its shared access signature, reach the
// store as they are, and only that prefix's rows are replaced.
func TestPrepareBucketLiteralPrefix(t *testing.T) {
	for _, p := range providers {
		for _, prefix := range []string{"esc/a?b=1/", "esc/a?design=1/", "esc/a?b/", "esc/a#b/", "esc/a%2Fb/", "esc/a+b/", "/esc//"} {
			t.Run(p.name+" "+prefix, func(t *testing.T) {
				noCredentials(t)
				s := state{}
				s.put("STANDARD", 0, "esc/a", "esc/a/x", prefix+"x", prefix+"y", "zz")
				b := serveBucket(t, s)
				ds := listBucket(t, p, b)
				s.put("GLACIER", 4, prefix+"x", prefix+"z")
				s.del(t, prefix+"y")
				b.set(t, s)
				src := openBucket(t, p, b)

				b.takeLists()
				res := prepareBucket(t, src, ds, initialDigest(t, ds), prefix)
				if sent, want := b.takeLists(), map[string]int{prefix: 1}; !maps.Equal(sent, want) {
					t.Errorf("the refresh listed %v, want %v", sent, want)
				}
				fresh := listBucket(t, p, b)
				compareRows(t, "the refreshed version", rawRows(t, openDataset(t, ds, res.ManifestSHA256), ""), rawRows(t, openDataset(t, fresh, initialDigest(t, fresh)), ""))
			})
		}
	}
}
