// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/source/tree"
	"github.com/varveio/swath/reader/listing"
)

// r2Bucket serves keys from the R2 fake (s3test.R2: R2's measured order,
// NFC prefix matching and grouping, first-page start-after exclusion).
func r2Bucket(t *testing.T, keys []string) (*s3test.R2, string) {
	t.Helper()
	f := s3test.NewR2(keys)
	return f, s3test.Serve(t, f)
}

// r2Options list the fake at url, anonymously.
func r2Options(url string) Options {
	return Options{Endpoint: url, PathStyle: true, Anonymous: true, Region: "us-east-1"}
}

// treeList opens root with opt as the folder walk and lists it through the
// order stage (sorted output, which checks order) with workers.
func treeList(t *testing.T, root string, opt Options, workers int) ([]Row, *OpenedTree, error) {
	t.Helper()
	s3test.NoCredentials(t)
	opt.Workers = workers
	inv, err := Open(context.Background(), root, opt)
	if err != nil {
		return nil, nil, err
	}
	o, ok := inv.(*OpenedTree)
	if !ok {
		t.Fatalf("opened %T, want the folder walk", inv)
	}
	c := &collect{}
	_, err = order.Run[tree.FolderRange, Object](context.Background(), o.Walker, c, &Schema, order.Options{Workers: workers, Budget: 64 << 20})
	return c.rows, o, err
}

// r2Rows are the rows keys must list as: sorted as raw bytes, each with
// the fake's payload (its size the key's length, its ETag the key's MD5,
// its time a second per position in keys, STANDARD), worked out here,
// not read from the fake.
func r2Rows(keys []string) []Row {
	at := time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC)
	rows := make([]Row, len(keys))
	for i, k := range keys {
		sum := md5.Sum([]byte(k))
		rows[i] = Row{Key: k, Data: Object{Size: int64(len(k)), ETag: hex.EncodeToString(sum[:]), StorageClass: "STANDARD",
			Mtime: at.Add(time.Duration(i) * time.Second).UnixMicro()}}
	}
	slices.SortFunc(rows, func(a, b Row) int { return strings.Compare(a.Key, b.Key) })
	return rows
}

// sameRows fails unless got is want: keys and payloads, in order.
func sameRows(t *testing.T, what string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d rows, want %d\n got %q\nwant %q", what, len(got), len(want), keysOf(got), keysOf(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s: row %d\n got %+v\nwant %+v", what, i, got[i], want[i])
		}
	}
}

// noSeek fails if any request sent a start-after, or listed without the
// delimiter.
func noSeek(t *testing.T, f *s3test.R2) {
	t.Helper()
	for _, q := range f.Log() {
		if q.Has("start-after") || q.Get("delimiter") != "/" {
			t.Fatalf("request %v: the folder walk sends no start-after, and always the delimiter", q)
		}
	}
}

// r2Keys are keys R2 orders differently from bytes: markers that sort
// after their children, keys that are proper prefixes of others (sidecar
// files), empty segments and slash-only keys, a deep chain, a decomposed
// folder with one spelling, and high code points.
func r2Keys() []string {
	keys := []string{"/", "//", "///x", "a", "a-b", "a.b", "a.jpg", "a.jpg.orig", "a.jpg_", "a/", "a//", "a//b", "a/x", "a/x/", "a/x/y",
		"a0", "d/", "d/0", "d/0/", "d/9", "d/:", "nfd/é/x", "nfd/é/y", "nfd/f", "x.png", "x.png.metadata.json", "z~", "\x7f", "日本/x", "\U0010FFFF"}
	deep := "deep/"
	for i := range 20 {
		deep += fmt.Sprintf("%d/", i)
		keys = append(keys, deep, deep+"leaf")
	}
	return keys
}

// TestTreeListsR2Exact: the folder walk lists the R2 fake exactly (keys and
// payloads, in byte order) at every page size and worker count, without
// ever sending a start-after.
func TestTreeListsR2Exact(t *testing.T) {
	keys := r2Keys()
	want := r2Rows(keys)
	f, u := r2Bucket(t, keys)
	if slices.IsSorted(f.Keys()) {
		t.Fatal("the fixture lists in byte order on the fake: it tests nothing")
	}
	for _, page := range []int{1, 2, 1000} {
		for _, workers := range []int{1, 3, 16} {
			opt := r2Options(u)
			opt.Listing, opt.Policy.PageSize = ListingTree, page
			rows, o, err := treeList(t, "s3://bkt", opt, workers)
			if err != nil {
				t.Fatalf("page %d, workers %d: %v", page, workers, err)
			}
			sameRows(t, fmt.Sprintf("page %d, workers %d", page, workers), rows, want)
			st := o.stats()
			if st.Listing != "tree" || st.ListingReason != reasonExplicitTree || st.Counters.Value("tree.objects") != int64(len(keys)) ||
				st.Counters.Value("tree.markers") == 0 || o.Folders.Staged() != 0 || o.Listed() != int64(len(keys)) || !o.Report().Coverage.Complete {
				t.Fatalf("stats %+v, staged %d", st, o.Folders.Staged())
			}
		}
	}
	noSeek(t, f)
}

// markerKeys are the live silent miss's bucket: 40 folders, each a marker
// (f000/) and 30 keys, which R2 lists before the marker.
func markerKeys() []string {
	var keys []string
	for f := range 40 {
		keys = append(keys, fmt.Sprintf("f%03d/", f))
		for k := range 30 {
			keys = append(keys, fmt.Sprintf("f%03d/%04d", f, k))
		}
	}
	return keys
}

// TestTreeMarkersOnR2 lists the 1,240 keys exactly at 32 workers, as asked
// (--s3-listing tree) and as the default on an R2 endpoint chooses, which
// tells Warn why. The R2 endpoint is named in Options.Endpoint; the
// requests go to the fake through a supplied client.
func TestTreeMarkersOnR2(t *testing.T) {
	keys := markerKeys()
	want := r2Rows(keys)
	f, u := r2Bucket(t, keys)
	opt := r2Options(u)
	opt.Listing = ListingTree
	rows, _, err := treeList(t, "s3://bkt", opt, 32)
	if err != nil {
		t.Fatal(err)
	}
	sameRows(t, "--s3-listing tree", rows, want)
	noSeek(t, f)

	c, err := client.New(context.Background(), client.Config{Endpoint: u, PathStyle: true, Anonymous: true, Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	var warned []string
	auto := Options{Endpoint: "https://0123456789abcdef.eu.r2.cloudflarestorage.com", Client: c,
		Warn: func(code, msg string) { warned = append(warned, code+": "+msg) }}
	rows, o, err := treeList(t, "s3://bkt", auto, 32)
	if err != nil {
		t.Fatal(err)
	}
	sameRows(t, "auto on R2", rows, want)
	if st := o.stats(); st.ListingReason != reasonR2Endpoint || !st.R2Endpoint {
		t.Fatalf("stats %+v", st)
	}
	if len(warned) != 1 || !strings.HasPrefix(warned[0], source.WarnTreeListing+": Cloudflare R2 does not list keys in byte order") {
		t.Fatalf("warned %q", warned)
	}
}

// TestRangeEngineOnR2 documents the hazard the folder walk exists for: the
// range engine, seeded from folder names, against R2's order either stops
// with a protocol violation or, as live on 2026-11-27, ends without an
// error with the folder markers missing (R2 sends f000/0000 before f000/,
// so the range below f000/ ends without it, and the next range's
// start-after=f000/ drops it from its first page). It never lists the
// bucket exactly.
func TestRangeEngineOnR2(t *testing.T) {
	keys := markerKeys()
	_, u := r2Bucket(t, keys)
	silent := 0
	for _, workers := range []int{1, 8, 32} {
		opt := r2Options(u)
		opt.Bucket, opt.Workers, opt.Policy = s3test.Name, workers, keyrange.Policy{Seed: true}
		s3test.NoCredentials(t)
		p, err := New(context.Background(), opt)
		if err != nil {
			t.Fatal(err)
		}
		c := &collect{}
		_, err = order.Run[Range, Object](context.Background(), p, c, &Schema, order.Options{Workers: workers, Budget: 64 << 20})
		got := keysOf(c.rows)
		missing := 0
		for _, k := range keys {
			if !slices.Contains(got, k) {
				missing++
			}
		}
		switch {
		case err != nil && errors.Is(err, source.ErrProtocol):
		case err == nil && missing > 0:
			silent++
			t.Logf("workers %d: exit 0 with %d of %d keys missing", workers, missing, len(keys))
		default:
			t.Fatalf("workers %d: err %v, %d missing: the range engine listed R2's order exactly", workers, err, missing)
		}
	}
	if silent == 0 {
		t.Fatal("no silent miss reproduced: the fake no longer models the live failure")
	}
}

// TestTreeAliasFolders: R2 merges the decomposed and composed spellings of
// one folder into one common prefix; listing it returns keys whose raw
// bytes do not start with it, and the walk stops (protocol) instead of
// misplacing or dropping them.
func TestTreeAliasFolders(t *testing.T) {
	keys := []string{"é/!", "é/x", "f"}
	f, u := r2Bucket(t, keys)
	opt := r2Options(u)
	opt.Listing = ListingTree
	_, o, err := treeList(t, "s3://bkt", opt, 2)
	if !errors.Is(err, source.ErrProtocol) {
		t.Fatalf("err %v", err)
	}
	if v := o.stats().Counters.Value("tree.violations.raw_prefix"); v != 1 {
		t.Fatalf("raw-prefix violations %d (%v)", v, err)
	}
	// The two spellings read apart in the message (%+q), and a stopped
	// walk does not claim its scope.
	if !strings.Contains(err.Error(), `e\u0301/`) || !strings.Contains(err.Error(), `\u00e9/x`) {
		t.Fatalf("message %q does not tell the spellings apart", err)
	}
	if r := o.Report(); r.Coverage.Complete || r.Coverage.StopReason != "" {
		t.Fatalf("a stopped walk's coverage %+v", r.Coverage)
	}
	noSeek(t, f)
}

// TestTreeScopeAlias: a source prefix that does not end in '/' starts at
// its folder and keeps by raw bytes. R2 merges the spellings of a folder
// into one common prefix spelled as its first key in R2's order
// (e\u0301/x and \u00e9/! group under \u00e9/; the Kelvin sign \u212a
// groups with K; \u00e9\u0323 with \u1eb9\u0301), which may then hold
// keys of the prefix: such a folder outside the prefix stops the run
// (protocol) before any request to it, naming it, and the run says to
// give a prefix ending in '/'. An ASCII folder outside the scope is never
// listed.
func TestTreeScopeAlias(t *testing.T) {
	for _, tc := range []struct {
		name, prefix, folder string
		keys                 []string
	}{
		{"nfd under nfc", "e", "\u00e9/", []string{"e\u0301/x", "\u00e9/!", "f"}},
		{"deep", "e", "\u00e9/", []string{"e\u0301/a/2", "\u00e9/a/1", "f"}},
		{"kelvin", "d/K", "d/\u212a/", []string{"d/\u212a/a", "d/K/b", "d/L"}},
		{"reordered marks", "\u00e9", "\u1eb9\u0301/", []string{"\u1eb9\u0301/!", "\u00e9\u0323/x", "\u00e9z"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, u := r2Bucket(t, tc.keys)
			opt := r2Options(u)
			opt.Listing = ListingTree
			rows, o, err := treeList(t, "s3://bkt/"+tc.prefix, opt, 2)
			if !errors.Is(err, source.ErrProtocol) || !strings.Contains(err.Error(), fmt.Sprintf("%+q", tc.folder)) {
				t.Fatalf("err %v, rows %q", err, keysOf(rows))
			}
			if v := o.stats().Counters.Value("tree.violations.scope_alias"); v != 1 {
				t.Fatalf("scope_alias violations %d (%v)", v, err)
			}
			for _, q := range f.Log() {
				if q.Get("prefix") == tc.folder {
					t.Fatalf("listed %+q before refusing it", tc.folder)
				}
			}
			noSeek(t, f)
		})
	}
	keys := []string{"lo/x", "logs", "logs-old/a", "logs/b", "lz/q", "m/1"}
	f, u := r2Bucket(t, keys)
	opt := r2Options(u)
	opt.Listing = ListingTree
	rows, _, err := treeList(t, "s3://bkt/logs", opt, 2)
	if err != nil || !slices.Equal(keysOf(rows), []string{"logs", "logs-old/a", "logs/b"}) {
		t.Fatalf("%q, %v", keysOf(rows), err)
	}
	for _, q := range f.Log() {
		if p := q.Get("prefix"); p != "" && !strings.HasPrefix(p, "logs") {
			t.Fatalf("listed %q, an ASCII folder outside the scope", p)
		}
	}
}

// TestTreeRetainedBytes: a folder is charged what its pages retain. Keys
// of decomposed characters are three times longer URL-encoded than raw
// (e\u0301 is %CC%81 and an e), and a decoded page keeps its encoded
// arena, so the folder's staging is at least the encoded keys' bytes.
func TestTreeRetainedBytes(t *testing.T) {
	var keys []string
	var encoded int64
	for i := range 20 {
		k := fmt.Sprintf("p/%02d", i) + strings.Repeat("\u00e9", 300)
		keys = append(keys, k)
		encoded += int64(len(url.QueryEscape(k)))
	}
	_, u := r2Bucket(t, keys)
	opt := r2Options(u)
	opt.Listing = ListingTree
	rows, o, err := treeList(t, "s3://bkt/p/", opt, 1)
	if err != nil || len(rows) != len(keys) {
		t.Fatalf("%d rows, %v", len(rows), err)
	}
	if v := o.stats().Counters.Value("tree.max_folder_bytes"); v < encoded {
		t.Fatalf("folder p/ charged %d bytes, below its %d bytes of URL-encoded keys", v, encoded)
	}
}

// routedClient is a supplied client that names its route (Routed): an R2
// host, while its requests go to the fake.
type routedClient struct {
	*client.Client
	route string
}

func (r routedClient) Route(bucket string) string { return r.route + bucket }

// TestListingFromRoute: with a supplied client and no Endpoint, the
// default reads the client's route; a client that names none lists by key
// ranges.
func TestListingFromRoute(t *testing.T) {
	s3test.NoCredentials(t)
	keys := markerKeys()
	_, u := r2Bucket(t, keys)
	c, err := client.New(context.Background(), client.Config{Endpoint: u, PathStyle: true, Anonymous: true, Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	rows, o, err := treeList(t, "s3://bkt", Options{Client: routedClient{c, "https://acct.r2.cloudflarestorage.com/"}}, 8)
	if err != nil {
		t.Fatal(err)
	}
	sameRows(t, "routed to R2", rows, r2Rows(keys))
	if st := o.stats(); st.ListingReason != reasonR2Endpoint || !st.R2Endpoint {
		t.Fatalf("stats %+v", st)
	}
	inv, err := Open(context.Background(), "s3://bkt", Options{Client: c})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := inv.(*Opened[Object]); !ok {
		t.Fatalf("an unrouted client opened %T", inv)
	}
}

// TestTreeMalformed: an S3 answer that breaks a folder's structure stops
// the walk with protocol through the S3 adapter, counted by its kind: one
// case per class (the delimiter's structure, raw-prefix membership, the
// token chain); the tree core's TestDelimitedValidation covers every kind.
func TestTreeMalformed(t *testing.T) {
	keys := []string{"a/b", "a/c", "a/d/x", "a/f", "a/g", "e"} // a/ is three pages at the walk's least, two entries
	for _, tc := range []struct {
		name, counter string
		edit          func(q url.Values, p *s3test.R2Page)
	}{
		{"delimiter", "tree.violations.delimiter", func(q url.Values, p *s3test.R2Page) {
			if q.Get("prefix") == "" {
				p.CommonPrefixes = append(p.CommonPrefixes, "a/d/")
			}
		}},
		{"raw prefix", "tree.violations.raw_prefix", func(q url.Values, p *s3test.R2Page) {
			if q.Get("prefix") == "a/" {
				p.Contents = append(p.Contents, s3test.R2Entry{Key: "b"})
			}
		}},
		{"token cycle", "tree.violations.token", func(q url.Values, p *s3test.R2Page) {
			if q.Get("prefix") == "a/" && q.Get("continuation-token") != "" && p.Truncated {
				p.Token = q.Get("continuation-token")
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, u := r2Bucket(t, keys)
			f.Edit = tc.edit
			opt := r2Options(u)
			opt.Listing, opt.Policy.PageSize = ListingTree, treeMinPage
			rows, o, err := treeList(t, "s3://bkt", opt, 2)
			if !errors.Is(err, source.ErrProtocol) {
				t.Fatalf("err %v, rows %q", err, keysOf(rows))
			}
			if v := o.stats().Counters.Value(tc.counter); v != 1 {
				t.Fatalf("%s = %d (%v)", tc.counter, v, err)
			}
		})
	}
}

// TestTreeSourcePrefix: a source prefix lists exactly the keys whose raw
// bytes start with it, whatever it ends in: logs covers logs, logs-old/
// and logs/ but not log; d/e covers the decomposed d/éx (raw
// bytes d/e…), not the composed d/éy, which R2's own prefix e would
// get the other way round; the start folder is listed whole and its
// entries kept by raw bytes.
func TestTreeSourcePrefix(t *testing.T) {
	keys := []string{"lo/x", "log", "logs", "logs-old/a", "logs/", "logs/a", "logs/b/c", "logsx", "m", "d/", "d/éx", "d/éy", "d/ex", "d/f", "d/e/"}
	f, u := r2Bucket(t, keys)
	for _, prefix := range []string{"", "logs", "logs/", "logs/b", "d/e", "d/", "nope", "日"} {
		opt := r2Options(u)
		opt.Listing, opt.Policy.PageSize = ListingTree, 2
		rows, o, err := treeList(t, "s3://bkt/"+prefix, opt, 4)
		if err != nil {
			t.Fatalf("prefix %q: %v", prefix, err)
		}
		var want []Row
		for _, r := range r2Rows(keys) {
			if strings.HasPrefix(r.Key, prefix) {
				want = append(want, r)
			}
		}
		sameRows(t, "prefix "+prefix, rows, want)
		if r := o.Report(); r.Coverage.Prefix != prefix || !r.Coverage.Complete {
			t.Fatalf("prefix %q: coverage %+v", prefix, r.Coverage)
		}
	}
	noSeek(t, f)
	// The refusal is conservative: d/\u00e9 stops at d/e/, which R2 could
	// have merged with a d/e\u0301… folder of the prefix, though this
	// bucket has none.
	opt := r2Options(u)
	opt.Listing = ListingTree
	if _, _, err := treeList(t, "s3://bkt/d/\u00e9", opt, 2); !errors.Is(err, source.ErrProtocol) || !strings.Contains(err.Error(), `"d/e/"`) {
		t.Fatalf("prefix d/\u00e9: %v", err)
	}
}

// TestTreeFolderLimit: a folder past the per-folder bound stops the run
// with the resource error naming it, its staging released.
func TestTreeFolderLimit(t *testing.T) {
	var keys []string
	for i := range 300 {
		keys = append(keys, fmt.Sprintf("big/%04d", i))
	}
	_, u := r2Bucket(t, append(keys, "small/a"))
	opt := r2Options(u)
	opt.Listing, opt.TreeFolderBytes = ListingTree, 8<<10
	_, o, err := treeList(t, "s3://bkt", opt, 4)
	var le *tree.FolderLimitError
	if !errors.As(err, &le) || le.Folder != "big/" || le.Class() != "folder_limit" {
		t.Fatalf("err %v", err)
	}
	if o.Folders.Staged() != 0 || o.stats().Counters.Value("tree.budget_refusals") != 1 {
		t.Fatalf("staged %d, counters %+v", o.Folders.Staged(), o.stats().Counters)
	}
}

// TestTreeCancel: a run cancelled while a folder's second page is held at
// the fake (a barrier, no sleep), its first page staged, returns the
// cancellation and releases what the folders staged.
func TestTreeCancel(t *testing.T) {
	keys := []string{"a/1", "a/2", "b/1", "b/2", "b/3", "c"}
	f, u := r2Bucket(t, keys)
	held := make(chan struct{})
	var once sync.Once
	f.Hook = func(r *http.Request) {
		if q := r.URL.Query(); q.Get("prefix") == "b/" && q.Get("continuation-token") != "" {
			once.Do(func() { close(held) })
			<-r.Context().Done()
		}
	}
	s3test.NoCredentials(t)
	opt := r2Options(u)
	opt.Listing, opt.Workers, opt.Policy.PageSize = ListingTree, 2, 1
	inv, err := Open(context.Background(), "s3://bkt", opt)
	if err != nil {
		t.Fatal(err)
	}
	o := inv.(*OpenedTree)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // a fatal exit below releases the held request
	done := make(chan error, 1)
	go func() {
		_, err := order.Run[tree.FolderRange, Object](ctx, o.Walker, &collect{}, &Schema, order.Options{Workers: 2, Budget: 1 << 20})
		done <- err
	}()
	select {
	case <-held:
	case err := <-done:
		t.Fatalf("the listing ended (%v) before it reached the held page: the barrier tests nothing", err)
	case <-time.After(30 * time.Second):
		t.Fatal("the listing did not reach the held page in 30 s")
	}
	if o.Folders.Staged() == 0 {
		t.Fatal("the held folder stages nothing: the barrier tests no release")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v", err)
	}
	if o.Folders.Staged() != 0 {
		t.Fatalf("staged %d after the cancellation", o.Folders.Staged())
	}
}

// TestTreeRefusals: what the folder walk cannot do is refused before any
// request (exit 2: source.ErrUnsupported), naming the way out.
func TestTreeRefusals(t *testing.T) {
	f, u := r2Bucket(t, []string{"a"})
	s3test.NoCredentials(t)
	for _, tc := range []struct {
		name string
		edit func(*Options)
		want string
	}{
		{"sequential", func(o *Options) { o.Policy.Sequential = true }, "--sequential"},
		{"max keys", func(o *Options) { o.Policy.MaxKeys = 5 }, "--max-keys"},
		{"slow split", func(o *Options) { o.Policy.SlowSplit = true }, "--slow-split"},
		{"structure", func(o *Options) { o.Policy.Structure = keyrange.StructureOn }, "--structure=on"},
		{"tiles", func(o *Options) { o.Policy.TilePages = 3 }, "--seed-from-tile-pages"},
	} {
		opt := r2Options(u)
		opt.Listing = ListingTree
		tc.edit(&opt)
		if _, err := Open(context.Background(), "s3://bkt", opt); !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), tc.want) ||
			!strings.Contains(err.Error(), "give --s3-listing range") {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}
	// On R2, where --s3-listing range is refused, the way out is swath diag,
	// whether the folder walk was chosen for R2 or asked for.
	for _, listing := range []Listing{"", ListingTree} {
		opt := r2Options(u)
		opt.Compat, opt.Listing, opt.Policy.MaxKeys = CompatR2, listing, 10
		if _, err := Open(context.Background(), "s3://bkt", opt); !errors.Is(err, source.ErrUnsupported) ||
			!strings.Contains(err.Error(), "give swath diag list --s3-listing range") {
			t.Fatalf("on R2, listing %q: %v", listing, err)
		}
	}
	for _, tc := range []struct {
		endpoint string
		compat   Compat
		listing  Listing
		want     string
	}{
		{u, "", ListingTree, "(--s3-listing range lists versions"},
		{u, CompatR2, ListingTree, "(swath diag list --s3-listing range lists versions"},
		{"https://acct.r2.cloudflarestorage.com", "", "", "(swath diag list --s3-listing range lists versions"},
		{"https://acct.r2.cloudflarestorage.com", "", ListingTree, "(swath diag list --s3-listing range lists versions"},
	} {
		opt := r2Options(tc.endpoint)
		opt.Compat, opt.Listing = tc.compat, tc.listing
		if _, err := OpenVersions(context.Background(), "s3://bkt", opt); !errors.Is(err, source.ErrUnsupported) ||
			!strings.Contains(err.Error(), "--all-versions") || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("versions at %s, compat %q, listing %q: %v", tc.endpoint, tc.compat, tc.listing, err)
		}
	}
	if _, err := New(context.Background(), Options{Bucket: "bkt", Listing: ListingTree}); !errors.Is(err, errTreeOpen) {
		t.Fatalf("New of a folder walk: %v", err)
	}
	if n := len(f.Log()); n != 0 {
		t.Fatalf("%d requests before the refusals", n)
	}
}

// TestListingSelection: which listing each choice opens, why, and what it
// tells the user; R2 is recognized by its parsed host name alone. R2 by
// key ranges is refused unless RangeOnR2 asks for it (swath diag).
func TestListingSelection(t *testing.T) {
	s3test.NoCredentials(t)
	const r2 = "https://0123abcd.r2.cloudflarestorage.com"
	for _, tc := range []struct {
		endpoint  string
		listing   Listing
		rangeOnR2 bool
		tree      bool
		reason    string
		warn      string
	}{
		{"", "", false, false, reasonDefault, ""},
		{"http://127.0.0.1:1", ListingAuto, false, false, reasonDefault, ""},
		{r2, "", false, true, reasonR2Endpoint, source.WarnTreeListing},
		{r2, ListingRange, false, false, "", ""},
		{r2, ListingRange, true, false, reasonExplicitRange, source.WarnUnorderedRange},
		{"http://127.0.0.1:1", ListingRange, false, false, reasonExplicitRange, ""},
		{"http://127.0.0.1:1", ListingTree, false, true, reasonExplicitTree, ""},
		{r2, ListingTree, false, true, reasonExplicitTree, ""},
	} {
		var warned []string
		opt := Options{Endpoint: tc.endpoint, Listing: tc.listing, RangeOnR2: tc.rangeOnR2, Anonymous: true, Region: "us-east-1", PathStyle: true,
			Warn: func(code, _ string) { warned = append(warned, code) }}
		inv, err := Open(context.Background(), "s3://bkt", opt)
		if tc.reason == "" {
			if !errors.Is(err, source.ErrUnsupported) || err.Error() != r2RangeRefusal || len(warned) != 0 {
				t.Fatalf("%+v: opened %T, err %v, warned %q: want the refusal", tc, inv, err, warned)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%+v: %v", tc, err)
		}
		var st Stats
		switch o := inv.(type) {
		case *OpenedTree:
			st = o.stats()
		case *Opened[Object]:
			st = o.p.Stats()
		}
		_, isTree := inv.(*OpenedTree)
		if isTree != tc.tree || st.ListingReason != tc.reason || (tc.warn == "") != (len(warned) == 0) || tc.warn != "" && (len(warned) != 1 || warned[0] != tc.warn) {
			t.Fatalf("%+v: tree %v, stats %+v, warned %q", tc, isTree, st, warned)
		}
	}
	for host, want := range map[string]bool{
		"https://acct.r2.cloudflarestorage.com": true, "https://acct.eu.r2.cloudflarestorage.com/": true, "HTTPS://ACCT.R2.CLOUDFLARESTORAGE.COM.": true,
		"http://acct.r2.cloudflarestorage.com:8080": true, "https://r2.cloudflarestorage.com.example.com": false, "https://acctr2.cloudflarestorage.com": false,
		"https://s3.amazonaws.com": false, "": false, "::": false,
	} {
		if r2Endpoint(host) != want {
			t.Errorf("r2Endpoint(%q) = %v", host, !want)
		}
	}
}

// liveKeys is a live.Sink that keeps the keys of the entries it takes,
// each as often as it takes it.
type liveKeys struct {
	mu   sync.Mutex
	keys []string
}

func (k *liveKeys) Entries(_ context.Context, es []listing.Entry) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, e := range es {
		k.keys = append(k.keys, string(e.Key))
	}
	return nil
}

func (*liveKeys) Unread(listing.Unread) {}

// TestLiveWalkOnR2: a library walk of a store that does not list keys in
// byte order walks folder by folder (Open's choice), never sending a
// start-after, and hands the sink every key under its prefix once, at one
// worker and at eight. The store is R2 by its endpoint's host, the client
// pointed at the R2 fake, and by Compat behind another host name. On an
// R2 host given another store (CompatS3), which a walk would list by key
// ranges, the walk is refused as unsupported before any request.
func TestLiveWalkOnR2(t *testing.T) {
	s3test.NoCredentials(t)
	keys := r2Keys()
	f, u := r2Bucket(t, keys)
	c, err := client.New(context.Background(), client.Config{Endpoint: u, PathStyle: true, Anonymous: true, Region: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	byHost := &Live{bucket: s3test.Name, client: c, r2: true, opt: Options{Endpoint: "https://acct.r2.cloudflarestorage.com"}}
	byCompat, err := OpenLive(context.Background(), Options{Bucket: s3test.Name, Endpoint: u, PathStyle: true, Anonymous: true, Region: "auto", Compat: CompatR2})
	if err != nil {
		t.Fatal(err)
	}
	if !byCompat.r2 {
		t.Fatal("OpenLive does not mark a store given CompatR2")
	}
	for name, l := range map[string]*Live{"host": byHost, "compat": byCompat} {
		for _, prefix := range []string{"", "a", "a/", "d/", "deep/3/", "nfd/", "none/"} {
			for _, workers := range []int{1, 8} {
				var got liveKeys
				if err := l.Walk(context.Background(), live.Walk{Prefix: []byte(prefix), Workers: workers}, &got); err != nil {
					t.Fatalf("%s, %q at %d: %v", name, prefix, workers, err)
				}
				var want []string
				for _, k := range keys {
					if strings.HasPrefix(k, prefix) {
						want = append(want, k)
					}
				}
				slices.Sort(want)
				slices.Sort(got.keys)
				if !slices.Equal(got.keys, want) {
					t.Fatalf("%s, %q at %d: got %q\nwant %q", name, prefix, workers, got.keys, want)
				}
			}
		}
	}
	noSeek(t, f)

	asked := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("a walk of an R2 host given CompatS3 sent %s", r.URL)
		w.WriteHeader(http.StatusForbidden) // not retried: a broken refusal ends here
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>no</Message></Error>`)
	}))
	refused, err := client.New(context.Background(), client.Config{Endpoint: asked, PathStyle: true, Anonymous: true, Region: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	l := &Live{bucket: "bkt", client: refused, r2: true, opt: Options{Endpoint: "https://acct.r2.cloudflarestorage.com", Compat: CompatS3}}
	if err := l.Walk(context.Background(), live.Walk{Prefix: []byte("a/")}, &liveKeys{}); !errors.Is(err, listing.ErrUnsupported) {
		t.Fatalf("walk: %v", err)
	}
}

// TestLiveWalkFolderLimit: a walk folder by folder that meets a folder
// larger than the walk's bound on one folder, or on every folder read at
// once, fails with listing.ErrUnsupported (not ErrUnavailable, as an
// unclassed failure reads): the folder cannot be listed whole under the
// bound, and asking again lists the same folder. The cause stays in the
// chain.
func TestLiveWalkFolderLimit(t *testing.T) {
	s3test.NoCredentials(t)
	_, u := r2Bucket(t, markerKeys())
	for _, c := range []struct {
		name    string
		opt     func(*Options)
		staging bool
	}{
		{"folder", func(o *Options) { o.TreeFolderBytes = 512 }, false},
		{"staging", func(o *Options) { o.TreeStagingBytes = 512 }, true},
	} {
		opt := Options{Bucket: s3test.Name, Endpoint: u, PathStyle: true, Anonymous: true, Region: "auto", Compat: CompatR2}
		c.opt(&opt)
		l, err := OpenLive(context.Background(), opt)
		if err != nil {
			t.Fatal(err)
		}
		err = l.Walk(context.Background(), live.Walk{Workers: 4}, &liveKeys{})
		var le *tree.FolderLimitError
		if !errors.Is(err, listing.ErrUnsupported) || errors.Is(err, listing.ErrUnavailable) || !errors.As(err, &le) || le.Staging != c.staging {
			t.Fatalf("%s: %v, want ErrUnsupported caused by a FolderLimitError (staging %v)", c.name, err, c.staging)
		}
	}
}

// TestTreeScopeNoProbe: a folder R2 merged from two spellings is not
// listed for a scope none of its spellings can start: s3://bkt/a beside
// \u00e9/ (holding e\u0301/x and \u00e9/!) lists exactly, and never asks
// for \u00e9/.
func TestTreeScopeNoProbe(t *testing.T) {
	keys := []string{"a/1", "ab", "e\u0301/x", "\u00e9/!"}
	f, u := r2Bucket(t, keys)
	opt := r2Options(u)
	opt.Listing = ListingTree
	rows, o, err := treeList(t, "s3://bkt/a", opt, 2)
	if err != nil {
		t.Fatal(err)
	}
	sameRows(t, "scope a", rows, r2Rows(keys)[:2])
	if n := o.stats().Counters.Value("tree.violations.scope_alias"); n != 0 {
		t.Fatalf("%d refusals", n)
	}
	for _, q := range f.Log() {
		if p := q.Get("prefix"); p != "" && !strings.HasPrefix(p, "a") {
			t.Fatalf("listed %+q, outside the scope a in every spelling", p)
		}
	}
}

// TestListingRouteOverEndpoint: a supplied client's route decides the
// listing, not an Endpoint beside it, which connect does not use: requests
// go through the client.
func TestListingRouteOverEndpoint(t *testing.T) {
	c := routedClient{nil, "https://acct.r2.cloudflarestorage.com/"}
	opt := Options{Bucket: "bkt", Endpoint: "https://s3.example.com", Client: c}
	if tree, reason, err := opt.listing(); err != nil || !tree || reason != reasonR2Endpoint {
		t.Fatalf("listing: tree %v, reason %q, err %v, want the folder walk for the client's R2 route", tree, reason, err)
	}
	opt = Options{Bucket: "bkt", Endpoint: "https://acct.r2.cloudflarestorage.com", Client: routedClient{nil, "https://s3.example.com/"}}
	if tree, _, err := opt.listing(); err != nil || tree {
		t.Fatalf("listing: tree %v, err %v, want key ranges for the client's route, whatever Endpoint names", tree, err)
	}
}

// treeServer answers every request with status and body.
func treeServer(t *testing.T, status int, body string) (*client.Client, *int) {
	t.Helper()
	s3test.NoCredentials(t)
	n := new(int)
	var mu sync.Mutex
	u := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		*n++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	c, err := client.New(context.Background(), client.Config{Endpoint: u, PathStyle: true, Anonymous: true, Region: "us-east-1",
		Retry: objhttp.Retry{MaxAttempts: 2, BaseBackoff: time.Millisecond, MaxBackoff: time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	return c, n
}

// TestTreeNeedSize: with NeedSize the folder walk refuses an object listed
// without a size, as the range engine does, rather than list it as empty.
func TestTreeNeedSize(t *testing.T) {
	const page = `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>bkt</Name><Prefix></Prefix><KeyCount>1</KeyCount>` +
		`<MaxKeys>1000</MaxKeys><Delimiter>/</Delimiter><IsTruncated>false</IsTruncated><Contents><Key>a</Key>` +
		`<LastModified>2026-11-27T00:00:00.000Z</LastModified><ETag>&quot;e&quot;</ETag><StorageClass>STANDARD</StorageClass></Contents></ListBucketResult>`
	c, _ := treeServer(t, 200, page)
	if _, _, err := treeList(t, "s3://bkt", Options{Client: c, Listing: ListingTree, NeedSize: true}, 1); !errors.Is(err, source.ErrProtocol) {
		t.Fatalf("NeedSize: %v, want a protocol violation for the object without a size", err)
	}
	rows, _, err := treeList(t, "s3://bkt", Options{Client: c, Listing: ListingTree}, 1)
	if err != nil || len(rows) != 1 || rows[0].Key != "a" {
		t.Fatalf("without NeedSize: %d rows, %v, want the object listed", len(rows), err)
	}
}

// TestTreeFailExhausted: with Policy.FailExhausted a page whose client
// retries are exhausted fails the folder walk after that one round, as it
// fails the range engine; without it the page is asked again.
func TestTreeFailExhausted(t *testing.T) {
	c, n := treeServer(t, 503, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>ServiceUnavailable</Code></Error>`)
	opt := Options{Client: c, Listing: ListingTree, Policy: keyrange.Policy{FailExhausted: true}}
	done := make(chan error, 1)
	go func() {
		_, _, err := treeList(t, "s3://bkt", opt, 1)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || *n != 2 {
			t.Fatalf("err %v after %d requests, want the exhausted page's failure after one round of 2", err, *n)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the walk asked the exhausted page again instead of failing")
	}
}
