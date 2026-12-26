// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package azblob

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/azblob/azblobtest"
	"github.com/varveio/swath/internal/source/azblob/client"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/tree"
	"github.com/varveio/swath/reader/listing"
)

// hnsCorpus is a hierarchical namespace for the tree mode: siblings that
// sort around '/' (a directory sorts after a-b by key, before it by name),
// names whose UTF-16 and byte orders differ in one directory (U+E000..U+FFFF
// against U+10000 and above: the byte-order adapter's case), a deep path,
// empty directories, Hive partitions as on bingmlbuildings, and a directory
// of n files beside a directory named as their common start (part, the
// candidate of every pivot part-NNNN).
func hnsCorpus(n int) []string {
	keys := []string{
		"a/x", "a-b", "a-c/y", "a.b", "a0", "a!/z", "b/", "c",
		"u/", "u/x/", "u/\U00010000", "u/\U0001f600/q", "u/ｚ",
		"RegionName=Guinea/p.parquet", "RegionName=Guinea-Bissau/p.parquet", "RegionName=São Tomé and Príncipe/p.parquet",
		"empty/", "deep/1/2/3/4/5/6/7/8/9/10/leaf", "deep/1/2/3/4/5/6/7/8/9/10/empty/",
		"big/part/inner", "big/part-x/", "big/zz",
	}
	for i := range n {
		keys = append(keys, fmt.Sprintf("big/part-%05d.parquet", i))
	}
	return keys
}

// mustOpenTree opens a supplied HNS client with the inventory constructor.
func mustOpenTree(t *testing.T, c API, prefix string, workers, page int) *OpenedTree {
	t.Helper()
	root := "az://acct/c"
	if prefix != "" {
		root += "/" + prefix
	}
	opt := Options{Client: c, Workers: workers}
	opt.Policy.PageSize = page
	src, err := Open(context.Background(), root, opt)
	if err != nil {
		t.Fatal(err)
	}
	o, ok := src.(*OpenedTree)
	if !ok {
		t.Fatalf("an HNS account opened as %T", src)
	}
	return o
}

func runTree(ctx context.Context, o *OpenedTree, workers int) ([]Row, error) {
	c := &collect{}
	_, err := order.Run[tree.OrderedRange, Object](ctx, o.t, c, &Schema, order.Options{Workers: workers, Budget: 1 << 24})
	return c.rows, err
}

// TestTreeListsHNS: an HNS account lists in byte order of keys, every file
// and directory once (the sorted key set), at any worker count and page
// size; directory rows carry the listing's properties; the huge directory
// is split through startFrom seeks.
func TestTreeListsHNS(t *testing.T) {
	store := azblobtest.NewTreeStore(hnsCorpus(3000))
	want := store.Keys()
	for _, workers := range []int{1, 4, 16} {
		for _, page := range []int{1, 7, 100, 1000} {
			t.Run(fmt.Sprintf("w%d/p%d", workers, page), func(t *testing.T) {
				o := mustOpenTree(t, store, "", workers, page)
				rows, err := runTree(context.Background(), o, workers)
				if err != nil {
					t.Fatal(err)
				}
				if got := keysOf(rows); !slices.Equal(got, want) {
					t.Fatalf("got %d keys, want %d; first difference %s", len(got), len(want), firstDiff(got, want))
				}
				for _, r := range rows {
					name := strings.TrimSuffix(r.Key, "/")
					size := int64(len(r.Key))
					if strings.HasSuffix(r.Key, "/") {
						size = 0
					}
					if r.Data.ETag != fmt.Sprintf("0x%x", name) || r.Data.Size != size || r.Data.BlobType != "BlockBlob" {
						t.Fatalf("row %q carries %+v", r.Key, r.Data)
					}
				}
				st := o.t.Stats()
				v := st.Counters.Value
				if page <= 100 && (v("tree.dirs_split") == 0 || v("split.accepted_bounded")+v("split.accepted_frontier") == 0) && workers > 1 {
					t.Fatalf("no split of the huge directory: dirs_split %d, splits %d", v("tree.dirs_split"), v("split.accepted_bounded"))
				}
				if v("order_spans")+v("order_splits") == 0 {
					t.Fatal("the byte-order adapter did not engage: u/ holds U+E000 and U+10000 siblings")
				}
				if v("tree.held_dirs") == 0 {
					t.Fatal("no directory row held: a/ sorts after a-b, a.b")
				}
				if st.Listing != "tree" || st.Namespace != "account information" {
					t.Fatalf("stats: listing %q, namespace %q", st.Listing, st.Namespace)
				}
				if n := o.Listed(); n != int64(len(want)) {
					t.Fatalf("Listed %d, want %d", n, len(want))
				}
			})
		}
	}
}

func firstDiff(a, b []string) string {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return fmt.Sprintf("at %d: %q, want %q", i, a[i], b[i])
		}
	}
	return fmt.Sprintf("lengths %d and %d", len(a), len(b))
}

// TestTreeScopedToDirectory: a prefix naming a directory lists its
// subtree; one that ends inside a name is refused (a flat prefix match
// crosses directories, which a tree walk does not).
func TestTreeScopedToDirectory(t *testing.T) {
	store := azblobtest.NewTreeStore(hnsCorpus(10))
	o := mustOpenTree(t, store, "deep/1/", 2, 1000)
	rows, err := runTree(context.Background(), o, 2)
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, k := range store.Keys() {
		if strings.HasPrefix(k, "deep/1/") && k != "deep/1/" {
			want = append(want, k)
		}
	}
	if got := keysOf(rows); !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
	_, err = Open(context.Background(), "az://acct/c/dee", Options{Client: store, Workers: 1})
	if !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), "must name a directory") {
		t.Fatalf("prefix inside a name: %v", err)
	}
}

// TestTreeCancelMidDirectory: a run cancelled while the huge directory's
// segments list stops with the cancellation.
func TestTreeCancelMidDirectory(t *testing.T) {
	store := azblobtest.NewTreeStore(hnsCorpus(5000))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store.Fail = func(n int) error {
		if n == 30 {
			cancel()
		}
		return nil
	}
	o := mustOpenTree(t, store, "", 8, 50)
	if _, err := runTree(ctx, o, 8); !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v, want the cancellation", err)
	}
	if n := len(store.Log()); n > 200 {
		t.Fatalf("%d requests after cancelling at 30", n)
	}
}

// Resolution may consume multiple stateful adapter tokens before it can
// emit a directory row. Exhausted retries on a later read must preserve
// those held rows and retry the current token, never the consumed input.
func TestTreeResolutionRetry(t *testing.T) {
	keys := []string{"0", "1", "2", "a/", "a-/", "a--/", "z"}
	for _, fail := range []int{5, 6, 7} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			store := azblobtest.NewTreeStore(keys)
			store.Fail = func(n int) error {
				if n == fail {
					return treeExhausted()
				}
				return nil
			}
			o := mustOpenTree(t, store, "", 1, 1)
			rows, err := runTree(context.Background(), o, 1)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(keysOf(rows), store.Keys()) {
				t.Fatalf("got %q want %q", keysOf(rows), store.Keys())
			}
			if n := o.t.Stats().Counters.Value("tree.resolve_requeues"); n != 1 {
				t.Fatalf("resolution requeues %d", n)
			}
		})
	}
}

// TestTreeLookupIsTheListingsRow: a lookup of a directory's name answers
// the row the listing of its parent writes for it, value for value, for
// every directory of a hierarchical namespace, an empty one among them,
// from a listing opened at any directory; a file's name, a name that only
// begins others and a name nothing has are absent.
func TestTreeLookupIsTheListingsRow(t *testing.T) {
	ctx := context.Background()
	store := azblobtest.NewTreeStore(append(hnsCorpus(40), "empty/", "deep/er/", "deep/er/f", "deep/er.txt"))
	rows, err := runTree(ctx, mustOpenTree(t, store, "", 4, 7), 4)
	if err != nil {
		t.Fatal(err)
	}
	listed := map[string]Row{}
	dirs := 0
	for _, r := range rows {
		listed[r.Key] = r
	}

	o := mustOpenTree(t, store, "deep/", 1, 7)
	for key, want := range listed {
		name, dir := strings.CutSuffix(key, "/")
		got, err := o.Lookup(ctx, name)
		switch {
		case err != nil:
			t.Fatalf("%q: %v", name, err)
		case dir:
			dirs++
			if got.State != listing.LookupPresent || !reflect.DeepEqual(got.Row, want) {
				t.Errorf("directory %q: %v %+v, want present with the listing's row %+v", name, got.State, got.Row, want)
			}
		case got.State != listing.LookupAbsent:
			t.Errorf("a file's name %q: %v, want absent", name, got.State)
		}
	}
	if dirs < 5 || listed["empty/"].Key == "" {
		t.Fatalf("the listing holds %d directories, empty/ among them %v: nothing compared", dirs, listed["empty/"].Key != "")
	}
	for _, name := range []string{"deep/e", "nothing", "deep/er/nothing"} {
		if got, err := o.Lookup(ctx, name); err != nil || got.State != listing.LookupAbsent {
			t.Errorf("%q: %v, %v; want absent", name, got.State, err)
		}
	}
	if _, err := o.Lookup(ctx, "deep/"); err == nil {
		t.Error("a name ending in /: accepted")
	}
}

// TestTreeFailExhausted: with Policy.FailExhausted a child directory's
// first page, a resolve page and a directory lookup whose client retries
// are exhausted each fail the listing with that failure, as they fail the
// range engine's pages, instead of being asked again for as long as the
// listing lives.
func TestTreeFailExhausted(t *testing.T) {
	open := func(t *testing.T, c API, page int) *OpenedTree {
		t.Helper()
		opt := Options{Client: c, Workers: 1, Policy: keyrange.Policy{FailExhausted: true, PageSize: page}}
		src, err := Open(context.Background(), "az://acct/c", opt)
		if err != nil {
			t.Fatal(err)
		}
		return src.(*OpenedTree)
	}
	exhausted := func(err error) bool {
		var ex *objhttp.ExhaustedError
		return errors.As(err, &ex)
	}

	for _, tc := range []struct {
		name string
		keys []string
		page int
		fail int // the first request, counted from 0, that fails, as every one after it
	}{
		// The container's first page is request 0, the directory d/'s request 1.
		{"a child directory's first page", []string{"a", "d/x", "d/y", "z"}, 100, 1},
		// A page that resolves which names are directories (TestTreeResolutionRetry).
		{"a resolve page", []string{"0", "1", "2", "a/", "a-/", "a--/", "z"}, 1, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := azblobtest.NewTreeStore(tc.keys)
			store.Fail = func(n int) error {
				if n >= tc.fail {
					return treeExhausted()
				}
				return nil
			}
			done := make(chan error, 1)
			o := open(t, store, tc.page)
			go func() {
				_, err := runTree(context.Background(), o, 1)
				done <- err
			}()
			select {
			case err := <-done:
				if !exhausted(err) || len(store.Log()) != tc.fail+1 {
					t.Fatalf("err %v after %d requests, want the exhausted page's failure at request %d", err, len(store.Log()), tc.fail+1)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("the listing asked the exhausted page again instead of failing")
			}
		})
	}

	calls := 0
	api := lookupPages{TreeStore: azblobtest.NewTreeStore(nil), list: func(*client.ListInput) (*client.ListOutput, error) {
		calls++
		if calls > 1 {
			return nil, errors.New("the lookup asked again")
		}
		return nil, treeExhausted()
	}}
	o := open(t, api, 1)
	l := dirLister{c: o.t.client, p: o.t.p, t: o.t}
	if _, _, err := l.Lookup(context.Background(), "d/", "a"); !exhausted(err) || calls != 1 {
		t.Fatalf("lookup: %v after %d requests, want the exhausted page's failure after one", err, calls)
	}
}

func treeExhausted() error {
	return exhaustedBy(&client.Error{Status: 503, Code: "ServerBusy"})
}

func exhaustedBy(err error) error {
	return &objhttp.ExhaustedError{Attempts: 1, Err: objhttp.Normalize(err)}
}

// A permanent inner failure returns with its classification; cancellation
// at the failed resolution request stops without another request.
func TestTreeResolutionStops(t *testing.T) {
	for _, cancelWait := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%v", cancelWait), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			store := azblobtest.NewTreeStore([]string{"0", "1", "2", "a/", "a-/", "a--/", "z"})
			store.Fail = func(n int) error {
				if n != 6 {
					return nil
				}
				if cancelWait {
					cancel()
					return treeExhausted()
				}
				return objhttp.Normalize(&client.Error{Status: 403, Code: "AuthenticationFailed"})
			}
			o := mustOpenTree(t, store, "", 1, 1)
			_, err := runTree(ctx, o, 1)
			if cancelWait {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v", err)
				}
			} else if objhttp.Classify(err) != objhttp.ClassAuth {
				t.Fatalf("permanent: %v class %q", err, objhttp.Classify(err))
			}
			if n := len(store.Log()); n != 7 {
				t.Fatalf("%d requests; failure was request 7", n)
			}
		})
	}
}

// TestTreeIdentityAndReport: the listing mode is frozen in the identity
// (a field the flat identity does not have, so neither resumes as the
// other) and shown in the report; the tree mode declares no resume and
// takes no prior (not source.Seeded, so the listing refuses --seed-from).
func TestTreeIdentityAndReport(t *testing.T) {
	o := mustOpenTree(t, azblobtest.NewTreeStore([]string{"a/b"}), "", 1, 0)
	if _, err := runTree(context.Background(), o, 1); err != nil {
		t.Fatal(err)
	}
	if _, ok := any(o).(source.Seeded); ok {
		t.Fatal("the tree mode takes a prior: --seed-from would tile a flat scope it does not list")
	}
	var listing string
	for _, f := range o.Identity().Fields {
		if f.Name == "listing" {
			listing = f.Value
		}
	}
	if listing != "tree" || o.Capabilities().Resume || o.Capabilities().RangeEngine() {
		t.Fatalf("identity listing %q, capabilities %+v", listing, o.Capabilities())
	}
	b, _ := json.Marshal(o.Report().Stats)
	if !strings.Contains(string(b), `"listing":"tree"`) || !strings.Contains(o.Report().Brief, "files=1 dirs=1") {
		t.Fatalf("report %s / %s", b, o.Report().Brief)
	}
	flat := &Opened[Object]{p: &Provider{opt: Options{Account: "acct", Container: "c"}}}
	for _, f := range flat.Identity().Fields {
		if f.Name == "listing" {
			t.Fatal("the flat identity names a listing mode: flat journals would no longer resume")
		}
	}
}

// TestTreeNotNewFlat: the flat provider's constructor still refuses an
// HNS account; only the registered source routes it to the tree mode.
func TestTreeNotNewFlat(t *testing.T) {
	_, err := New(context.Background(), Options{Account: "acct", Container: "c", Client: azblobtest.NewTreeStore(nil), Workers: 1})
	if !errors.Is(err, listing.ErrNotFlat) || !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), "hierarchical namespace") {
		t.Fatalf("New on HNS: %v", err)
	}
}

// TestTreeFlatOnly: a listing only a flat namespace can give is refused on
// a hierarchical one for that reason (listing.ErrNotFlat); a prefix that
// names no directory is refused for its form alone.
func TestTreeFlatOnly(t *testing.T) {
	for _, c := range []struct {
		root   string
		policy keyrange.Policy
		want   string
		flat   bool
	}{
		{"az://acct/c", keyrange.Policy{Sequential: true}, "--sequential lists a flat namespace only", true},
		{"az://acct/c", keyrange.Policy{MaxKeys: 5}, "--max-keys requires a sequential flat listing", true},
		{"az://acct/c/a", keyrange.Policy{}, "must name a directory", false},
	} {
		_, err := Open(t.Context(), c.root, Options{Client: azblobtest.NewTreeStore(hnsCorpus(10)), Workers: 1, Policy: c.policy})
		if !errors.Is(err, source.ErrUnsupported) || errors.Is(err, listing.ErrNotFlat) != c.flat || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s, %+v: %v; want %q, ErrNotFlat %t", c.root, c.policy, err, c.want, c.flat)
		}
	}
}

// TestTreeRefuseHNS: with RefuseHNS, admission refuses, as v0.5.0-rc.1
// did (source.Unsupported, "only flat accounts are listed"), an account
// whose Get Account Information reports a hierarchical namespace and one
// whose account calls cannot tell (a missing header), sending none of the
// listing probe that would show it, for Open and OpenVersions alike and
// before any listing request. Flat still lists such an account as flat, and
// a credential refused (a container SAS's 403) or that cannot be had is
// still its own failure, also with no probe. Without RefuseHNS the account
// opens for a tree listing.
func TestTreeRefuseHNS(t *testing.T) {
	ctx := context.Background()
	opens := []struct {
		name string
		open func(Options) error
	}{
		{"Open", func(o Options) error { _, err := Open(ctx, "az://acct/c", o); return err }},
		{"OpenVersions", func(o Options) error { _, err := OpenVersions(ctx, "az://acct/c", o); return err }},
	}
	for _, o := range opens {
		for _, c := range []struct {
			api         func(API) API
			want        string
			unsupported bool
		}{
			{func(a API) API { return a }, "account acct has a hierarchical namespace (account information); only flat accounts are listed", true},
			{func(a API) API { return silentInfo{a} }, "account acct: cannot establish that its namespace is flat (", true},
			{func(a API) API { return refusedInfo{a} }, "account acct: Azure Blob 403 AuthorizationFailure", false},
		} {
			store := azblobtest.NewTreeStore(hnsCorpus(10))
			api := c.api(store)
			err := o.open(Options{Client: api, Workers: 1, RefuseHNS: true})
			if err == nil || errors.Is(err, source.ErrUnsupported) != c.unsupported || !strings.Contains(err.Error(), c.want) ||
				strings.Contains(err.Error(), "only flat accounts are listed") != c.unsupported || len(store.Log()) != 0 {
				t.Fatalf("%s, %T: %v after %d listing requests, want %q before any", o.name, api, err, len(store.Log()), c.want)
			}
		}

		store := azblobtest.NewTreeStore(hnsCorpus(10))
		if err := o.open(Options{Client: silentInfo{store}, Workers: 1, RefuseHNS: true, Flat: true}); err != nil || len(store.Log()) != 0 {
			t.Fatalf("%s, asserted flat: %v after %d listing requests, want opened flat before any", o.name, err, len(store.Log()))
		}
		c := &pages{err: &objhttp.CredentialError{Source: "Entra ID (DefaultAzureCredential)", Err: errors.New("no credential in the chain")}}
		if err := o.open(Options{Client: c, Workers: 1, RefuseHNS: true}); errors.Is(err, source.ErrUnsupported) || objhttp.Label(err) != "auth" || c.lists.Load() != 0 {
			t.Fatalf("%s, no credential: %v (class %q) after %d listing requests, want auth before any", o.name, err, objhttp.Label(err), c.lists.Load())
		}
	}

	src, err := Open(ctx, "az://acct/c", Options{Client: azblobtest.NewTreeStore(hnsCorpus(10)), Workers: 1})
	if _, ok := src.(*OpenedTree); err != nil || !ok {
		t.Fatalf("default: %T %v, want a tree listing", src, err)
	}
}

// refusedInfo answers Get Account Information as a container SAS gets it
// (403 AuthorizationFailure), listing through its store.
type refusedInfo struct{ API }

func (refusedInfo) AccountInfo(context.Context, string) (bool, error) {
	return false, &client.Error{Status: 403, Code: "AuthorizationFailure"}
}

// TestTreeListedNamespace: when neither account call answers (a container
// SAS), one listing that names its entries' resource type shows a
// hierarchical namespace (namespace "listing"); a flat account's listing
// names none, so its namespace stays unknown and the refusal stands.
func TestTreeListedNamespace(t *testing.T) {
	store := azblobtest.NewTreeStore(hnsCorpus(10))
	src, err := Open(context.Background(), "az://acct/c/deep/1/", Options{Client: refusedInfo{store}, Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	o, ok := src.(*OpenedTree)
	if !ok {
		t.Fatalf("opened as %T", src)
	}
	if st := o.t.Stats(); st.Namespace != "listing" {
		t.Fatalf("namespace %q", st.Namespace)
	}
	if rows, err := runTree(context.Background(), o, 2); err != nil || len(rows) == 0 {
		t.Fatalf("%d rows, %v", len(rows), err)
	}
	_, err = Open(context.Background(), "az://acct/c", Options{Client: refusedInfo{azblobtest.NewStore([]string{"a/b", "c"})}, Workers: 1})
	if err == nil || strings.Contains(err.Error(), "hierarchical") {
		t.Fatalf("flat account with a refused account call: %v", err)
	}
}

// lookupCorpus is hnsCorpus(n) with 2,000 names before big/part in big/,
// so a split's candidate part lies past the directory's first page and is
// looked up (tree.lookups) rather than found in what was read; and 60
// directories a, a-, a--, ... in held/, each held until the next sorts
// before it by key, so a page of 50 or fewer emits nothing and reads on
// (tree.resolve_pages).
func lookupCorpus(n int) []string {
	keys := hnsCorpus(n)
	for i := range 2000 {
		keys = append(keys, fmt.Sprintf("big/a-%05d", i))
	}
	for i := range 60 {
		keys = append(keys, "held/a"+strings.Repeat("-", i)+"/")
	}
	return append(keys, "held/z")
}

// TestTreeFetchFlags: on a hierarchical namespace the fetch flags fill a
// file's columns as on a flat account (TestFetchFlags): every request that
// lists rows (first, segment and resolve pages) sends the include, a file
// without any gets the empty value and one encrypted with a
// customer-provided key null metadata. A directory entry lists none of
// them, so a directory's row keeps them null whatever was asked, and a
// lookup, whose row is a directory's, sends no include.
func TestTreeFetchFlags(t *testing.T) {
	full := client.Props{LeaseState: "available", TagCount: 1, Metadata: `{"k":"v"}`, Tags: `{"t":"1"}`,
		ImmutabilityMode: "Locked", ImmutabilityUntil: 5, LegalHold: client.True}
	for _, c := range []struct {
		name string
		set  func(*Options)
		want client.Include
		rows map[string]client.Props // by key; any other file's is none, a directory's is always zero
		none client.Props
	}{
		{"default", func(*Options) {}, client.Include{}, map[string]client.Props{
			"a/x": {LeaseState: "available", TagCount: 1}, "c": {CustomerProvidedKeySHA256: "key="}}, client.Props{}},
		{"all", func(o *Options) { o.FetchMetadata, o.FetchTags, o.FetchImmutability = true, true, true },
			client.Include{Metadata: true, Tags: true, Immutability: true}, map[string]client.Props{
				"a/x": full, "c": {CustomerProvidedKeySHA256: "key=", Tags: "{}", LegalHold: client.False}},
			client.Props{Metadata: "{}", Tags: "{}", LegalHold: client.False}},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := azblobtest.NewTreeStore(lookupCorpus(3000))
			store.SetProps("a/x", full)
			store.SetProps("c", client.Props{CustomerProvidedKeySHA256: "key="})
			opt := Options{Client: store, Workers: 8}
			opt.Policy.PageSize = 50
			c.set(&opt)
			src, err := Open(context.Background(), "az://acct/c", opt)
			if err != nil {
				t.Fatal(err)
			}
			o := src.(*OpenedTree)
			rows, err := runTree(context.Background(), o, 8)
			if err != nil {
				t.Fatal(err)
			}
			if got := keysOf(rows); !slices.Equal(got, store.Keys()) {
				t.Fatalf("got %d keys, want %d; first difference %s", len(got), len(store.Keys()), firstDiff(got, store.Keys()))
			}
			for _, r := range rows {
				want, ok := c.rows[r.Key]
				switch {
				case strings.HasSuffix(r.Key, "/"):
					want = client.Props{}
				case !ok:
					want = c.none
				}
				if r.Data.Props != want {
					t.Fatalf("%s: %+v, want %+v", r.Key, r.Data.Props, want)
				}
			}
			lookups := 0
			for _, r := range store.Log() {
				want := c.want
				if r.In.Prefix != "" && !strings.HasSuffix(r.In.Prefix, "/") { // a lookup: dir + name
					want = client.Include{}
					lookups++
				}
				if r.In.Include != want {
					t.Fatalf("prefix %q sent %+v, want %+v", r.In.Prefix, r.In.Include, want)
				}
			}
			if v := o.t.Stats().Counters.Value; lookups == 0 || v("tree.resolve_pages") == 0 || v("tree.dirs_split") == 0 {
				t.Fatalf("lookups %d, resolve pages %d, split directories %d: a request kind went unchecked",
					lookups, v("tree.resolve_pages"), v("tree.dirs_split"))
			}
		})
	}
}

// TestTreeFetchTagsRefused: a tree listing refused while it asks for tags
// names the permission tags need, its class kept, as a flat one does
// (TestFetchTagsRefused); without the flag the refusal is reported as it is.
func TestTreeFetchTagsRefused(t *testing.T) {
	for _, tags := range []bool{true, false} {
		store := azblobtest.NewTreeStore([]string{"a/b", "c"})
		store.Fail = func(int) error {
			return &client.Error{Status: 403, Code: "AuthorizationPermissionMismatch",
				Message: "This request is not authorized to perform this operation using this permission."}
		}
		src, err := Open(context.Background(), "az://acct/c", Options{Client: store, FetchTags: tags, Workers: 1})
		if err != nil {
			t.Fatal(err)
		}
		_, err = runTree(context.Background(), src.(*OpenedTree), 1)
		if err == nil {
			t.Fatal("listed")
		}
		if f := objhttp.Normalize(err); f == nil || (&client.Error{Status: f.Status, Code: f.Code}).Failure().Class != objhttp.ClassAccessDenied {
			t.Errorf("tags=%v: %v is not access denied", tags, err)
		}
		if strings.Contains(err.Error(), "t permission") != tags {
			t.Errorf("tags=%v: %v", tags, err)
		}
	}
}

// TestTreeReportBrief: the brief is one account of the whole walk: its
// requests are every request the store answered (first pages, segment and
// resolve pages, lookups), not the engine's segment pages alone, and it
// names one bytes, the walk's.
func TestTreeReportBrief(t *testing.T) {
	store := azblobtest.NewTreeStore(lookupCorpus(3000))
	o := mustOpenTree(t, store, "", 8, 50)
	rows, err := runTree(context.Background(), o, 8)
	if err != nil {
		t.Fatal(err)
	}
	var files, dirs, bytes int64
	for _, r := range rows {
		if strings.HasSuffix(r.Key, "/") {
			dirs++
		} else {
			files++
		}
		bytes += r.Data.Size
	}
	v := o.t.Stats().Counters.Value
	log := int64(len(store.Log()))
	if v("tree.lookups") == 0 || v("tree.resolve_pages") == 0 || v("requests") >= log {
		t.Fatalf("lookups %d, resolve pages %d, segment requests %d of %d: the fixture does not tell the counts apart",
			v("tree.lookups"), v("tree.resolve_pages"), v("requests"), log)
	}
	brief := o.Report().Brief
	fields := map[string]string{}
	for _, f := range strings.Fields(brief) {
		k, val, _ := strings.Cut(f, "=")
		if _, dup := fields[k]; dup {
			t.Fatalf("brief names %s twice: %s", k, brief)
		}
		fields[k] = val
	}
	for k, want := range map[string]int64{"files": files, "dirs": dirs, "bytes": bytes, "requests": log, "first_pages": v("tree.first_pages")} {
		if fields[k] != fmt.Sprint(want) {
			t.Errorf("%s=%s, want %d (brief %s)", k, fields[k], want, brief)
		}
	}
	if v("list_requests") != log {
		t.Errorf("list_requests %d, the store logged %d", v("list_requests"), log)
	}
}

type treeEmptyCycle struct {
	*azblobtest.TreeStore
	requests int
}

func (c *treeEmptyCycle) List(_ context.Context, in *client.ListInput) (*client.ListOutput, error) {
	c.requests++
	if c.requests > 3 {
		return nil, fmt.Errorf("unexpected request after an empty marker repeated")
	}
	marker := "page-a"
	if in.Marker == "page-a" {
		marker = "page-b"
	}
	return &client.ListOutput{NextMarker: marker}, nil
}

// An Azure wire chain can cycle inside the adapter, before the tree core
// sees a continuation token. The listing must refuse that repeated marker.
func TestTreeWireEmptyCycle(t *testing.T) {
	api := &treeEmptyCycle{TreeStore: azblobtest.NewTreeStore(nil)}
	o := mustOpenTree(t, api, "", 1, 1)
	_, err := runTree(context.Background(), o, 1)
	if !errors.Is(err, source.ErrProtocol) || !errors.Is(err, objhttp.ErrInvalidPage) || api.requests != 3 {
		t.Fatalf("wire empty cycle: %v after %d requests, want a protocol error at the repeated third marker", err, api.requests)
	}
}

// The HNS row adds a slash to the wire name. Check the schema limit on
// the emitted key, including in dry runs where no Parquet writer checks it.
func TestTreeDirectoryKeyLimit(t *testing.T) {
	base := strings.Repeat("界", maxNameUnits-1)
	for _, tc := range []struct {
		suffix string
		ok     bool
	}{
		{"é/", true},
		{"界/", false},
	} {
		key := base + tc.suffix
		store := azblobtest.NewTreeStore([]string{key})
		o := mustOpenTree(t, store, "", 1, 10)
		rows, err := runTree(context.Background(), o, 1)
		if tc.ok {
			if err != nil || !slices.Equal(keysOf(rows), []string{key}) {
				t.Fatalf("%d-byte key: %v, %d rows", len(key), err, len(rows))
			}
		} else if !errors.Is(err, schema.ErrKeyTooLong) || len(rows) != 0 {
			t.Fatalf("%d-byte key: %v, %d rows; want key-length refusal", len(key), err, len(rows))
		}
	}
}

// TestTreeProbeFailsExhausted: with Policy.FailExhausted a namespace
// listing probe whose client retries are exhausted is admission's failure,
// unavailable, after that one probe and before its context ends; an
// asserted flat namespace does not stand in for it.
func TestTreeProbeFailsExhausted(t *testing.T) {
	defer keyrange.SetRequeueBackoff(time.Millisecond, time.Millisecond)()
	for _, flat := range []bool{false, true} {
		t.Run(fmt.Sprintf("flat=%v", flat), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second) // bounds an admission that does not end
			defer cancel()
			store := azblobtest.NewTreeStore([]string{"a/b"})
			store.Fail = func(n int) error {
				if n == 3 { // it is asked again: end it
					cancel()
				}
				return treeExhausted()
			}
			_, err := Open(ctx, "az://acct/c", Options{Client: refusedInfo{store}, Workers: 1, Flat: flat, Policy: keyrange.Policy{FailExhausted: true}})
			if n := len(store.Log()); err == nil || !errors.Is(objhttp.Classed(err), listing.ErrUnavailable) || ctx.Err() != nil || n != 1 {
				t.Fatalf("%v after %d probes, want the probe's failure, unavailable, after one", err, n)
			}
		})
	}
}

func TestTreeProbeAdmissionRetries(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		t.Run(fmt.Sprintf("canceled=%v", canceled), func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			stopped := errors.New("admission stopped")
			store := azblobtest.NewTreeStore([]string{"a/b"})
			store.Fail = func(n int) error {
				if n != 0 {
					return nil
				}
				if canceled {
					cancel(stopped)
				}
				return treeExhausted()
			}
			o, err := Open(ctx, "az://acct/c", Options{Client: refusedInfo{store}, Workers: 1})
			if canceled {
				if !errors.Is(err, stopped) || len(store.Log()) != 1 {
					t.Fatalf("admission: %v, %d probes; want cancellation after one attempt", err, len(store.Log()))
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			st := o.Report().Stats.(*Stats)
			if n := len(store.Log()); n != 2 || st.Namespace != "listing" || st.NamespaceProbeRequests != 2 || st.NamespaceProbeRequeues != 1 {
				t.Fatalf("admission: %d attempts, namespace %q, report counts %d requests and %d requeues",
					n, st.Namespace, st.NamespaceProbeRequests, st.NamespaceProbeRequeues)
			}
		})
	}
}

func TestTreeProbeAdmissionKeepsPermanentFailure(t *testing.T) {
	store := azblobtest.NewTreeStore(nil)
	store.Fail = func(int) error {
		return &client.Error{Status: 404, Code: "ContainerNotFound"}
	}
	_, err := Open(context.Background(), "az://acct/c", Options{Client: refusedInfo{store}, Workers: 1})
	if objhttp.Classify(err) != objhttp.ClassNotFound || len(store.Log()) != 1 {
		t.Fatalf("admission: %v, %d probes; want the not-found failure without retries", err, len(store.Log()))
	}
}

type silentInfo struct{ API }

func (silentInfo) AccountInfo(context.Context, string) (bool, error) {
	return false, client.ErrHNSUnknown
}

func TestTreeAdmissionProbeOverridesAssertion(t *testing.T) {
	store := azblobtest.NewTreeStore([]string{"a/b"})
	for _, api := range []API{silentInfo{store}, refusedInfo{store}} {
		var warnings int
		opt := Options{Client: api, Flat: true, Workers: 1, Warn: func(string, string) { warnings++ }}
		opened, err := Open(context.Background(), "az://acct/c", opt)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := opened.(*OpenedTree); !ok || opened.Report().Stats.(*Stats).Namespace != "listing" || warnings != 0 {
			t.Fatalf("%T: opened %+v with %d warnings, want HNS by listing", api, opened, warnings)
		}
		if _, err := OpenVersions(context.Background(), "az://acct/c", opt); !errors.Is(err, source.ErrUnsupported) {
			t.Fatalf("%T: all-version admission %v, want HNS refusal", api, err)
		}
	}
}

type lookupPages struct {
	*azblobtest.TreeStore
	list func(*client.ListInput) (*client.ListOutput, error)
}

func (a lookupPages) List(_ context.Context, in *client.ListInput) (*client.ListOutput, error) {
	return a.list(in)
}

func TestTreeAdmissionProbeContinuesEmptyPage(t *testing.T) {
	defer keyrange.SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	for _, flat := range []bool{false, true} {
		t.Run(fmt.Sprintf("assume_flat=%t", flat), func(t *testing.T) {
			var markers []string
			api := lookupPages{TreeStore: azblobtest.NewTreeStore(nil), list: func(in *client.ListInput) (*client.ListOutput, error) {
				markers = append(markers, in.Marker)
				switch in.Marker {
				case "":
					return &client.ListOutput{NextMarker: "next"}, nil
				case "next":
					if len(markers) == 2 {
						return nil, treeExhausted()
					}
					return &client.ListOutput{Items: []client.Item{{Name: "dir", Dir: true, Hierarchical: true}}}, nil
				default:
					return nil, errors.New("unexpected admission marker")
				}
			}}
			opened, err := Open(context.Background(), "az://acct/c", Options{Client: silentInfo{api}, Flat: flat, Workers: 1})
			if _, ok := opened.(*OpenedTree); err != nil || !ok || !slices.Equal(markers, []string{"", "next", "next"}) {
				t.Fatalf("admission: opened %T, err %v, markers %q; want HNS proved after following and retrying next", opened, err, markers)
			}
			stats := opened.Report().Stats.(*Stats)
			if stats.Namespace != "listing" || stats.NamespaceProbeRequests != 3 || stats.NamespaceProbeEmptyPages != 1 || stats.NamespaceProbeRequeues != 1 {
				t.Fatalf("admission: namespace %q, %d requests, %d empty continuations, %d requeues",
					stats.Namespace, stats.NamespaceProbeRequests, stats.NamespaceProbeEmptyPages, stats.NamespaceProbeRequeues)
			}
		})
	}
}

func TestTreeAdmissionProbeRejectsMarkerCycle(t *testing.T) {
	var markers []string
	api := lookupPages{TreeStore: azblobtest.NewTreeStore(nil), list: func(in *client.ListInput) (*client.ListOutput, error) {
		markers = append(markers, in.Marker)
		switch len(markers) {
		case 1, 3:
			return &client.ListOutput{NextMarker: "a"}, nil
		case 2:
			return &client.ListOutput{NextMarker: "b"}, nil
		default:
			return nil, errors.New("unexpected extra admission request")
		}
	}}
	_, err := Open(context.Background(), "az://acct/c", Options{Client: silentInfo{api}, Workers: 1})
	if !errors.Is(err, objhttp.ErrInvalidPage) || !slices.Equal(markers, []string{"", "a", "b"}) {
		t.Fatalf("admission: err %v, markers %q, want invalid page at a repeated marker", err, markers)
	}
}

func TestTreeAdmissionProbeCancelsBetweenPages(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	cause := errors.New("stop admission")
	var markers []string
	api := lookupPages{TreeStore: azblobtest.NewTreeStore(nil), list: func(in *client.ListInput) (*client.ListOutput, error) {
		markers = append(markers, in.Marker)
		if len(markers) > 1 {
			return nil, errors.New("unexpected request after cancellation")
		}
		cancel(cause)
		return &client.ListOutput{NextMarker: "next"}, nil
	}}
	_, err := Open(ctx, "az://acct/c", Options{Client: silentInfo{api}, Flat: true, Workers: 1})
	if !errors.Is(err, cause) || !slices.Equal(markers, []string{""}) {
		t.Fatalf("admission: err %v, markers %q, want cancellation before the next request", err, markers)
	}
}

// malformedPages answers a listing of an empty page and then a page of
// entry d/a, each page's requests failing rounds times first on an answer
// that does not parse.
func malformedPages(rounds int, asked *[]string) lookupPages {
	return lookupPages{TreeStore: azblobtest.NewTreeStore(nil), list: func(in *client.ListInput) (*client.ListOutput, error) {
		*asked = append(*asked, in.Marker)
		n := 0
		for _, m := range *asked {
			if m == in.Marker {
				n++
			}
		}
		switch {
		case n <= rounds:
			return nil, exhaustedBy(objhttp.ErrSyntax)
		case in.Marker == "":
			return &client.ListOutput{NextMarker: "next"}, nil
		}
		return &client.ListOutput{Items: []client.Item{{Name: "d/a", Dir: true, Hierarchical: true}}}, nil
	}}
}

// TestTreeMalformedRounds: a page of a directory lookup that does not parse
// is asked again four times, each page counting its own rounds, and ends the
// listing on the fifth. The namespace probe takes such an answer for none
// and asks again without end.
func TestTreeMalformedRounds(t *testing.T) {
	defer keyrange.SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	for _, rounds := range []int{4, 5} {
		var asked []string
		o := mustOpenTree(t, malformedPages(rounds, &asked), "", 1, 1)
		l := dirLister{c: o.t.client, p: o.t.p, t: o.t}
		_, _, err := l.Lookup(t.Context(), "d/", "a")
		if rounds == 4 && (err != nil || len(asked) != 10) || rounds == 5 && (!errors.Is(err, objhttp.ErrSyntax) || len(asked) != 5) {
			t.Errorf("%d rounds a page: %v after requests at %q", rounds, err, asked)
		}
	}

	var asked []string
	opened, err := Open(t.Context(), "az://acct/c", Options{Client: silentInfo{malformedPages(6, &asked)}, Workers: 1})
	if _, ok := opened.(*OpenedTree); !ok || len(asked) != 14 {
		t.Errorf("admission: opened %T, %v after %d probes, want the namespace proved after six rounds a page", opened, err, len(asked))
	}
}

func TestTreeLookupContinues(t *testing.T) {
	for _, cycle := range []bool{false, true} {
		t.Run(fmt.Sprint(cycle), func(t *testing.T) {
			var markers []string
			api := lookupPages{TreeStore: azblobtest.NewTreeStore(nil), list: func(in *client.ListInput) (*client.ListOutput, error) {
				markers = append(markers, in.Marker)
				switch len(markers) {
				case 1:
					return &client.ListOutput{NextMarker: "marker-a"}, nil
				case 2:
					if cycle {
						return &client.ListOutput{NextMarker: "marker-b"}, nil
					}
					return nil, treeExhausted()
				case 3:
					if cycle {
						return &client.ListOutput{NextMarker: "marker-a"}, nil
					}
					return &client.ListOutput{Items: []client.Item{{Name: "d/a", Dir: true}}}, nil
				default:
					return nil, errors.New("unexpected extra lookup request")
				}
			}}
			o := mustOpenTree(t, api, "", 1, 1)
			l := dirLister{c: o.t.client, p: o.t.p, t: o.t}
			entry, found, err := l.Lookup(context.Background(), "d/", "a")
			if cycle {
				if !errors.Is(err, objhttp.ErrInvalidPage) || !slices.Equal(markers, []string{"", "marker-a", "marker-b"}) {
					t.Fatalf("cycle: %v, markers %q", err, markers)
				}
				return
			}
			if err != nil || !found || entry.Name != "a" || !entry.Dir || !slices.Equal(markers, []string{"", "marker-a", "marker-a"}) {
				t.Fatalf("lookup: %+v found=%v err=%v, markers %q", entry, found, err, markers)
			}
			stats := o.t.Stats().Counters
			advanced, stalled := o.Frontier()
			if stats.Value("tree.lookup_empty_pages") != 1 || stats.Value("tree.lookup_requeues") != 1 || advanced != 1 || stalled != 0 {
				t.Fatalf("lookup accounts: %d empty, %d requeues, frontier %d/%d", stats.Value("tree.lookup_empty_pages"),
					stats.Value("tree.lookup_requeues"), advanced, stalled)
			}
		})
	}
}

type rejectedCredentialInfo struct {
	API
	dfsCalls int
}

func (rejectedCredentialInfo) AccountInfo(context.Context, string) (bool, error) {
	return false, &client.Error{Status: 403, Code: "AuthenticationFailed"}
}

func (r *rejectedCredentialInfo) NamespaceInfo(context.Context, string) (bool, error) {
	r.dfsCalls++
	return true, nil
}

func TestTreeAdmissionDoesNotProbeRejectedCredential(t *testing.T) {
	store := azblobtest.NewTreeStore([]string{"a/b"})
	api := &rejectedCredentialInfo{API: store}
	opt := Options{Client: api, Flat: true, Workers: 1}
	_, err := Open(context.Background(), "az://acct/c", opt)
	if objhttp.Classify(err) != objhttp.ClassAuth || len(store.Log()) != 0 || api.dfsCalls != 0 {
		t.Fatalf("inventory admission: %v, %d listing probes, %d Data Lake calls; want the original authentication failure", err, len(store.Log()), api.dfsCalls)
	}
	opt.Account, opt.Container = "acct", "c"
	_, err = New(context.Background(), opt)
	if objhttp.Classify(err) != objhttp.ClassAuth || len(store.Log()) != 0 || api.dfsCalls != 0 {
		t.Fatalf("flat admission: %v, %d listing probes, %d Data Lake calls; want the original authentication failure", err, len(store.Log()), api.dfsCalls)
	}
}

type refusedDataLake struct {
	silentInfo
	dfsCalls int
}

func (r *refusedDataLake) NamespaceInfo(context.Context, string) (bool, error) {
	r.dfsCalls++
	return false, &client.Error{Status: 403, Code: "AuthenticationFailed"}
}

// The endpoints can have different permissions. A silent Blob header and
// a Data Lake auth failure still allow a Blob list to prove HNS.
func TestTreeAdmissionProbeAfterDataLakeAuthFailure(t *testing.T) {
	store := azblobtest.NewTreeStore([]string{"a/b"})
	api := &refusedDataLake{silentInfo: silentInfo{store}}
	opened, err := Open(context.Background(), "az://acct/c", Options{Client: api, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := opened.(*OpenedTree); !ok || opened.Report().Stats.(*Stats).Namespace != "listing" || api.dfsCalls != 1 || len(store.Log()) != 1 {
		t.Fatalf("opened %T, %d Data Lake calls, %d listing probes; want HNS proved by listing after Data Lake refusal",
			opened, api.dfsCalls, len(store.Log()))
	}
}
