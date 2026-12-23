// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/keyrange/keyrangetest"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

func at(v client.Version, mtime int64) client.Version { v.Mtime = mtime; return v }

// b2Pages are two ListObjectVersions pages as Backblaze B2 sends them:
// each page's delete markers first, then its versions, and on the
// continuation the marker key's first entry marked IsLatest. In S3's
// order the first page ends at d's version 2, which is where B2 cuts it.
func b2Pages() []client.VersionPage {
	return []client.VersionPage{
		{Versions: []client.Version{
			at(ver("b", "b-dm", true, true), 5), at(ver("d", "d-dm", false, true), 3),
			at(ver("a", "a2", true, false), 9), at(ver("a", "a1", false, false), 8), at(ver("b", "b1", false, false), 4),
			at(ver("c", "c1", true, false), 7), at(ver("d", "d3", true, false), 6), at(ver("d", "d2", false, false), 2),
		}, IsTruncated: true, NextKeyMarker: "d", NextVersionIDMarker: "d2"},
		{Versions: []client.Version{at(ver("d", "d1", true, false), 1), at(ver("e", "e1", true, false), 10)}},
	}
}

// TestB2VersionsRepaired: on a B2 endpoint the pages are put in S3's order
// and the continuation's false IsLatest is cleared, and the report counts
// both.
func TestB2VersionsRepaired(t *testing.T) {
	f := &pagedVersions{t: t, pages: b2Pages()}
	p, err := NewVersions(t.Context(), Options{Bucket: "b", Workers: 1, Client: f, Endpoint: "https://s3.us-east-005.backblazeb2.com"})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := runVersions(t, p)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range rows {
		s := r.Data.VersionID
		if r.Data.IsLatest {
			s += "*"
		}
		got = append(got, s)
	}
	want := []string{"a2*", "a1", "b-dm*", "b1", "c1*", "d3*", "d-dm", "d2", "d1", "e1*"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%q, want %q", got, want)
	}
	c := p.Stats().Counters
	if c.Value("b2.versions_reordered") != 1 || c.Value("b2.latest_cleared") != 1 {
		t.Fatalf("reordered %d cleared %d", c.Value("b2.versions_reordered"), c.Value("b2.latest_cleared"))
	}
}

// TestB2VersionsOnlyOnB2: the same pages from another endpoint are not
// repaired; the run stops (protocol) rather than write them.
func TestB2VersionsOnlyOnB2(t *testing.T) {
	f := &pagedVersions{t: t, pages: b2Pages()}
	p, err := NewVersions(t.Context(), Options{Bucket: "b", Workers: 1, Client: f, Endpoint: "https://minio.example.com"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runVersions(t, p); !errors.Is(err, objhttp.ErrInvalidPage) {
		t.Fatalf("err=%v", err)
	}
}

// TestB2VersionsTieRefused: a delete marker and a version of one key in
// the same millisecond cannot be ordered; the page is invalid.
func TestB2VersionsTieRefused(t *testing.T) {
	f := &pagedVersions{t: t, pages: []client.VersionPage{{Versions: []client.Version{
		at(ver("k", "dm", true, true), 5), at(ver("k", "v1", false, false), 5)}}}}
	p, err := NewVersions(t.Context(), Options{Bucket: "b", Workers: 1, Client: f, Endpoint: "https://s3.us-east-005.backblazeb2.com"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runVersions(t, p); !errors.Is(err, objhttp.ErrInvalidPage) || !strings.Contains(err.Error(), "share a LastModified") {
		t.Fatalf("err=%v", err)
	}
	// Two versions in one millisecond keep B2's order.
	f = &pagedVersions{t: t, pages: []client.VersionPage{{Versions: []client.Version{
		at(ver("k", "v2", true, false), 5), at(ver("k", "v1", false, false), 5)}}}}
	p, err = NewVersions(t.Context(), Options{Bucket: "b", Workers: 1, Client: f, Endpoint: "https://s3.us-east-005.backblazeb2.com"})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := runVersions(t, p)
	if err != nil || len(rows) != 2 || rows[0].Data.VersionID != "v2" {
		t.Fatalf("err=%v rows=%+v", err, rows)
	}
}

// TestB2VersionsMissingVersionMarker: a truncated B2 page, delete markers
// first, whose NextKeyMarker names its last entry in S3's order (z's
// delete marker) and that carries no NextVersionIdMarker: the key marker
// alone would skip z's older versions. The page is refused as S3's order
// has it, the order the chain continues from, not as B2 sends it (where it
// ends on a), and not asked again.
func TestB2VersionsMissingVersionMarker(t *testing.T) {
	f := &pagedVersions{t: t, pages: []client.VersionPage{
		{Versions: []client.Version{at(ver("z", "d", true, true), 5), at(ver("a", "v", true, false), 9)}, IsTruncated: true, NextKeyMarker: "z"},
		{}, // the next page, after z alone: z's older version skipped
	}}
	p, err := NewVersions(t.Context(), Options{Bucket: "b", Workers: 1, Client: f, Compat: CompatB2})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := runVersions(t, p)
	if !errors.Is(err, objhttp.ErrInvalidPage) || !strings.Contains(err.Error(), "without a NextVersionIdMarker") || f.calls != 1 {
		t.Fatalf("err=%v, %d rows after %d requests: want an invalid page after one request", err, len(rows), f.calls)
	}
}

// b2Listing is the sorted fake listing with Backblaze B2's bound limit: a
// start-after over 1,023 bytes is refused, and so is B2's own continuation
// token after a page whose last key is (B2's token is that key).
type b2Listing struct {
	*keyrangetest.Sorted
	refused int
}

func (b *b2Listing) ListObjectsV2(ctx context.Context, in *client.ListInput) (*client.Page, error) {
	long := len(in.StartAfter) > b2MaxBound
	if tok := in.ContinuationToken; tok != "" {
		i, err := strconv.Atoi(tok)
		if err != nil {
			return nil, &client.Error{Status: 400, Code: "InvalidArgument", Message: "not a token of this store"}
		}
		long = len(b.Keys[i-1]) > b2MaxBound
	}
	if long {
		b.refused++
		return nil, &client.Error{Status: 400, Code: "InvalidRequest", Message: "File name in UTF8 must be no more than 1024 bytes"}
	}
	out, err := b.List(ctx, &keyrangetest.ListInput{Prefix: in.Prefix, Delimiter: in.Delimiter, StartAfter: in.StartAfter,
		ContinuationToken: in.ContinuationToken, MaxKeys: in.MaxKeys})
	if err != nil {
		return nil, err
	}
	pg := &client.Page{CommonPrefixes: out.CommonPrefixes, IsTruncated: out.IsTruncated, NextContinuationToken: out.NextContinuationToken}
	for _, o := range out.Contents {
		pg.Contents = append(pg.Contents, client.Object{Key: o.Key, Size: o.Size})
	}
	return pg, nil
}

// longKeys are short keys around runs of 1,024-byte keys (the longest B2
// stores), some ending in a multibyte character.
func longKeys() []string {
	var keys []string
	for i := range 300 {
		keys = append(keys, fmt.Sprintf("a/%04d", i))
	}
	for i := range 700 {
		pad := strings.Repeat("x", 1024-len("m/")-5)
		keys = append(keys, fmt.Sprintf("m/%s%05d", pad, i))
	}
	for i := range 300 {
		pad := strings.Repeat("y", 1024-len("n/")-3-2)
		keys = append(keys, fmt.Sprintf("n/%s%03dé", pad, i)) // é is 2 bytes: 1,024 in all
	}
	for i := range 300 {
		keys = append(keys, fmt.Sprintf("z/%04d", i))
	}
	slices.Sort(keys)
	return keys
}

// TestB2LongKeys: on a B2 endpoint swath lists past pages that end on a
// 1,024-byte key, sequentially, in parallel and resumed after such a key,
// sending no start-after over 1,023 bytes and no token B2 refuses.
func TestB2LongKeys(t *testing.T) {
	keys := longKeys()
	for _, c := range []struct {
		name    string
		workers int
		policy  keyrange.Policy
		after   string
	}{
		{name: "sequential", workers: 1, policy: keyrange.Policy{Sequential: true, PageSize: 100}},
		{name: "parallel", workers: 8, policy: keyrange.Policy{PageSize: 100}},
		{name: "resume after a long key", workers: 4, policy: keyrange.Policy{PageSize: 100}, after: keys[650]},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := &b2Listing{Sorted: keyrangetest.NewSorted(keys, false, 1)}
			p, err := New(t.Context(), Options{Bucket: "b", Client: b, Workers: c.workers, Policy: c.policy,
				Endpoint: "https://s3.us-east-005.backblazeb2.com"})
			if err != nil {
				t.Fatal(err)
			}
			want := keys
			if c.after != "" {
				if err := p.Restart(c.after); err != nil {
					t.Fatal(err)
				}
				want = keys[651:]
			}
			col := &collect{}
			if _, err := order.Run[Range, Object](t.Context(), p, col, &Schema, order.Options{Workers: c.workers, Budget: 100 * 256}); err != nil {
				t.Fatal(err)
			}
			if got := keysOf(col.rows); !slices.Equal(got, want) {
				t.Fatalf("%d keys, want %d", len(got), len(want))
			}
			if b.refused != 0 || p.Stats().Counters.Value("b2.long_key_restarts") == 0 {
				t.Fatalf("refused %d, restarts %d", b.refused, p.Stats().Counters.Value("b2.long_key_restarts"))
			}
		})
	}
}

// b2Keys lists prefix by pages of size entries, to its end or a refusal.
func b2Keys(ctx context.Context, c API, prefix, delimiter string, size int) (keys []string, err error) {
	in := client.ListInput{Bucket: s3test.Name, Prefix: prefix, Delimiter: delimiter, MaxKeys: size}
	for {
		out, _, err := b2List(ctx, c, in)
		if err != nil {
			return keys, err
		}
		for _, o := range out.Contents {
			keys = append(keys, o.Key)
		}
		keys = append(keys, out.CommonPrefixes...)
		if !out.IsTruncated {
			return keys, nil
		}
		in.ContinuationToken = out.NextContinuationToken
	}
}

// TestB2RestartExactOrRefused: whatever the page size, a listing through
// 1,024-byte keys is exact, or refused where a restart's page does not reach
// past its key; it neither repeats a page for ever nor loses a key.
func TestB2RestartExactOrRefused(t *testing.T) {
	p := strings.Repeat("m", 1019) + "/"
	keys := []string{p + "0", p + "a00/"}
	for i := range 998 { // between the two longest starts of the keys below
		keys = append(keys, fmt.Sprintf("%sb%c%c", p, 'A'+rune(i/50), 'A'+rune(i%50)))
	}
	keys = append(keys, p+"😀", p+"😃")
	slices.Sort(keys)
	exact := 0
	for _, size := range []int{2, 3, 7, 500, 999, 1000} {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		got, err := b2Keys(ctx, &b2Listing{Sorted: keyrangetest.NewSorted(keys, false, 1)}, p, "/", size)
		cancel()
		slices.Sort(got)
		switch {
		case err == nil && slices.Equal(got, keys):
			exact++
		case !errors.Is(err, objhttp.ErrInvalidPage) || len(slices.Compact(got)) != len(got):
			t.Errorf("page size %d: %d keys of %d, %v", size, len(got), len(keys), err)
		}
	}
	if exact == 0 {
		t.Error("no page size listed the folder")
	}
}

type onePage client.Page

func (p onePage) ListObjectsV2(context.Context, *client.ListInput) (*client.Page, error) {
	out := client.Page(p)
	out.Contents, out.CommonPrefixes = slices.Clone(p.Contents), slices.Clone(p.CommonPrefixes)
	return &out, nil
}

// TestB2List: a page ending on a long key is continued by a restart, whose
// page drops what the listing has.
func TestB2List(t *testing.T) {
	long := "k/" + strings.Repeat("x", 1022)
	// B2 sends a page's common prefixes sorted by their URL-encoded text, so
	// the greatest need not be the last.
	longCP := "é" + strings.Repeat("x", 1021) + "/"
	for _, c := range []struct {
		name, token string
		page        onePage
		next        string
		left        int
		refused     bool
	}{
		{"short keys", "T0", onePage{Contents: []client.Object{{Key: "a"}, {Key: "b"}}, IsTruncated: true, NextContinuationToken: "T"}, "T", 2, false},
		{"a long key", "T0", onePage{Contents: []client.Object{{Key: "a"}, {Key: long}}, IsTruncated: true, NextContinuationToken: "T"}, b2Restart + long, 2, false},
		{"a long folder", "T0", onePage{CommonPrefixes: []string{longCP, "a/"}, IsTruncated: true, NextContinuationToken: "T"}, b2Restart + longCP, 2, false},
		{"a restart", b2Restart + long, onePage{Contents: []client.Object{{Key: long}, {Key: "l"}}, CommonPrefixes: []string{"k/"}, IsTruncated: true, NextContinuationToken: "T"}, "T", 1, false},
		{"a restart that ends the listing", b2Restart + long, onePage{Contents: []client.Object{{Key: long}, {Key: "l"}}}, "", 1, false},
		{"a restart that ends at its key", b2Restart + long, onePage{Contents: []client.Object{{Key: long}}}, "", 0, true},
		{"a restart that is empty", b2Restart + long, onePage{}, "", 0, true},
		{"a restart out of order", b2Restart + long, onePage{Contents: []client.Object{{Key: long}, {Key: "k/a"}, {Key: "l"}}}, "", 0, true},
		{"a restart with nothing new", b2Restart + long, onePage{Contents: []client.Object{{Key: long}}, IsTruncated: true, NextContinuationToken: "T"}, "", 0, true},
		{"truncated without a token, for the caller to refuse", "T0", onePage{Contents: []client.Object{{Key: long}}, IsTruncated: true}, "", 1, false},
	} {
		out, restarted, err := b2List(t.Context(), c.page, client.ListInput{ContinuationToken: c.token})
		if c.refused {
			if !errors.Is(err, objhttp.ErrInvalidPage) {
				t.Errorf("%s: %v", c.name, err)
			}
			continue
		}
		if err != nil || out.NextContinuationToken != c.next || restarted != strings.HasPrefix(c.next, b2Restart) || len(out.Contents)+len(out.CommonPrefixes) != c.left {
			t.Errorf("%s: %+v, restarted %v, %v", c.name, out, restarted, err)
		}
	}
	stray := onePage{Contents: []client.Object{{Key: "a/x"}, {Key: "k/y"}}}
	if _, _, err := b2List(t.Context(), stray, client.ListInput{Prefix: "k/", ContinuationToken: b2Restart + long}); !errors.Is(err, source.ErrProtocol) || errors.Is(err, objhttp.ErrInvalidPage) {
		t.Errorf("a restart with a key of another prefix: %v", err)
	}
	if got := b2Start(strings.Repeat("x", 1022) + "é"); got != strings.Repeat("x", 1022) {
		t.Errorf("b2Start cut a character: %q", got[1015:])
	}
}

type routedStub struct{ pagedVersions }

func (routedStub) Route(bucket string) string {
	return "https://s3.us-west-004.backblazeb2.com/" + bucket
}

// TestCompat: auto decides by the endpoint given, else a supplied client's
// route; a store given decides, but is refused where the endpoint is of
// another that it would misread.
func TestCompat(t *testing.T) {
	const b2Host, other = "https://s3.us-east-005.backblazeb2.com", "https://store.example.com"
	for _, c := range []struct {
		opt  Options
		want bool
	}{
		{Options{Endpoint: b2Host}, true},
		{Options{Endpoint: b2Host, Compat: CompatAuto}, true},
		{Options{Endpoint: other}, false},
		{Options{}, false},
		{Options{Bucket: "b", Client: &routedStub{}}, true},
		{Options{Endpoint: other, Compat: CompatB2}, true},
		{Options{Compat: CompatB2}, true},
	} {
		if got, err := c.opt.b2(); err != nil || got != c.want {
			t.Errorf("%+v: %v %v, want %v", c.opt, got, err, c.want)
		}
	}
	for _, o := range []Options{{Endpoint: b2Host, Compat: CompatS3}, {Endpoint: b2Host, Compat: CompatR2}, {Endpoint: source.TigrisEndpoint, Compat: CompatB2}} {
		o.Bucket, o.AllVersions = "b", true
		if _, err := Open(t.Context(), "s3://b", o); !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), "leave it out") {
			t.Errorf("%s at %s: %v", o.Compat, o.Endpoint, err)
		}
	}
	if _, err := (&Options{Compat: "minio"}).b2(); err == nil {
		t.Error("an unknown store was accepted")
	}
	if _, err := ParseCompat("minio"); err == nil {
		t.Error("ParseCompat accepted minio")
	}
	for _, name := range []string{"auto", "s3", "r2", "b2"} {
		if c, err := ParseCompat(name); err != nil || string(c) != name {
			t.Errorf("ParseCompat(%q) = %q, %v", name, c, err)
		}
	}
}

// TestCompatOverridesEndpoint: --s3-compat b2 repairs B2's pages behind
// another host name, and s3 is refused on B2's own, before a request.
func TestCompatOverridesEndpoint(t *testing.T) {
	f := &pagedVersions{t: t, pages: b2Pages()}
	p, err := NewVersions(t.Context(), Options{Bucket: "b", Workers: 1, Client: f, Endpoint: "https://b2.example.com", Compat: CompatB2})
	if err != nil {
		t.Fatal(err)
	}
	if rows, err := runVersions(t, p); err != nil || len(rows) != 10 {
		t.Fatalf("b2 behind another host: %v, %d rows", err, len(rows))
	}
	f = &pagedVersions{t: t, pages: b2Pages()}
	_, err = NewVersions(t.Context(), Options{Bucket: "b", Workers: 1, Client: f, Endpoint: "https://s3.us-east-005.backblazeb2.com", Compat: CompatS3})
	if !errors.Is(err, source.ErrUnsupported) || f.calls != 0 {
		t.Fatalf("s3 on B2: %v, %d requests", err, f.calls)
	}
	if _, err := New(t.Context(), Options{Bucket: "b", Client: f, Compat: "minio"}); err == nil {
		t.Fatal("an unknown store opened")
	}
}

// TestStore: Options.Compat is the one statement of the store. auto reads
// the endpoint's host; a store given overrides it; and the listing
// follows the store: the folder walk on R2, by its host or by name, key
// ranges on any other, unless Options.Listing says otherwise.
func TestStore(t *testing.T) {
	const r2, b2, other = "https://acct.r2.cloudflarestorage.com", "https://s3.us-east-005.backblazeb2.com", "https://store.example.com"
	for _, c := range []struct {
		name   string
		opt    Options
		store  Compat
		tree   bool
		reason string
	}{
		{"aws", Options{}, CompatS3, false, reasonDefault},
		{"another host", Options{Endpoint: other}, CompatS3, false, reasonDefault},
		{"r2 host", Options{Endpoint: r2}, CompatR2, true, reasonR2Endpoint},
		{"r2 jurisdiction host", Options{Endpoint: "https://acct.eu.r2.cloudflarestorage.com"}, CompatR2, true, reasonR2Endpoint},
		{"b2 host", Options{Endpoint: b2}, CompatB2, false, reasonDefault},
		{"r2 by name", Options{Endpoint: other, Compat: CompatR2}, CompatR2, true, reasonR2Compat},
		{"r2 by name, no endpoint", Options{Compat: CompatR2}, CompatR2, true, reasonR2Compat},
		{"b2 by name", Options{Endpoint: other, Compat: CompatB2}, CompatB2, false, reasonDefault},
		{"s3 on an r2 host (swath diag)", Options{Endpoint: r2, Compat: CompatS3, RangeOnR2: true}, CompatS3, false, reasonDefault},
		{"b2 on an r2 host (swath diag)", Options{Endpoint: r2, Compat: CompatB2, RangeOnR2: true}, CompatB2, false, reasonDefault},
		{"r2, range asked (swath diag)", Options{Endpoint: r2, Listing: ListingRange, RangeOnR2: true}, CompatR2, false, reasonExplicitRange},
		{"b2, tree asked", Options{Endpoint: b2, Listing: ListingTree}, CompatB2, true, reasonExplicitTree},
	} {
		store, err := c.opt.store()
		if err != nil || store != c.store {
			t.Errorf("%s: store %q, %v, want %q", c.name, store, err, c.store)
		}
		tree, reason, err := c.opt.listing()
		if err != nil || tree != c.tree || reason != c.reason {
			t.Errorf("%s: listing tree %v, reason %q, %v, want %v, %q", c.name, tree, reason, err, c.tree, c.reason)
		}
	}
	// An R2 host stays R2 for the range warning and refusal whatever
	// Compat says.
	if o := (&Options{Endpoint: r2, Compat: CompatS3}); !o.r2() {
		t.Error("an R2 host with --s3-compat s3 is not warned as R2")
	}
	// Outside swath diag every way to key ranges on an R2 host is refused:
	// asked for, or chosen by auto for the store --s3-compat names.
	for _, o := range []Options{{Endpoint: r2, Listing: ListingRange}, {Endpoint: r2, Compat: CompatS3}, {Endpoint: r2, Compat: CompatB2}} {
		if _, _, err := o.listing(); !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), "swath diag list") {
			t.Errorf("R2 by key ranges outside swath diag, listing %q, compat %q: %v", o.Listing, o.Compat, err)
		}
	}
	if _, _, err := (&Options{Compat: "minio"}).listing(); err == nil {
		t.Error("an unknown store listed")
	}
}
