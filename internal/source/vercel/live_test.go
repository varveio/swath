// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package vercel

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/tree"
	"github.com/varveio/swath/internal/source/vercel/client"
	"github.com/varveio/swath/internal/source/vercel/verceltest"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// liveKeys are names whose byte order differs from the fake's reverse
// order and from any order by code points or Unicode normalization: a
// name that begins another's, a folder whose name begins an object's, a
// marker blob, empty path segments, literal URL characters, NFC beside
// NFD, a private-use character beside a supplementary one.
var liveKeys = []string{"/leading", "a", "a-foo", "a.foo", "a/", "a//", "a//x", "a/marker/", "a/nested/x", "a0", "ab/x", "b/",
	"é/x", "k?%+/x", "é/x", "", "\U00010000"}

// stamp is every fake blob's upload time, with nanoseconds the listing
// truncates to microseconds.
var stamp = time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC)

// corpus is the fake store's blobs at keys, each its own size.
func corpus(keys ...string) map[string]verceltest.Blob {
	blobs := make(map[string]verceltest.Blob, len(keys))
	for i, k := range keys {
		blobs[k] = verceltest.Blob{Size: int64(i + 1), UploadedAt: stamp, ETag: fmt.Sprintf(`"e%d"`, i)}
	}
	return blobs
}

// openLive opens the fake's store as a live source.
func openLive(t *testing.T, f *verceltest.Fake) *live.Source {
	t.Helper()
	st, err := OpenLive(t.Context(), verceltest.Store, Options{Token: verceltest.Token, HTTPClient: f.Client()})
	if err != nil {
		t.Fatal(err)
	}
	src := live.NewBucketSource(st, nil)
	t.Cleanup(func() { src.Close() })
	return src
}

// level is the level of prefix among keys as a page states it: the key at
// exactly prefix, if any, and each child, "prefix:" before a common
// prefix and "object:" before an object, in byte order.
func level(keys []string, prefix string) (self string, children []string) {
	seen := map[string]bool{}
	for _, k := range keys {
		rest, ok := strings.CutPrefix(k, prefix)
		switch {
		case !ok:
		case rest == "":
			self = "object:" + k
		case strings.Contains(rest, "/"):
			seen["prefix:"+prefix+rest[:strings.IndexByte(rest, '/')+1]] = true
		default:
			seen["object:"+k] = true
		}
	}
	for c := range seen {
		children = append(children, c)
	}
	slices.SortFunc(children, func(a, b string) int {
		return strings.Compare(a[strings.IndexByte(a, ':')+1:], b[strings.IndexByte(b, ':')+1:])
	})
	return self, children
}

func describe(e listing.Entry) string {
	if e.Kind == listing.KindPrefix {
		return "prefix:" + string(e.Key)
	}
	return "object:" + string(e.Key)
}

// pageAll reads every page of prefix's level at limit.
func pageAll(t *testing.T, src *live.Source, prefix string, limit int) (self string, children []string, err error) {
	t.Helper()
	token := ""
	for range 10000 {
		page, err := src.Page(t.Context(), listing.PageRequest{Prefix: []byte(prefix), Token: token, Limit: limit})
		if err != nil {
			return self, children, err
		}
		if len(page.Entries) > limit {
			t.Fatalf("a page of %d entries at limit %d", len(page.Entries), limit)
		}
		if page.Self != nil {
			self = describe(*page.Self)
		}
		for _, e := range page.Entries {
			children = append(children, describe(e))
		}
		if token = page.Next; token == "" {
			return self, children, nil
		}
	}
	t.Fatal("the level did not end")
	return
}

// TestLivePageSorted: a level that one answer holds, which the fake lists
// in reverse byte order, pages in byte order at any limit, each entry
// once, a marker blob at exactly the prefix as Self, and every object
// with its size and upload time.
func TestLivePageSorted(t *testing.T) {
	src := openLive(t, verceltest.New(corpus(liveKeys...)))
	for _, prefix := range []string{"", "a", "a/", "a//", "a/n", "e", "é/", "missing/"} {
		wantSelf, want := level(liveKeys, prefix)
		for _, limit := range []int{1, 2, 3, 1000} {
			self, got, err := pageAll(t, src, prefix, limit)
			if err != nil || self != wantSelf || !slices.Equal(got, want) {
				t.Fatalf("level %q at limit %d: self %q, %q, %v; want self %q, %q", prefix, limit, self, got, err, wantSelf, want)
			}
		}
	}

	page, err := src.Page(t.Context(), listing.PageRequest{Prefix: []byte("a/n"), Limit: 10})
	if err != nil || len(page.Entries) != 1 {
		t.Fatalf("level a/n: %+v, %v", page, err)
	}
	if e := page.Entries[0]; e.Kind != listing.KindPrefix || e.Size != nil || e.LastModified != nil {
		t.Fatalf("common prefix %+v", e)
	}
	page, err = src.Page(t.Context(), listing.PageRequest{Prefix: []byte("a/"), Limit: 10})
	if err != nil || page.Self == nil {
		t.Fatalf("level a/: %+v, %v", page, err)
	}
	if e := page.Self; *e.Size != 5 || !e.LastModified.Equal(stamp.Truncate(time.Microsecond)) || e.LastModified.Location() != time.UTC {
		t.Fatalf("self %+v, size %d, modified %v", e, *e.Size, e.LastModified)
	}
}

// wide is n objects and two folders in one level, named so that byte
// order is their numeric order. One folder sorts among the objects of
// the first answer, which lists it after them all; the other after every
// object.
func wide(n int) []string {
	keys := make([]string, 0, n+2)
	for i := range n {
		keys = append(keys, fmt.Sprintf("w/%05d", i))
	}
	return append(keys, "w/00500/x", "w/50000/x")
}

// TestLivePageLongLevel: a level longer than one answer is served in the
// store's order: in byte order, it pages whole at any limit, each answer
// asked with the cursor and limit it was issued for (the fake refuses
// any other); out of byte order, whether within an answer or only
// across two, it is listing.ErrUnsupported from the page that shows it,
// never ErrInvalidPage and never a page out of order.
func TestLivePageLongLevel(t *testing.T) {
	keys := wide(2*client.MaxPageSize + 1)
	_, want := level(keys, "w/")
	f := verceltest.New(corpus(keys...))
	f.Arrange(func([]string) {})
	src := openLive(t, f)
	for _, limit := range []int{97, client.MaxPageSize - 1, client.MaxPageSize, 5000} {
		_, got, err := pageAll(t, src, "w/", limit)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("limit %d: %d children, %v; want %d", limit, len(got), err, len(want))
		}
	}

	for _, tc := range []struct {
		name    string
		arrange func([]string)
		served  int // children served before the refusal, at limit 500
	}{
		{"reverse", slices.Reverse[[]string], 0},
		// Each answer ascends; the third begins with the first key,
		// below the end of the second.
		{"across answers", func(s []string) { first := s[0]; copy(s, s[1:2*client.MaxPageSize+1]); s[2*client.MaxPageSize] = first }, 2 * client.MaxPageSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.Arrange(tc.arrange)
			_, got, err := pageAll(t, src, "w/", 500)
			if !errors.Is(err, listing.ErrUnorderedLevel) || !errors.Is(err, listing.ErrUnsupported) || errors.Is(err, listing.ErrInvalidPage) || len(got) != tc.served {
				t.Fatalf("served %d children, then %v; want %d, then ErrUnsupported", len(got), err, tc.served)
			}
			if !slices.Equal(got, want[1:1+tc.served]) {
				t.Fatalf("served %q... out of byte order", got[:min(len(got), 3)])
			}
		})
	}
}

// TestLivePageCursorRepeated: an answer whose next cursor is the one it
// was asked with is ErrInvalidPage, even when it lists new keys each
// time: the level would never end.
func TestLivePageCursorRepeated(t *testing.T) {
	f := verceltest.New(nil)
	var n int
	var mu sync.Mutex
	f.Answer(func(r *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		n++
		return verceltest.Response(verceltest.Page{Blobs: []verceltest.WireBlob{blob(fmt.Sprintf("k%05d", n))}, Folders: []string{},
			HasMore: true, Cursor: "c"})
	})
	_, got, err := pageAll(t, openLive(t, f), "", 1000)
	if !errors.Is(err, listing.ErrInvalidPage) || len(got) != 1 {
		t.Fatalf("served %q, then %v; want one page, then ErrInvalidPage", got, err)
	}
}

// TestLivePageLevelGrows: a sorted level that no longer fits one answer
// on a later page is listing.ErrUnsupported, not a page in another
// order.
func TestLivePageLevelGrows(t *testing.T) {
	f := verceltest.New(corpus("w/1", "w/2"))
	src := openLive(t, f)
	page, err := src.Page(t.Context(), listing.PageRequest{Prefix: []byte("w/"), Limit: 1})
	if err != nil || page.Next == "" {
		t.Fatalf("first page %+v, %v", page, err)
	}
	f.Set(corpus(wide(client.MaxPageSize + 1)...))
	if _, err := src.Page(t.Context(), listing.PageRequest{Prefix: []byte("w/"), Token: page.Next, Limit: 1}); !errors.Is(err, listing.ErrUnorderedLevel) || !errors.Is(err, listing.ErrUnsupported) {
		t.Fatalf("second page: %v, want ErrUnsupported", err)
	}
}

// TestLivePageTwice: a key listed twice in one level, in one answer or
// across two, is ErrInvalidPage, at a limit that cuts between the two.
func TestLivePageTwice(t *testing.T) {
	f := verceltest.New(nil)
	for _, pages := range [][]verceltest.Page{
		{{Blobs: []verceltest.WireBlob{blob("x"), blob("y"), blob("x")}, Folders: []string{}}},
		{{Blobs: []verceltest.WireBlob{blob("x"), blob("y")}, Folders: []string{}, HasMore: true, Cursor: "c"},
			{Blobs: []verceltest.WireBlob{blob("y")}, Folders: []string{}}},
	} {
		f.Answer(func(r *http.Request) (*http.Response, error) {
			if r.URL.Query().Get("cursor") == "c" {
				return verceltest.Response(pages[1])
			}
			return verceltest.Response(pages[0])
		})
		_, got, err := pageAll(t, openLive(t, f), "", 1)
		if !errors.Is(err, listing.ErrInvalidPage) {
			t.Fatalf("%d answers: %q, %v; want ErrInvalidPage", len(pages), got, err)
		}
	}
}

func blob(key string) verceltest.WireBlob {
	return verceltest.WireBlob{Pathname: key, Size: 1, UploadedAt: stamp.Format(time.RFC3339Nano), ETag: "e"}
}

// TestLiveTokens: a store token of another form, or one this store did
// not issue, is ErrInvalidToken before any request; a token for another
// prefix is refused by the source.
func TestLiveTokens(t *testing.T) {
	f := verceltest.New(corpus(liveKeys...))
	st, err := OpenLive(t.Context(), verceltest.Store, Options{Token: verceltest.Token, HTTPClient: f.Client()})
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{"x", "s\x00", "s\x00c\x00k", "n\x00\x00k", "z\x00\x00k", "a\x00c"} {
		if _, err := st.List(t.Context(), nil, token, 10); !errors.Is(err, listing.ErrInvalidToken) {
			t.Errorf("token %q: %v, want ErrInvalidToken", token, err)
		}
	}
	if len(f.Sent()) != 0 {
		t.Fatalf("sent %q", f.Sent())
	}
	for _, c := range []cursor{{form: sortedCursor, last: []byte("k")}, {form: nextCursor, from: "c", last: []byte("k\x00?")}, {form: againCursor, last: []byte("k")}} {
		tok, err := c.encode()
		if err != nil {
			t.Fatal(err)
		}
		if got, err := decodeCursor(tok); err != nil || got.form != c.form || got.from != c.from || string(got.last) != string(c.last) {
			t.Fatalf("cursor %+v read back as %+v, %v", c, got, err)
		}
	}
	if _, err := (cursor{form: nextCursor, from: "c\x00"}).encode(); !errors.Is(err, listing.ErrInvalidPage) {
		t.Fatalf("a Vercel cursor holding NUL: %v", err)
	}
}

// TestLiveLookup: a key is present only when a blob has exactly its
// pathname: not a folder of its name with a "/", not a blob it is a
// prefix of, and found in any answer of its level, which the fake lists
// in reverse byte order; any other key is absent once its level ends.
func TestLiveLookup(t *testing.T) {
	keys := append(slices.Clone(liveKeys), "s")
	for i := range client.MaxPageSize + 500 {
		keys = append(keys, fmt.Sprintf("s%04d", i))
	}
	blobs := corpus(keys...)
	src := openLive(t, verceltest.New(blobs))
	for _, tc := range []struct {
		key     string
		present bool
	}{
		{"a", true}, {"a/", true}, {"a//x", true}, {"a/marker/", true}, {"b/", true}, {"é/x", true}, {"é/x", true},
		{"\U00010000", true}, {"s", true}, {"s0000", true}, {"s1499", true},
		{"a/marker", false}, {"a/nested/", false}, {"a/nested", false}, {"ab", false}, {"ab/", false}, {"é", false},
		{"e/x", false}, {"s1", false}, {"s15", false}, {"missing", false},
	} {
		r, err := src.Lookup(t.Context(), []byte(tc.key))
		switch {
		case err != nil:
			t.Fatalf("%q: %v", tc.key, err)
		case !tc.present && r.State != listing.LookupAbsent:
			t.Errorf("%q: %v %+v, want absent", tc.key, r.State, r.Entry)
		case tc.present && (r.State != listing.LookupPresent || string(r.Entry.Key) != tc.key || r.Entry.Kind != listing.KindObject ||
			*r.Entry.Size != blobs[tc.key].Size || !r.Entry.LastModified.Equal(stamp.Truncate(time.Microsecond))):
			t.Errorf("%q: %v %+v, want present, size %d", tc.key, r.State, r.Entry, blobs[tc.key].Size)
		}
	}
}

// TestLiveLookupUnknown: a lookup whose listing fails is unknown, with
// the failure's class: a refused token, a missing store, a cursor sent
// twice. A lookup whose ctx ends returns ctx's error.
func TestLiveLookupUnknown(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer func(*http.Request) (*http.Response, error)
		want   error
	}{
		{"unauthorized", status(http.StatusUnauthorized, ""), listing.ErrAuth},
		{"forbidden", status(http.StatusForbidden, "forbidden"), listing.ErrAuth},
		{"missing store", status(http.StatusNotFound, "store_not_found"), listing.ErrNotFound},
		{"cursor twice", func(r *http.Request) (*http.Response, error) {
			return verceltest.Response(verceltest.Page{Blobs: []verceltest.WireBlob{}, Folders: []string{}, HasMore: true, Cursor: "again"})
		}, listing.ErrInvalidPage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := verceltest.New(corpus("k"))
			f.Answer(tc.answer)
			r, err := openLive(t, f).Lookup(t.Context(), []byte("k"))
			if err != nil || r.State != listing.LookupUnknown || !errors.Is(r.Reason, tc.want) {
				t.Fatalf("lookup: %+v, %v; want unknown, %v", r, err, tc.want)
			}
		})
	}

	ctx, cancel := context.WithCancel(t.Context())
	f := verceltest.New(corpus("k"))
	f.Answer(func(*http.Request) (*http.Response, error) {
		cancel()
		return nil, context.Canceled
	})
	if _, err := openLive(t, f).Lookup(ctx, []byte("k")); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup: %v", err)
	}
}

func status(code int, errCode string) func(*http.Request) (*http.Response, error) {
	return func(*http.Request) (*http.Response, error) {
		body := fmt.Sprintf(`{"error":{"code":%q,"message":"m"}}`, errCode)
		return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}, nil
	}
}

// TestLiveWalk: a walk hands every key under its prefix to emit exactly
// once, at one worker and at several, whatever order the store lists in,
// each with its size and upload time.
func TestLiveWalk(t *testing.T) {
	keys := append(slices.Clone(liveKeys), wide(client.MaxPageSize+3)...)
	blobs := corpus(keys...)
	f := verceltest.New(blobs)
	src := openLive(t, f)
	for _, workers := range []int{0, 1, 8} {
		for _, prefix := range []string{"", "a", "a/", "w/", "e", "missing/"} {
			var mu sync.Mutex
			seen := map[string]int{}
			sum, err := src.Walk(t.Context(), listing.WalkRequest{Prefix: []byte(prefix), Workers: workers}, func(b listing.WalkBatch) error {
				mu.Lock()
				defer mu.Unlock()
				for _, e := range b.Entries {
					seen[string(e.Key)]++
					if e.Kind != listing.KindObject || *e.Size != blobs[string(e.Key)].Size || !e.LastModified.Equal(stamp.Truncate(time.Microsecond)) {
						return fmt.Errorf("entry %q: %+v", e.Key, e)
					}
				}
				return nil
			})
			want := 0
			for _, k := range keys {
				if strings.HasPrefix(k, prefix) {
					want++
					if seen[k] != 1 {
						t.Errorf("workers %d, prefix %q: %q emitted %d times", workers, prefix, k, seen[k])
					}
				}
			}
			if err != nil || !sum.Complete || sum.Entries != int64(want) || len(seen) != want {
				t.Fatalf("workers %d, prefix %q: %+v, %v; %d distinct keys, want %d", workers, prefix, sum, err, len(seen), want)
			}
		}
	}
}

// TestLiveWalkCanceled: a walk whose ctx ends returns ctx's error, and
// emits nothing after.
func TestLiveWalkCanceled(t *testing.T) {
	src := openLive(t, verceltest.New(corpus(liveKeys...)))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	batches := 0
	_, err := src.Walk(ctx, listing.WalkRequest{Workers: 1}, func(listing.WalkBatch) error {
		batches++
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) || batches != 1 {
		t.Fatalf("walk: %v after %d batches; want canceled after 1", err, batches)
	}
}

// TestLiveWalkExhausted: a page whose client retries are spent fails the
// walk, ErrUnavailable, without asking it again at the folder level.
func TestLiveWalkExhausted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		retry := objhttp.Retry{}
		retry.Defaults()
		f := verceltest.New(corpus("k"))
		calls := 0
		f.Answer(func(*http.Request) (*http.Response, error) {
			calls++
			if calls > retry.MaxAttempts {
				return nil, nil // a folder-level requeue would succeed
			}
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody}, nil
		})
		_, err := openLive(t, f).Walk(t.Context(), listing.WalkRequest{}, func(listing.WalkBatch) error { return nil })
		if !errors.Is(err, listing.ErrUnavailable) || calls != retry.MaxAttempts {
			t.Fatalf("walk: %v after %d requests; want ErrUnavailable after %d", err, calls, retry.MaxAttempts)
		}
	})
}

// TestLiveWalkFolderLimit: a walk that meets a folder larger than its
// bound on one folder, or on every folder read at once, fails with
// listing.ErrUnsupported, not ErrUnavailable as an unclassed failure
// reads: asking again reads the same folder. The cause stays in the
// chain.
func TestLiveWalkFolderLimit(t *testing.T) {
	f := verceltest.New(corpus(liveKeys...))
	for _, c := range []struct {
		name    string
		opt     Options
		staging bool
	}{
		{"folder", Options{FolderBytes: 512}, false},
		{"staging", Options{FolderBytes: 4 << 10, StagingBytes: 512}, true},
	} {
		c.opt.Token, c.opt.HTTPClient = verceltest.Token, f.Client()
		st, err := OpenLive(t.Context(), verceltest.Store, c.opt)
		if err != nil {
			t.Fatal(err)
		}
		err = live.NewBucketSource(st, nil).Store().Walk(t.Context(), live.Walk{Workers: 4}, discard{})
		le, ok := errors.AsType[*tree.FolderLimitError](err)
		if !errors.Is(err, listing.ErrUnsupported) || errors.Is(err, listing.ErrUnavailable) || !ok || le.Staging != c.staging {
			t.Fatalf("%s: %v, want ErrUnsupported caused by a FolderLimitError (staging %v)", c.name, err, c.staging)
		}
	}
}

// discard is a walk's sink that keeps nothing.
type discard struct{}

func (discard) Entries(context.Context, []listing.Entry) error { return nil }
func (discard) Unread(listing.Unread)                          {}

// TestOpenLive: a store ID of the wrong form is ErrInvalidRequest and a
// token that is missing, malformed or another store's ErrAuth, before any
// request, its secret unquoted.
func TestOpenLive(t *testing.T) {
	f := verceltest.New(nil)
	for _, store := range []string{"", "store_", "Test123", "store_Test123/a", "store_Te st", "store_Test123\x00"} {
		if _, err := OpenLive(t.Context(), store, Options{Token: verceltest.Token, HTTPClient: f.Client()}); !errors.Is(err, listing.ErrInvalidRequest) {
			t.Errorf("store %q: %v, want ErrInvalidRequest", store, err)
		}
	}
	t.Setenv(TokenEnv, "")
	for _, token := range []string{"", "vercel_blob_rw_Other1_fixture-secret", "fixture-secret"} {
		_, err := OpenLive(t.Context(), verceltest.Store, Options{Token: token, HTTPClient: f.Client()})
		if !errors.Is(err, listing.ErrAuth) || strings.Contains(err.Error(), "fixture-secret") {
			t.Errorf("token %q: %v, want ErrAuth", token, err)
		}
	}
	if len(f.Sent()) != 0 {
		t.Fatalf("sent %q", f.Sent())
	}
}

// TestOpenListingRefuses: a saved listing of another store, provider or
// schema, or with a column a Vercel listing does not collect, is
// ErrNotAsListed.
func TestOpenListingRefuses(t *testing.T) {
	st, err := OpenLive(t.Context(), verceltest.Store, Options{Token: verceltest.Token, HTTPClient: verceltest.New(nil).Client()})
	if err != nil {
		t.Fatal(err)
	}
	meta := func(id reader.SchemaID, kind, uri, container string, columns ...string) reader.Metadata {
		return reader.Metadata{SchemaID: id, Source: &reader.SourceInfo{Kind: &kind, URI: &uri, Container: &container},
			Collected: &reader.Collected{Columns: append([]string{}, columns...)}}
	}
	ok := meta(reader.VercelObjectsV1, "vercel", "vercel://store_Test123/a/", verceltest.Store)
	if _, err := st.OpenListing(t.Context(), "a/", 0, ok); err != nil {
		t.Fatalf("the store's own listing: %v", err)
	}
	for _, m := range []reader.Metadata{
		meta(reader.VercelObjectsV1, "vercel", "vercel://store_Other1", "store_Other1"),
		meta(reader.VercelObjectsV1, "vercel", "vercel://store_Test1234", verceltest.Store),
		meta(reader.VercelObjectsV1, "s3", "s3://store_Test123", verceltest.Store),
		meta(reader.GCSObjectsV1, "vercel", "vercel://store_Test123", verceltest.Store),
		meta(reader.VercelObjectsV1, "vercel", "vercel://store_Test123", verceltest.Store, "storage_class"),
	} {
		if _, err := st.OpenListing(t.Context(), "", 0, m); !errors.Is(err, live.ErrNotAsListed) {
			t.Errorf("%s %s: %v, want ErrNotAsListed", *m.Source.Kind, *m.Source.URI, err)
		}
	}
}
