// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/source/tree"
	"github.com/varveio/swath/reader/listing"
)

// finalMarkers is a store that lists as S3 does (byte order, opaque
// tokens, common prefixes rolled up across pages) except in one shape,
// Tigris's as measured on 2026-11-29: a folder's listing (prefix ending in
// '/') with the delimiter and max-keys 1, without start-after or token,
// answers the folder's own marker alone, marked final, while keys follow
// it.
type finalMarkers struct {
	keys []string // in byte order
	mu   sync.Mutex
	hit  int // requests answered so
}

func (f *finalMarkers) ListObjectsV2(_ context.Context, in *client.ListInput) (*client.Page, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	after, skip := in.StartAfter, ""
	if in.ContinuationToken != "" {
		b, err := hex.DecodeString(in.ContinuationToken)
		if err != nil {
			return nil, err
		}
		after = string(b)
		if in.Delimiter != "" && strings.HasSuffix(after, in.Delimiter) && len(after) > len(in.Prefix) {
			skip = after // a common prefix: resume past every key under it
		}
	}
	max := int(in.MaxKeys)
	if max <= 0 || max > 1000 {
		max = 1000
	}
	out := &client.Page{}
	var last string
	for i := sort.SearchStrings(f.keys, after); i < len(f.keys); i++ {
		k := f.keys[i]
		if k <= after || (skip != "" && strings.HasPrefix(k, skip)) || !strings.HasPrefix(k, in.Prefix) {
			if k > in.Prefix && !strings.HasPrefix(k, in.Prefix) {
				break
			}
			continue
		}
		entry, cp := k, false
		if in.Delimiter != "" {
			if j := strings.Index(k[len(in.Prefix):], in.Delimiter); j >= 0 {
				entry, cp = k[:len(in.Prefix)+j+len(in.Delimiter)], true
			}
		}
		if cp && entry == last {
			continue
		}
		if len(out.Contents)+len(out.CommonPrefixes) == max {
			out.IsTruncated = true
			break
		}
		if cp {
			out.CommonPrefixes = append(out.CommonPrefixes, entry)
		} else {
			out.Contents = append(out.Contents, client.Object{Key: k})
		}
		last = entry
	}
	if out.IsTruncated {
		out.NextContinuationToken = hex.EncodeToString([]byte(last))
		if finalMarkerShape(in) && len(out.Contents) == 1 && out.Contents[0].Key == in.Prefix {
			out.IsTruncated, out.NextContinuationToken = false, ""
			f.hit++
		}
	}
	return out, nil
}

func finalMarkerShape(in *client.ListInput) bool {
	return in.Delimiter == "/" && in.MaxKeys == 1 && in.StartAfter == "" && in.ContinuationToken == "" && strings.HasSuffix(in.Prefix, "/")
}

// markerFolders are 30 folders, each with its marker and 40 keys, beside
// top-level keys, and one nested folder with a marker.
func markerFolders() []string {
	var keys []string
	for d := range 30 {
		keys = append(keys, fmt.Sprintf("d%02d/", d))
		for k := range 40 {
			keys = append(keys, fmt.Sprintf("d%02d/k%03d", d, k))
		}
	}
	keys = append(keys, "n/", "n/m/", "n/m/0", "n/m/1", "top")
	slices.Sort(keys)
	return keys
}

// TestFinalMarkerShape: Tigris answers a folder's delimited listing at
// max-keys 1 with the folder's marker alone, marked final. The folder walk
// would send that shape at --page-size 1, and asks for two entries instead
// (treeMinPage): it lists every key, with no error, at every page size.
// The range engine's seed sends the shape at 8 workers; a listing by key
// ranges may stop on what it cannot trust, but never finishes without
// some key. Each listing lists every key here today.
func TestFinalMarkerShape(t *testing.T) {
	keys := markerFolders()
	for _, listing := range []Listing{ListingRange, ListingTree} {
		for _, page := range []int{1, 2, 1000} {
			for _, workers := range []int{1, 8} {
				f := &finalMarkers{keys: keys}
				opt := Options{Bucket: "b", Client: f, Listing: listing, Workers: workers}
				opt.Policy.PageSize = page
				if listing == ListingRange {
					opt.Policy.Seed = true
				}
				inv, err := Open(context.Background(), "s3://b", opt)
				if err != nil {
					t.Fatal(err)
				}
				c := &collect{}
				switch o := inv.(type) {
				case *OpenedTree:
					_, err = order.Run[tree.FolderRange, Object](context.Background(), o.Walker, c, &Schema, order.Options{Workers: workers, Budget: 64 << 20})
					if err != nil || !slices.Equal(keysOf(c.rows), keys) {
						t.Errorf("tree page %d workers %d: %d of %d keys, err %v (%d final-marker answers): want every key and no error",
							page, workers, len(c.rows), len(keys), err, f.hit)
					}
					// The report shows when the walk asked for more than --page-size.
					want := int64(0)
					if page < treeMinPage {
						want = treeMinPage
					}
					if got := o.stats().Counters.Value("tree.page_size_floor"); got != want {
						t.Errorf("tree page %d workers %d: tree.page_size_floor %d, want %d", page, workers, got, want)
					}
				case *Opened[Object]:
					_, err = order.Run[Range, Object](context.Background(), o.p, c, &Schema, order.Options{Workers: workers, Budget: 64 << 20})
					if err == nil && !slices.Equal(keysOf(c.rows), keys) {
						t.Errorf("range page %d workers %d: exit 0 with %d of %d keys (%d final-marker answers)", page, workers, len(c.rows), len(keys), f.hit)
					}
				}
			}
		}
	}
}

// listServer serves api's ListObjectsV2 answers over HTTP, keys as XML
// text, for the client a live page lists through.
func listServer(t *testing.T, api API) *client.Client {
	t.Helper()
	s3test.NoCredentials(t)
	text := func(s string) string {
		var b strings.Builder
		xml.EscapeText(&b, []byte(s))
		return b.String()
	}
	ep := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		max, _ := strconv.Atoi(q.Get("max-keys"))
		out, err := api.ListObjectsV2(r.Context(), &client.ListInput{Prefix: q.Get("prefix"), Delimiter: q.Get("delimiter"),
			ContinuationToken: q.Get("continuation-token"), StartAfter: q.Get("start-after"), MaxKeys: max})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		var b strings.Builder
		b.WriteString("<ListBucketResult>")
		for _, o := range out.Contents {
			fmt.Fprintf(&b, "<Contents><Key>%s</Key><Size>1</Size></Contents>", text(o.Key))
		}
		for _, p := range out.CommonPrefixes {
			fmt.Fprintf(&b, "<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes>", text(p))
		}
		fmt.Fprintf(&b, "<IsTruncated>%t</IsTruncated><NextContinuationToken>%s</NextContinuationToken></ListBucketResult>", out.IsTruncated, text(out.NextContinuationToken))
		io.WriteString(w, b.String())
	}))
	c, err := client.New(context.Background(), client.Config{Endpoint: ep, PathStyle: true, Anonymous: true, Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// TestLiveFinalMarkerShape: a library's live pages of Limit 1 meet the
// shape too: a folder's first page would ask for one entry and get the
// folder's marker alone, marked final. Every level comes back whole, its
// marker as Self, each child once.
func TestLiveFinalMarkerShape(t *testing.T) {
	keys := markerFolders()
	f := &finalMarkers{keys: keys}
	src := live.NewSource(&Live{bucket: "b", client: listServer(t, f), location: "test"}, false)
	for _, prefix := range []string{"", "d00/", "n/", "n/m/"} {
		for _, limit := range []int{1, 2} {
			req := listing.PageRequest{Prefix: []byte(prefix), Limit: limit}
			var self string
			var got []string
			for pages := 0; ; pages++ {
				if pages > len(keys) {
					t.Fatalf("%q, limit %d: the level does not end", prefix, limit)
				}
				page, err := src.Page(context.Background(), req)
				if err != nil {
					t.Fatalf("%q, limit %d: %v", prefix, limit, err)
				}
				if page.Self != nil {
					self = string(page.Self.Key)
				}
				for _, e := range page.Entries {
					got = append(got, string(e.Key))
				}
				if page.Next == "" {
					break
				}
				req.Token = page.Next
			}
			var want []string
			for _, k := range keys {
				if rest, ok := strings.CutPrefix(k, prefix); ok && rest != "" {
					if i := strings.IndexByte(rest, '/'); i >= 0 {
						rest = rest[:i+1]
					}
					if c := prefix + rest; len(want) == 0 || want[len(want)-1] != c {
						want = append(want, c)
					}
				}
			}
			wantSelf := ""
			if prefix != "" {
				wantSelf = prefix
			}
			if self != wantSelf || !slices.Equal(got, want) {
				t.Errorf("%q, limit %d: Self %q and %d children %q, want %q and %d (%d final-marker answers)",
					prefix, limit, self, len(got), got, wantSelf, len(want), f.hit)
			}
		}
	}
}
