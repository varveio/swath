// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader/listing"
)

// b2Folders serves ListObjectsV2 as Backblaze B2 answers it (measured
// 2026-12-23): its token is the page's last entry in base64; a start-after
// or token over 1,023 bytes is refused; and a delimited page that starts at
// its own prefix is empty and final, though keys follow.
func b2Folders(t *testing.T, keys []string) string {
	keys = slices.Sorted(slices.Values(keys))
	return s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		prefix, delim, after := q.Get("prefix"), q.Get("delimiter"), q.Get("start-after")
		if tok := q.Get("continuation-token"); tok != "" {
			b, err := base64.StdEncoding.DecodeString(tok)
			if err != nil {
				t.Errorf("a token B2 did not send: %q", tok)
			}
			after = string(b)
		}
		w.Header().Set("Content-Type", "application/xml")
		if len(after) > b2MaxBound {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `<Error><Code>InvalidRequest</Code><Message>File name in UTF8 must be no more than 1024 bytes</Message></Error>`)
			return
		}
		limit := 1000
		if s := q.Get("max-keys"); s != "" {
			limit, _ = strconv.Atoi(s)
		}
		var body strings.Builder
		n, last, truncated := 0, "", false
		for _, k := range keys {
			if !strings.HasPrefix(k, prefix) || k <= after || delim != "" && prefix != "" && after == prefix {
				continue
			}
			name, folder := k, false
			if i := strings.Index(k[len(prefix):], "/"); delim != "" && i >= 0 {
				name, folder = k[:len(prefix)+i+1], true
			}
			if folder && (name == last || name <= after) {
				continue
			}
			if n == limit {
				truncated = true
				break
			}
			if n, last = n+1, name; folder {
				fmt.Fprintf(&body, "<CommonPrefixes><Prefix>%s</Prefix></CommonPrefixes>", url.QueryEscape(name))
			} else {
				fmt.Fprintf(&body, "<Contents><Key>%s</Key><LastModified>2026-12-23T00:00:00.000Z</LastModified><Size>1</Size></Contents>", url.QueryEscape(name))
			}
		}
		if truncated {
			fmt.Fprintf(&body, "<NextContinuationToken>%s</NextContinuationToken>", base64.StdEncoding.EncodeToString([]byte(last)))
		}
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><EncodingType>url</EncodingType><IsTruncated>%t</IsTruncated>%s</ListBucketResult>`, truncated, body.String())
	}))
}

// folderOf is a folder name of n bytes under top.
func folderOf(top string, n int) string {
	for n-len(top) > 201 {
		top += strings.Repeat("s", 200) + "/"
	}
	return top + strings.Repeat("t", n-len(top)-1) + "/"
}

// longFolderKeys are folders whose pages end on 1,024-byte keys: many that
// share all B2 takes of them, beside folders and short keys, and children
// of folders so long that their restart point is the folder itself, with
// and without a marker.
func longFolderKeys() []string {
	keys := []string{"a", "b/1", "z"}
	for i := range 40 {
		keys = append(keys, fmt.Sprintf("m/a%02d", i))
	}
	for i := range 40 {
		keys = append(keys, fmt.Sprintf("m/%s%02d", strings.Repeat("x", 1020), i))
	}
	keys = append(keys, "m/"+strings.Repeat("x", 1000)+"!/in", "m/y/1", "m/z")
	one, two := folderOf("one/", 1023), folderOf("two/", 1022)
	keys = append(keys, one, two+"é", two+"è", two+"ê", two+"a")
	for _, c := range "abcdefg" {
		keys = append(keys, one+string(c))
	}
	return keys
}

// TestB2FolderNoRoom: in a folder whose name leaves a start-after no room
// for more, a folder listing cannot go on, since from the name itself B2
// answers with an empty final page: it is refused. Key ranges can.
func TestB2FolderNoRoom(t *testing.T) {
	s3test.NoCredentials(t)
	folder := folderOf("p/", 1023)
	want := []string{folder, folder + "a", folder + "b"}
	c, err := client.New(t.Context(), client.Config{Endpoint: b2Folders(t, want), Region: "us-east-005", PathStyle: true, Anonymous: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range []struct {
		delimiter string
		size      int
		refused   bool
	}{{"/", 2, true}, {"/", 3, false}, {"", 2, false}} {
		got, err := b2Keys(t.Context(), c, folder, x.delimiter, x.size)
		if errors.Is(err, objhttp.ErrInvalidPage) != x.refused || !x.refused && (err != nil || !slices.Equal(got, want)) {
			t.Errorf("delimiter %q, pages of %d: %d keys, %v", x.delimiter, x.size, len(got), err)
		}
	}
}

// TestB2FolderLongKeys: a walk folder by folder and the library's pages go
// on past a page that ends on a 1,024-byte key, or at a page size too small
// to pass the keys that share its start, or in a folder whose name leaves no
// room for one, stop with an error. Neither loses a key.
func TestB2FolderLongKeys(t *testing.T) {
	s3test.NoCredentials(t)
	keys := longFolderKeys()
	want := slices.Sorted(slices.Values(keys))
	opt := Options{Bucket: s3test.Name, Endpoint: b2Folders(t, keys), PathStyle: true, Anonymous: true, Region: "us-east-005", Compat: CompatB2}
	for _, size := range []int{0, 1, 3, 7, 50, 64} {
		tr := opt
		tr.Listing, tr.Policy.PageSize = ListingTree, size
		rows, o, err := treeList(t, "s3://"+s3test.Name, tr, 4)
		if size > 0 && size < 50 {
			if !errors.Is(err, objhttp.ErrInvalidPage) {
				t.Errorf("page size %d: %v", size, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("page size %d: %v", size, err)
		}
		var got []string
		for i := range rows {
			got = append(got, rows[i].Key)
		}
		if !slices.Equal(got, want) {
			t.Errorf("page size %d: %d of %d keys", size, len(got), len(want))
		}
		if n := o.t.Stats().Counters.Value("b2.long_key_restarts"); (n > 0) != (size > 0) {
			t.Errorf("page size %d: %d restarts", size, n)
		}
	}

	l, err := OpenLive(context.Background(), opt)
	if err != nil {
		t.Fatal(err)
	}
	src := live.NewSource(l, false)
	for _, limit := range []int{1, 7, 50, 64, 1000} {
		var got []string
		var walk func(prefix []byte) error
		walk = func(prefix []byte) error {
			req := listing.PageRequest{Prefix: prefix, Limit: limit}
			for {
				pg, err := src.Page(context.Background(), req)
				if err != nil {
					return err
				}
				if pg.Self != nil {
					got = append(got, string(pg.Self.Key))
				}
				for _, e := range pg.Entries {
					if e.Kind == listing.KindPrefix {
						if err := walk(e.Key); err != nil {
							return err
						}
					} else {
						got = append(got, string(e.Key))
					}
				}
				if pg.Next == "" {
					return nil
				}
				req.Token = pg.Next
			}
		}
		if err := walk(nil); limit < 50 {
			if !errors.Is(err, objhttp.ErrInvalidPage) {
				t.Errorf("limit %d: %v", limit, err)
			}
			continue
		} else if err != nil {
			t.Fatalf("limit %d: %v", limit, err)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("limit %d: %d of %d keys", limit, len(got), len(want))
		}
	}
}
