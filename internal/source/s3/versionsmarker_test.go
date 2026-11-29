// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source/s3/client"
)

// textMarkers is a store whose ListObjectVersions NextKeyMarker is the
// page's last key as XML text, as Tigris's is (measured 2026-11-29: a key
// holding U+0001 comes back as U+FFFD, unencoded under encoding-type=url),
// while its NextVersionIdMarker is exact. A request resumes as S3 does:
// after the entry the markers name, or, when no entry has that key, at the
// first key after the key marker. On Tigris the changed marker answers an
// empty, final page, and the key's older versions and the keys after it
// are lost; the real key and the same version marker resume exactly.
// With exact the marker is the key as it is (AWS). With inclusive a key
// marker without a version marker also lists the marker key's own
// versions, as Ceph RGW 19.2.0 does (measured 2026-11-29); S3 lists only
// the keys after it.
type textMarkers struct {
	entries   []client.Version // key order, each key's newest first
	exact     bool
	inclusive bool
	mu        sync.Mutex
	calls     int
}

func (f *textMarkers) ListObjectsV2(context.Context, *client.ListInput) (*client.Page, error) {
	return nil, errors.New("current listing called")
}

func (f *textMarkers) ListObjectVersions(_ context.Context, in *client.VersionsInput) (*client.VersionPage, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	i := 0
	if in.KeyMarker != "" {
		i = len(f.entries)
		for j, e := range f.entries {
			if in.VersionIDMarker != "" && e.Key == in.KeyMarker && e.VersionID == in.VersionIDMarker {
				i = j + 1
				break
			}
			if e.Key > in.KeyMarker || f.inclusive && in.VersionIDMarker == "" && e.Key == in.KeyMarker {
				i = j
				break
			}
		}
	}
	max := int(in.MaxKeys)
	if max <= 0 || max > 1000 {
		max = 1000
	}
	out := &client.VersionPage{}
	for ; i < len(f.entries); i++ {
		e := f.entries[i]
		if !strings.HasPrefix(e.Key, in.Prefix) {
			continue
		}
		if len(out.Versions) == max {
			out.IsTruncated = true
			break
		}
		out.Versions = append(out.Versions, e)
	}
	if out.IsTruncated {
		last := out.Versions[len(out.Versions)-1]
		out.NextKeyMarker, out.NextVersionIDMarker = xmlText(last.Key), last.VersionID
		if f.exact {
			out.NextKeyMarker = last.Key
		}
	}
	return out, nil
}

// markerEntries puts a key holding ESC, with three versions, at the end of
// a full first page (999 keys before it, its newest version the 1,000th
// entry), then keys that sort after it and before its U+FFFD form.
func markerEntries() []client.Version {
	var e []client.Version
	for i := range 999 {
		e = append(e, ver(fmt.Sprintf("p/a%04d", i), "v1", true, false))
	}
	e = append(e, ver("p/file\x1b[0m", "v3", true, false), ver("p/file\x1b[0m", "v2", false, false), ver("p/file\x1b[0m", "v1", false, false))
	for i := range 300 {
		e = append(e, ver(fmt.Sprintf("p/file\x1b[1m%03d", i), "v1", true, false), ver(fmt.Sprintf("p/file-%03d", i), "v1", true, false))
	}
	slices.SortStableFunc(e, func(a, b client.Version) int { return strings.Compare(a.Key, b.Key) })
	return e
}

func runMarkers(t *testing.T, f *textMarkers, workers int, sequential bool) ([]VersionRow, Stats, error) {
	t.Helper()
	return runPaged(t, f, workers, sequential, 0)
}

// runPaged is runMarkers with pages of size entries (0: the default).
func runPaged(t *testing.T, f *textMarkers, workers int, sequential bool, size int) ([]VersionRow, Stats, error) {
	t.Helper()
	opt := Options{Bucket: "b", Workers: workers, Client: f}
	opt.Policy.Sequential, opt.Policy.PageSize = sequential, size
	p, err := NewVersions(context.Background(), opt)
	if err != nil {
		t.Fatal(err)
	}
	sink := &versionCollector{}
	_, err = order.Run(context.Background(), p, &lockedVersions{c: sink}, &VersionsSchema, order.Options{Workers: workers, Budget: 1 << 20, Groups: true})
	return sink.rows, p.Stats(), err
}

type lockedVersions struct {
	mu sync.Mutex
	c  *versionCollector
}

func (l *lockedVersions) Write(ctx context.Context, segs [][]VersionRow) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.c.Write(ctx, segs)
}

func entryIDs(rows []VersionRow) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.Key + " " + r.Data.VersionID
	}
	return out
}

func wantIDs(entries []client.Version) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.Key + " " + e.VersionID
	}
	return out
}

var markerPolicies = []struct {
	name       string
	workers    int
	sequential bool
}{{"sequential", 1, true}, {"w1", 1, false}, {"w8", 8, false}}

// TestVersionsTextMarkerRepaired: a page ending on a key XML cannot carry,
// whose NextKeyMarker is that key as XML text and whose version marker is
// the page's last version. Before the repair the listing exited 0 without
// the key's older versions and the 600 keys after it, as on Tigris. The
// marker is the last entry's key changed as XML changes it, so the next
// request names the key itself: every version is listed, once.
func TestVersionsTextMarkerRepaired(t *testing.T) {
	entries := markerEntries()
	for _, c := range markerPolicies {
		t.Run(c.name, func(t *testing.T) {
			rows, st, err := runMarkers(t, &textMarkers{entries: entries}, c.workers, c.sequential)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := entryIDs(rows), wantIDs(entries); !slices.Equal(got, want) {
				t.Fatalf("got %d entries, want %d", len(got), len(want))
			}
			if c.sequential && st.Counters.Value("versions.markers_repaired") == 0 {
				t.Fatalf("no marker repaired: %+v", st.Counters)
			}
		})
	}
}

// TestVersionsOtherMarkerKept: markers that are neither the key nor its
// text form are the store's own, and stores resume from them: SeaweedFS
// sends the key in base64 (here, a page ending on "x\x01"), LocalStack
// the next key. They are followed as sent, never rewritten.
func TestVersionsOtherMarkerKept(t *testing.T) {
	last := ver("p/x\x01", "v1", true, false)
	for _, marker := range []string{base64.StdEncoding.EncodeToString([]byte(last.Key)), "p/x\x01a", "p/x\x01[cache]"} {
		out := &client.VersionPage{Versions: []client.Version{last}, IsTruncated: true, NextKeyMarker: marker, NextVersionIDMarker: "v1"}
		if textMarker(out) || out.NextKeyMarker != marker {
			t.Errorf("marker %q rewritten to %q", marker, out.NextKeyMarker)
		}
	}
	out := &client.VersionPage{Versions: []client.Version{last}, IsTruncated: true, NextKeyMarker: "p/x\uFFFD", NextVersionIDMarker: "v0"}
	if textMarker(out) {
		t.Error("a text-form marker with another entry's version id was rewritten")
	}
}

// TestVersionsExactMarkers: a store that sends the key as it is (AWS) lists
// the same entries exactly, and nothing is repaired.
func TestVersionsExactMarkers(t *testing.T) {
	entries := markerEntries()
	for _, c := range markerPolicies {
		t.Run(c.name, func(t *testing.T) {
			rows, st, err := runMarkers(t, &textMarkers{entries: entries, exact: true}, c.workers, c.sequential)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := entryIDs(rows), wantIDs(entries); !slices.Equal(got, want) {
				t.Fatalf("got %d entries, want %d", len(got), len(want))
			}
			if n := st.Counters.Value("versions.markers_repaired"); n != 0 {
				t.Fatalf("%d markers repaired on exact markers", n)
			}
		})
	}
}

// TestVersionsInclusiveKeyMarker: Ceph RGW answers a key marker without a
// version marker with the marker key's own versions too. A range that
// starts after a key (a split's upper child, a resume) then began with
// rows S3 never sends there, and the run stopped: "raw listing out of
// order" (live, at page sizes 1 and 2). They are dropped, the key's whole
// group across pages (bound_drops), and the listing is exact.
func TestVersionsInclusiveKeyMarker(t *testing.T) {
	var entries []client.Version
	for i := range 120 {
		k := fmt.Sprintf("p/%03d", i)
		for v := i%4 + 1; v > 0; v-- {
			entries = append(entries, ver(k, fmt.Sprintf("v%d", v), v == i%4+1, v == 2 && i%3 == 0))
		}
	}
	for _, size := range []int{1, 2, 1000} {
		for _, workers := range []int{1, 8} {
			t.Run(fmt.Sprintf("size%d-w%d", size, workers), func(t *testing.T) {
				rows, st, err := runPaged(t, &textMarkers{entries: entries, exact: true, inclusive: true}, workers, false, size)
				if err != nil {
					t.Fatal(err)
				}
				if got, want := entryIDs(rows), wantIDs(entries); !slices.Equal(got, want) {
					t.Fatalf("got %d entries, want %d", len(got), len(want))
				}
				if size < 1000 && workers > 1 && st.Counters.Value("bound_drops") == 0 {
					t.Fatalf("no rows dropped at a key marker: %+v", st.Counters)
				}
			})
		}
	}
}

// TestVersionsTextMarkerEncodedKey: Tigris sends NextKeyMarker as raw
// text under encoding-type=url. For a key holding % (or +) as well as a
// control character, the decoded marker ("p/aA�" for "p/a%41\x01")
// is not the key's text form, while the marker as sent is: the repair
// must recognize it as sent, or the next page resumes past every key in
// between.
func TestVersionsTextMarkerEncodedKey(t *testing.T) {
	body := `<ListVersionsResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated>` +
		"<NextKeyMarker>p/a%41�</NextKeyMarker><NextVersionIdMarker>v1</NextVersionIdMarker>" +
		`<Version><Key>p%2Fa%2541%01</Key><VersionId>v1</VersionId><IsLatest>true</IsLatest>` +
		`<LastModified>2026-11-29T00:00:00.000Z</LastModified><ETag>"e"</ETag><Size>1</Size></Version></ListVersionsResult>`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, body) }))
	t.Cleanup(srv.Close)
	c, err := client.New(context.Background(), client.Config{Endpoint: srv.URL, PathStyle: true, Anonymous: true, Region: "us-east-1"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.ListObjectVersions(context.Background(), &client.VersionsInput{Bucket: "b", MaxKeys: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !textMarker(out) || out.NextKeyMarker != "p/a%41\x01" {
		t.Fatalf("marker %q, want the key %q", out.NextKeyMarker, "p/a%41\x01")
	}
}
