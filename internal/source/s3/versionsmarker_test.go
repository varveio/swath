// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/s3/s3test"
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

// TestKeyMarker: a NextKeyMarker is read against the page's last entry,
// in keyMarker's order: decoded (S3), as sent (LocalStack), as XML text
// (Tigris, set back to the key), then decoded as the store's own marker
// (SeaweedFS's base64, MinIO's suffix, a next key), which is followed as
// sent. A marker that names no entry and does not decode is an invalid
// page, and so is one that names the page's last version, in any of the
// first three forms, without a version marker: the key marker alone would
// skip the rest of that key's versions. A common prefix has none.
func TestKeyMarker(t *testing.T) {
	page := func(key, vid, sent, decoded string, encoded bool) *client.VersionPage {
		return &client.VersionPage{Versions: []client.Version{ver("p/0", "v9", true, false), ver(key, "v1", true, false)}, IsTruncated: true,
			NextKeyMarker: sent, NextVersionIDMarker: vid, Encoded: encoded, DecodedKeyMarker: decoded}
	}
	prefix := page("a", "", "dir+one%2F", "dir one/", true)
	prefix.CommonPrefixes = []string{"b/", "dir one/"}
	beforePrefix := page("p/x\x01", "", "p/x\uFFFD", "", false)
	beforePrefix.CommonPrefixes = []string{"q/"}
	encodedPrefix := page("a%2F", "", "a%2F", "a/", true)
	encodedPrefix.Versions = encodedPrefix.Versions[1:]
	encodedPrefix.CommonPrefixes = []string{"a/"}
	deleted := page("k", "", "k", "", false)
	deleted.Versions[1].DeleteMarker = true
	noID := page("k", "", "k", "", false)
	spaces := func(cp, decoded string) *client.VersionPage { // DigitalOcean Spaces: "null" for a common prefix
		p := page("a", "null", cp, decoded, true)
		p.CommonPrefixes = []string{"b/", cp}
		return p
	}
	noID.Versions[1].VersionID = ""
	for _, c := range []struct {
		name string
		out  *client.VersionPage
		want string
		form markerForm
	}{
		{"aws", page("p/a b", "v1", "p/a+b", "p/a b", true), "p/a b", markerDecoded},
		{"unencoded", page("p/x\x01", "v1", "p/x\x01", "", false), "p/x\x01", markerDecoded},
		{"common prefix", prefix, "dir one/", markerDecoded},
		{"localstack plus", page("p/a+b", "v1", "p/a+b", "p/a b", true), "p/a+b", markerAsSent},
		{"localstack percent", page("p/100%", "v1", "p/100%", "", true), "p/100%", markerAsSent},
		{"spaces prefix plus", spaces("c+01/", "c 01/"), "c+01/", markerAsSent},
		{"spaces prefix percent", spaces("c%-01/", ""), "c%-01/", markerAsSent},
		{"spaces prefix decodable", spaces("e=1%2001/", "e=1 01/"), "e=1%2001/", markerAsSent},
		{"encoded prefix, a key of its encoded form", encodedPrefix, "a/", markerDecoded},
		{"tigris", page("p/x\x01", "v1", "p/x\uFFFD", "", false), "p/x\x01", markerText},
		{"tigris encoded", page("p/x\x01", "v1", "p/x\uFFFD", "p/x\uFFFD", true), "p/x\x01", markerText},
		{"tigris %41", page("p/a%41\x01", "v1", "p/a%41\uFFFD", "p/aA\uFFFD", true), "p/a%41\x01", markerText},
		{"tigris bare %", page("p/a%\x01", "v1", "p/a%\uFFFD", "", true), "p/a%\x01", markerText},
		{"text encoded", page("p/x\x01", "v1", "p%2Fx%EF%BF%BD", "p/x\uFFFD", true), "p/x\x01", markerText},
		{"seaweedfs", page("p/x\x01", "v1", "cC94AQ==", "cC94AQ==", true), "cC94AQ==", markerDecoded},
		{"minio", page("p/a+b", "v1", "p/a%2Bb%5Bminio_cache%3Av2%5D", "p/a+b[minio_cache:v2]", true), "p/a+b[minio_cache:v2]", markerDecoded},
		{"next key", page("p/x\x01", "v1", "p/x\x01a", "", false), "p/x\x01a", markerDecoded},
		{"text, another version", page("p/x\x01", "v0", "p/x\uFFFD", "", false), "p/x\uFFFD", markerDecoded},
	} {
		got, form, err := keyMarker(c.out)
		if err != nil || got != c.want || form != c.form {
			t.Errorf("%s: %q form %d (%v), want %q form %d", c.name, got, form, err, c.want, c.form)
		}
	}
	for _, c := range []struct {
		name, refused string
		out           *client.VersionPage
	}{
		{"as sent, another version", "invalid URL escape", page("p/100%", "v0", "p/100%", "", true)},
		{"a version's id is not null", "NextVersionIdMarker null", page("p/100%", "null", "p/100%", "", true)},
		{"a version's id is not null, decoded", "NextVersionIdMarker null", page("p/a b", "null", "p/a+b", "p/a b", true)},
		{"aws, no version", "without a NextVersionIdMarker", page("p/a b", "", "p/a+b", "p/a b", true)},
		{"unencoded, no version", "without a NextVersionIdMarker", page("k", "", "k", "", false)},
		{"as sent, no version", "without a NextVersionIdMarker", page("p/a+b", "", "p/a+b", "p/a b", true)},
		{"text, no version", "without a NextVersionIdMarker", page("p/x\x01", "", "p/x\uFFFD", "", false)},
		{"text encoded, no version", "without a NextVersionIdMarker", page("p/x\x01", "", "p%2Fx%EF%BF%BD", "p/x\uFFFD", true)},
		{"delete marker, no version", "without a NextVersionIdMarker", deleted},
		{"a version without an id, no version", "without a NextVersionIdMarker", noID},
		{"before a common prefix, no version", "without a NextVersionIdMarker", beforePrefix},
	} {
		if got, _, err := keyMarker(c.out); !errors.Is(err, objhttp.ErrInvalidPage) || !strings.Contains(err.Error(), c.refused) {
			t.Errorf("%s: %q %v, want an invalid page (%s)", c.name, got, err, c.refused)
		}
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

// tigrisText serves one key's two versions and the key after it as Tigris
// does: the first page ends on the newest version, its NextKeyMarker the
// key as XML text (U+FFFD for U+0001), unencoded under encoding-type=url,
// while keys are encoded. The key itself with the version marker resumes
// exactly; any other marker answers an empty, final page.
func tigrisText(key string) http.Handler {
	entry := func(k, vid string, latest bool) string {
		return fmt.Sprintf(`<Version><Key>%s</Key><VersionId>%s</VersionId><IsLatest>%t</IsLatest>`+
			`<LastModified>2026-11-29T00:00:00.000Z</LastModified><ETag>"e"</ETag><Size>1</Size></Version>`, url.QueryEscape(k), vid, latest)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		q := req.URL.Query()
		body := `<ListVersionsResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated></ListVersionsResult>`
		switch {
		case !q.Has("key-marker"):
			body = `<ListVersionsResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated>` +
				"<NextKeyMarker>" + xmlText(key) + "</NextKeyMarker><NextVersionIdMarker>v2</NextVersionIdMarker>" +
				entry(key, "v2", true) + `</ListVersionsResult>`
		case q.Get("key-marker") == key && q.Get("version-id-marker") == "v2":
			body = `<ListVersionsResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>` +
				entry(key, "v1", false) + entry("p/z", "v1", true) + `</ListVersionsResult>`
		}
		io.WriteString(w, body)
	})
}

// TestVersionsTextMarkerAnyKey: Tigris's text-form marker is set back to
// the key whatever else the key holds. A key with a bare "%" ("p/a%\x01",
// marker "p/a%�") has a marker that does not decode: the page was refused
// as invalid before the repair could read it. With "%41" or "+" decoding
// changes the marker, which is recognized as sent.
func TestVersionsTextMarkerAnyKey(t *testing.T) {
	s3test.NoCredentials(t)
	for _, key := range []string{"p/x\x01", "p/a%\x01", "p/a%41\x01", "p/a+b\x01", "p/100%\x01%"} {
		opt := Options{Bucket: "b", Endpoint: s3test.Serve(t, tigrisText(key)), PathStyle: true, Anonymous: true, Workers: 1,
			Policy: keyrange.Policy{Sequential: true}}
		p, err := NewVersions(context.Background(), opt)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := runVersions(t, p)
		if got, want := entryIDs(rows), []string{key + " v2", key + " v1", "p/z v1"}; err != nil || !slices.Equal(got, want) {
			t.Errorf("%q: %v: %q, want %q", key, err, got, want)
			continue
		}
		if n := p.Stats().Counters.Value("versions.markers_repaired"); n != 1 {
			t.Errorf("%q: versions.markers_repaired %d, want 1", key, n)
		}
	}
}
