// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// objectSchemas are the schemas of current objects, which the view reads
// alike.
var objectSchemas = []reader.SchemaID{reader.S3ObjectsV1, reader.GCSObjectsV1, reader.AzureObjectsV1}

// TestEvidenceFromTheManifest: every answer carries the manifest's
// evidence and never widens it: its interval, scope
// and, only for a complete, unfiltered listing with nothing excluded, its
// count of unreadable entries.
func TestEvidenceFromTheManifest(t *testing.T) {
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects()}))
	e := inv.evidence()
	at := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	if e.Scope != nil || !e.Started.Equal(at("2026-11-12T09:00:00Z")) || !e.Finished.Equal(at("2026-11-12T09:00:01Z")) ||
		e.Unlocated == nil || *e.Unlocated != 0 {
		t.Fatalf("evidence %+v", e)
	}
	*e.Unlocated, e.Started = 9, nil
	if again := inv.evidence(); *again.Unlocated != 0 || again.Started == nil {
		t.Fatal("an answer's evidence shares the inventory's")
	}

	for _, c := range []struct {
		name string
		set  map[string]any
		want *int64
	}{
		{"unreadable entries", map[string]any{"complete": false, "unreadable": 3}, ptr[int64](3)},
		{"stopped early", map[string]any{"complete": false, "stop_reason": "max_keys"}, nil},
		{"a filter", map[string]any{"filters": []any{map[string]any{"filter": "include", "value": "*.txt"}}}, nil},
		{"an exclusion", map[string]any{"exclusions": []string{"out/"}}, nil},
		{"no count", map[string]any{"unreadable": nil}, nil},
		{"no filters member", map[string]any{"filters": nil}, nil},
		{"complete with unreadable entries", map[string]any{"unreadable": 2}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			ext := coverage(extension(reader.S3ObjectsV1), c.set)
			inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, ext: ext, rows: objects()[:3]}))
			got := inv.evidence().Unlocated
			if (got == nil) != (c.want == nil) || got != nil && *got != *c.want {
				t.Fatalf("Unlocated = %v, want %v", got, c.want)
			}
		})
	}

	// A manifest that records when its listing finished, not when it
	// started: the start is unknown, the finish stands.
	ext := coverage(extension(reader.S3ObjectsV1), map[string]any{"listing_started_at": nil})
	e = open(t, write(t, fixture{id: reader.S3ObjectsV1, ext: ext, rows: objects()[:3]})).evidence()
	if e.Started != nil || e.Finished == nil || !e.Finished.Equal(at("2026-11-12T09:00:01Z")) {
		t.Errorf("only a finish recorded: Started %v, Finished %v", e.Started, e.Finished)
	}
}

// TestOpenRefuses: a dataset of versions, whose keys repeat, and one whose
// manifest records no scope are refused as unsupported, by Open and by
// OpenDir; OpenDir of a directory with no dataset is ErrInvalidPage.
func TestOpenRefuses(t *testing.T) {
	version := map[string]any{"is_latest": true, "is_delete_marker": false}
	versions := write(t, fixture{id: reader.S3VersionsV1, rows: []rec{{key: "a", extra: version}, {key: "b", extra: version}}})
	ext := extension(reader.S3ObjectsV1)
	delete(ext, "scope")
	noScope := write(t, fixture{id: reader.S3ObjectsV1, ext: ext, rows: objects()[:2]})
	for name, dir := range map[string]string{"versions": versions, "no scope": noScope} {
		d, err := reader.OpenDir(context.Background(), dir, seekparquet.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		if _, err := Open(d); !errors.Is(err, listing.ErrUnsupported) {
			t.Errorf("%s: Open = %v, want ErrUnsupported", name, err)
		}
		if _, err := OpenDir(context.Background(), dir); !errors.Is(err, listing.ErrUnsupported) {
			t.Errorf("%s: OpenDir = %v, want ErrUnsupported", name, err)
		}
	}
	if _, err := OpenDir(context.Background(), t.TempDir()); !errors.Is(err, listing.ErrInvalidPage) {
		t.Errorf("OpenDir of a directory with no dataset = %v, want ErrInvalidPage", err)
	}
}

// TestEmptyInventory: a complete listing of nothing proves every key in its
// scope absent, and answers every question with nothing.
func TestEmptyInventory(t *testing.T) {
	ctx := context.Background()
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1}))
	if r, err := inv.Lookup(ctx, []byte("a")); err != nil || r.State != listing.LookupAbsent {
		t.Fatalf("Lookup = %+v, %v", r, err)
	}
	if p, err := inv.Page(ctx, listing.PageRequest{Limit: 10}); err != nil || len(p.Entries) != 0 || p.Next != "" || p.Self != nil {
		t.Fatalf("Page = %+v, %v", p, err)
	}
	s, err := inv.Walk(ctx, listing.WalkRequest{}, func(b listing.WalkBatch) error {
		t.Fatalf("emit %+v", b)
		return nil
	})
	if err != nil || s.Entries != 0 {
		t.Fatalf("Walk = %+v, %v", s, err)
	}
	sums, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}, {Key: []byte("a")}}, listing.SummaryOptions{})
	if err != nil || sums[0].Entries != 0 || *sums[0].Bytes != 0 || sums[1].State != listing.LookupAbsent {
		t.Fatalf("Summarize = %+v, %v", sums, err)
	}
}

// TestRowFaults: a value swath never writes is refused when the view reads
// it, never handed on or counted: by Walk, Page and Lookup, and by Summarize where
// it sums the value (a key's form is not one), as listing.ErrInvalidPage
// with the reader's error beside it. A common prefix holding a NUL is
// refused as its rows' keys are.
func TestRowFaults(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name string
		f    fixture
		want error
	}{
		{"negative size", fixture{id: reader.S3ObjectsV1, rows: []rec{{key: "a", size: ptr[int64](-1)}}}, reader.ErrRow},
		{"negative space on disk", fixture{id: reader.LocalV1, rows: []rec{{key: "a", kind: "file", alloc: ptr[int64](-8)}}}, reader.ErrRow},
		{"a kind swath does not write", fixture{id: reader.LocalV1, rows: []rec{{key: "a", kind: "door"}}}, reader.ErrRow},
		{"a directory without its slash", fixture{id: reader.LocalV1, rows: []rec{{key: "a", kind: "dir"}}}, reader.ErrRow},
		{"a file with a slash", fixture{id: reader.LocalV1, rows: []rec{{key: "a/", kind: "file"}}}, reader.ErrRow},
		{"hdfs negative size", fixture{id: reader.HDFSEntriesV1, rows: []rec{{key: "a", kind: "file", size: ptr[int64](-1), modified: ptr(base)}}}, reader.ErrRow},
		{"hdfs unknown kind", fixture{id: reader.HDFSEntriesV1, rows: []rec{{key: "a", kind: "hardlink", modified: ptr(base)}}}, reader.ErrRow},
		{"hdfs dir without slash", fixture{id: reader.HDFSEntriesV1, rows: []rec{{key: "a", kind: "dir", modified: ptr(base)}}}, reader.ErrRow},
		{"external negative size", fixture{id: reader.ExternalV1, rows: []rec{{key: "a", kind: "file", size: ptr[int64](-1)}}}, reader.ErrRow},
		{"external invalid kind", fixture{id: reader.ExternalV1, rows: []rec{{key: "a", kind: "unknown"}}}, reader.ErrRow},
		{"external file with slash", fixture{id: reader.ExternalV1, rows: []rec{{key: "a/", kind: "file"}}}, reader.ErrRow},
		{"a NUL in a key", fixture{id: reader.S3ObjectsV1, rows: []rec{{key: "a\x00b", size: ptr[int64](1)}}}, listing.ErrInvalidPage},
		{"a NUL in a common prefix", fixture{id: reader.S3ObjectsV1, rows: []rec{{key: "a\x00/b", size: ptr[int64](1)}}}, listing.ErrInvalidPage},
	} {
		t.Run(c.name, func(t *testing.T) {
			inv := open(t, write(t, c.f))
			_, err := inv.Walk(ctx, listing.WalkRequest{Workers: 1}, func(listing.WalkBatch) error { return nil })
			if !errors.Is(err, c.want) || !errors.Is(err, listing.ErrInvalidPage) {
				t.Errorf("Walk = %v, want %v", err, c.want)
			}
			if _, err := inv.Page(ctx, listing.PageRequest{Limit: 5}); !errors.Is(err, c.want) || !errors.Is(err, listing.ErrInvalidPage) {
				t.Errorf("Page = %v, want %v", err, c.want)
			}
			if c.want == listing.ErrInvalidPage {
				return
			}
			if _, err := inv.Lookup(ctx, []byte("a")); !errors.Is(err, c.want) || !errors.Is(err, listing.ErrInvalidPage) {
				t.Errorf("Lookup = %v, want %v", err, c.want)
			}
			if strings.Contains(c.name, "slash") {
				return
			}
			if _, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{}); !errors.Is(err, c.want) || !errors.Is(err, listing.ErrInvalidPage) {
				t.Errorf("Summarize = %v, want %v", err, c.want)
			}
		})
	}
}

// TestTimestampYears: a timestamp outside the years 1 to 9999 is read as
// it is by every question.
func TestTimestampYears(t *testing.T) {
	ctx := context.Background()
	for name, f := range map[string]fixture{
		"year 10000": {id: reader.S3ObjectsV1, rows: []rec{{key: "a", modified: ptr(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC))}}},
		"year 0":     {id: reader.LocalV1, rows: []rec{{key: "a", kind: "file", modified: ptr(time.Date(0, 12, 31, 23, 59, 59, 999999000, time.UTC))}}},
	} {
		want := *f.rows[0].modified
		inv := open(t, write(t, f))
		w, _, err := walk(t, inv, listing.WalkRequest{Workers: 1})
		if err != nil || len(w.entries) != 1 || !w.entries[0].LastModified.Equal(want) {
			t.Errorf("%s: walk %+v, %v", name, w.entries, err)
		}
		page, err := inv.Page(ctx, listing.PageRequest{Limit: 5})
		if err != nil || len(page.Entries) != 1 || !page.Entries[0].LastModified.Equal(want) {
			t.Errorf("%s: page %+v, %v", name, page.Entries, err)
		}
		lookup, err := inv.Lookup(ctx, []byte("a"))
		if err != nil || lookup.State != listing.LookupPresent || !lookup.Entry.LastModified.Equal(want) {
			t.Errorf("%s: lookup %+v, %v", name, lookup, err)
		}
		sums, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{})
		if err != nil || len(sums) != 1 || sums[0].Totals.Newest == nil || !sums[0].Totals.Newest.Equal(want) {
			t.Errorf("%s: summary %+v, %v", name, sums, err)
		}
	}
}

// TestFailureClasses: a failure to read the dataset is returned in a class
// of package listing, the cause kept; a context's error and an error the
// view classed are returned as they are.
func TestFailureClasses(t *testing.T) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	io := errors.New("read: input/output error")
	for _, c := range []struct {
		ctx       context.Context
		err, want error
	}{
		{context.Background(), &os.PathError{Op: "open", Err: os.ErrPermission}, listing.ErrAuth},
		{context.Background(), statusError(403), listing.ErrAuth},
		{context.Background(), &os.PathError{Op: "open", Err: os.ErrNotExist}, listing.ErrUnavailable},
		{context.Background(), &seekparquet.RefusalError{Code: seekparquet.CodeNoManifest}, listing.ErrInvalidPage},
		{context.Background(), &seekparquet.RefusalError{Code: seekparquet.CodeInvalidParquet}, listing.ErrInvalidPage},
		{context.Background(), &seekparquet.UnsupportedError{Code: seekparquet.UnsupportedEncoding}, listing.ErrUnsupported},
		{context.Background(), io, listing.ErrUnavailable},
		{context.Background(), errNotDirectory, listing.ErrNotDirectory},
		{ended, io, context.Canceled},
	} {
		err := failed(c.ctx, c.err)
		if !errors.Is(err, c.want) || c.ctx.Err() == nil && !errors.Is(err, c.err) {
			t.Errorf("failed(%v) = %v, want %v", c.err, err, c.want)
		}
	}
}

// statusError is a store's answer with an HTTP status, as objfile's carry.
type statusError int

func (e statusError) Error() string       { return "the store answered " + strconv.Itoa(int(e)) }
func (e statusError) HTTPStatusCode() int { return int(e) }

// TestRequestChecks: a request of the wrong form is ErrInvalidRequest,
// before anything is read.
func TestRequestChecks(t *testing.T) {
	ctx := context.Background()
	objects := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects()[:3]}))
	files := open(t, write(t, fixture{id: reader.LocalV1, rows: tree()}))
	emit := func(listing.WalkBatch) error { return nil }
	for name, err := range map[string]error{
		"empty key":                second(objects.Lookup(ctx, nil)),
		"NUL key":                  second(objects.Lookup(ctx, []byte("a\x00"))),
		"absolute local key":       second(files.Lookup(ctx, []byte("/a.txt"))),
		"zero limit":               second(objects.Page(ctx, listing.PageRequest{})),
		"local prefix no slash":    second(files.Page(ctx, listing.PageRequest{Prefix: []byte("d"), Limit: 1})),
		"local walk no slash":      second(files.Walk(ctx, listing.WalkRequest{Prefix: []byte("d")}, emit)),
		"negative workers":         second(objects.Walk(ctx, listing.WalkRequest{Workers: -1}, emit)),
		"no emit":                  second(objects.Walk(ctx, listing.WalkRequest{}, nil)),
		"no kind":                  third(objects.Summarize(ctx, nil, listing.SummaryOptions{Kinds: []listing.Kind{0}})),
		"negative summary workers": third(objects.Summarize(ctx, nil, listing.SummaryOptions{Workers: -1})),
		"empty exact target":       third(objects.Summarize(ctx, []listing.Target{{}}, listing.SummaryOptions{})),
		"local subtree no slash":   third(files.Summarize(ctx, []listing.Target{{Key: []byte("d"), Subtree: true}}, listing.SummaryOptions{})),
		"after the prefix itself":  second(objects.Page(ctx, listing.PageRequest{Prefix: []byte("a/"), After: []byte("a/"), Limit: 1})),
		"after an outside key":     second(objects.Page(ctx, listing.PageRequest{Prefix: []byte("a/"), After: []byte("b"), Limit: 1})),
		"after a grandchild":       second(objects.Page(ctx, listing.PageRequest{Prefix: []byte("a/"), After: []byte("a/b/c"), Limit: 1})),
		"after a grandchild/":      second(objects.Page(ctx, listing.PageRequest{Prefix: []byte("a/"), After: []byte("a/b/c/"), Limit: 1})),
		"after a NUL":              second(objects.Page(ctx, listing.PageRequest{Prefix: []byte("a/"), After: []byte("a/\x00"), Limit: 1})),
		"after with a token":       second(objects.Page(ctx, listing.PageRequest{Prefix: []byte("a/"), After: []byte("a/b"), Token: "t", Limit: 1})),
		"NUL in a subtree target":  third(objects.Summarize(ctx, []listing.Target{{Key: []byte{0}, Subtree: true}}, listing.SummaryOptions{})),
	} {
		if !errors.Is(err, listing.ErrInvalidRequest) {
			t.Errorf("%s: %v, want ErrInvalidRequest", name, err)
		}
	}
}

func second[T any](_ T, err error) error { return err }

func third[T, U any](_ T, _ U, err error) error { return err }

// TestReportProvesNoAbsence: a dataset made from a store's report proves
// no key absent, whatever its coverage says; what it holds is present.
// TestReportRefreshedProvesAbsence covers the keys a later refresh listed.
func TestReportProvesNoAbsence(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name string
		set  func(ext map[string]any)
		want listing.LookupState
	}{
		{"a listing", func(map[string]any) {}, listing.LookupAbsent},
		{"eventual", func(ext map[string]any) { coverage(ext, map[string]any{"consistency": "eventual"}) }, listing.LookupUnknown},
		{"a promise not known", func(ext map[string]any) { coverage(ext, map[string]any{"consistency": "later"}) }, listing.LookupUnknown},
		{"an origin alone", func(ext map[string]any) { ext["origin"] = map[string]any{"kind": "s3-inventory"} }, listing.LookupUnknown},
	} {
		t.Run(c.name, func(t *testing.T) {
			ext := extension(reader.S3ObjectsV1)
			c.set(ext)
			rows := objects()[:3]
			inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, ext: ext, rows: rows}))
			r, err := inv.Lookup(ctx, []byte(rows[0].key+"-not-there"))
			if err != nil || r.State != c.want {
				t.Errorf("a key it lacks: %+v, %v; want %v", r, err, c.want)
			}
			if r, err := inv.Lookup(ctx, []byte(rows[0].key)); err != nil || r.State != listing.LookupPresent {
				t.Errorf("a key it holds: %+v, %v", r, err)
			}
			if g, err := inv.Gaps(nil, true); err != nil || g.Unlocated || len(g.Unread) != 0 {
				t.Errorf("gaps %+v, %v; want none: no read failed", g, err)
			}
			if known := inv.evidence().Unlocated != nil; known != (c.want == listing.LookupAbsent) {
				t.Errorf("Evidence.Unlocated known: %t", known)
			}
			// Nor is a walk or a summary complete, even of a key it holds.
			proves := c.want == listing.LookupAbsent
			if w, err := inv.Walk(ctx, listing.WalkRequest{}, func(listing.WalkBatch) error { return nil }); err != nil || w.Complete != proves {
				t.Errorf("walk %+v, %v; want Complete %t", w, err, proves)
			}
			out, _, err := inv.Summarize(ctx, []listing.Target{{Key: []byte(rows[0].key)}, {Subtree: true}}, listing.SummaryOptions{})
			if err != nil || out[0].Complete != proves || out[1].Complete != proves {
				t.Errorf("summaries %+v, %v; want Complete %t", out, err, proves)
			}
		})
	}
}

// TestNullOriginIsAListing: an origin of JSON null is a listing's missing
// origin, as for any descriptive member, so a complete listing still
// proves absence: a lookup of a key it lacks, and a page of a directory it
// lacks (ErrNotFound).
func TestNullOriginIsAListing(t *testing.T) {
	ctx := context.Background()
	ext := extension(reader.LocalV1)
	ext["origin"] = nil
	inv := open(t, write(t, fixture{id: reader.LocalV1, ext: ext, rows: tree()}))
	if r, err := inv.Lookup(ctx, []byte("missing")); err != nil || r.State != listing.LookupAbsent {
		t.Errorf("a key it lacks: %+v, %v; want absent", r, err)
	}
	if _, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("missing/"), Limit: 10}); !errors.Is(err, listing.ErrNotFound) {
		t.Errorf("a directory it lacks: %v, want ErrNotFound", err)
	}
}

// TestReportRefreshedProvesAbsence: a dataset made from a store's report
// and later refreshed over "a/" proves a key it lacks absent there, as of
// the refresh, and nowhere else.
func TestReportRefreshedProvesAbsence(t *testing.T) {
	ctx := context.Background()
	ext := coverage(extension(reader.S3ObjectsV1), map[string]any{"consistency": "eventual"})
	ext["origin"] = map[string]any{"kind": "s3-inventory"}
	sum := sha256.Sum256([]byte("the import as first written"))
	ext["initial_manifest_sha256"] = hex.EncodeToString(sum[:])
	ext["refreshed_ranges"] = []map[string]any{
		{"start_key_base64": []byte("a/"), "end_key_base64": []byte("a0"), "listing_started_at": refreshedAt[0], "listing_finished_at": refreshedAt[1]},
	}
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, ext: ext, rows: objects()[:5]}))
	for _, c := range []struct {
		key  string
		want listing.LookupState
	}{
		{"a/b", listing.LookupPresent},
		{"a/not-there", listing.LookupAbsent},
		{"a", listing.LookupPresent},
		{"a-not-there", listing.LookupUnknown},
		{"b-not-there", listing.LookupUnknown},
	} {
		r, err := inv.Lookup(ctx, []byte(c.key))
		if err != nil || r.State != c.want {
			t.Errorf("%q: %+v, %v; want %v", c.key, r, err, c.want)
		}
		if c.want == listing.LookupAbsent {
			proven(t, c.key, r.Evidence, c.key)
		}
	}
}
