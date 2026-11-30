// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/s3/client"
)

// earlyFinalVersions is MinIO's ListObjectVersions as measured on
// 2026-11-29 (the image bench/minio.sh pins): a key-marker that is a folder
// name F/, with more than max-keys keys beginning with F followed by a byte
// below '/', answers a page marked final while keys follow (unless the
// prefix is in F/, which MinIO answers whole, as the ladder found), as its
// ListObjectsV2 does with start-after: empty, or with short the first
// entries of the right answer (a short final page, which may end inside a
// key's versions). Any other request lists as S3 does, with exact markers.
type earlyFinalVersions struct {
	textMarkers
	short int
}

func (f *earlyFinalVersions) ListObjectVersions(ctx context.Context, in *client.VersionsInput) (*client.VersionPage, error) {
	out, err := f.textMarkers.ListObjectVersions(ctx, in)
	k := in.KeyMarker
	if err != nil || in.VersionIDMarker != "" || !strings.HasSuffix(k, "/") || strings.HasPrefix(in.Prefix, k) {
		return out, err
	}
	below := 0
	for _, e := range f.entries {
		if strings.HasPrefix(e.Key, k[:len(k)-1]) && len(e.Key) >= len(k) && e.Key[len(k)-1] < '/' {
			below++
		}
	}
	if max := int(in.MaxKeys); below > max || max == 0 && below > 1000 {
		out.Versions = out.Versions[:min(f.short, len(out.Versions))]
		out.IsTruncated, out.NextKeyMarker, out.NextVersionIDMarker = false, "", ""
	}
	return out, nil
}

// minioGroups is the live bucket: 8 groups of 1,500 keys under g0-x/, 300
// under g0/ and 200 under g0.y/, one version each, with versions of three
// entries (one of them a delete marker) at every tenth key under g0/, from
// the sixth: a short final page of six entries ends inside its versions.
func minioGroups() []client.Version {
	var e []client.Version
	for g := range 8 {
		for i := range 1500 {
			e = append(e, ver(fmt.Sprintf("g%d-x/%04d", g, i), "v1", true, false))
		}
		for i := range 300 {
			k := fmt.Sprintf("g%d/%04d", g, i)
			e = append(e, ver(k, "v3", true, false))
			if i%10 == 5 {
				e = append(e, ver(k, "v2", false, true), ver(k, "v1", false, false))
			}
		}
		for i := range 200 {
			e = append(e, ver(fmt.Sprintf("g%d.y/%04d", g, i), "v1", true, false))
		}
	}
	slices.SortStableFunc(e, func(a, b client.Version) int { return strings.Compare(a.Key, b.Key) })
	return e
}

// earlyFinalOmission is the stop the end check makes of earlyFinalVersions'
// empty final pages: the claim after a folder name, a witness past it, and
// the service still omitting it when asked again.
var earlyFinalOmission = regexp.MustCompile(`the service ended the listing after "g\d/" \(prefix "", start-after "g\d/", max-keys \d+\), ` +
	`but the (key|folder) "[^"]+" after it exists, and 3 requests asked again ended the listing before it too: the service omitted keys`)

// listEarlyFinal lists the model with short entries on its early final
// pages, from after the key after ("" for the whole bucket).
func listEarlyFinal(t *testing.T, entries []client.Version, short, page, workers int, sequential bool, after string) ([]VersionRow, *VersionsProvider, error) {
	t.Helper()
	f := &earlyFinalVersions{textMarkers{entries: entries, exact: true}, short}
	opt := Options{Bucket: "b", Workers: workers, Client: f}
	opt.Policy.Seed, opt.Policy.PageSize, opt.Policy.Sequential = !sequential, page, sequential
	p, err := NewVersions(context.Background(), opt)
	if err != nil {
		t.Fatal(err)
	}
	if after != "" {
		if err := p.Restart(after); err != nil {
			t.Fatal(err)
		}
	}
	sink := &versionCollector{}
	_, err = order.Run(context.Background(), p, &lockedVersions{c: sink}, &VersionsSchema, order.Options{Workers: workers, Budget: 1 << 20, Groups: true})
	return sink.rows, p, err
}

// TestVersionsEarlyFinalPage: a versions listing on a store that ends a
// listing early after a key-marker inside a folder lists every entry once
// or stops with omitted_keys, never finishes without some. Live on MinIO,
// --all-versions at 64 workers listed 13,600 of 16,000 entries and exited
// 0; the current-object listing of the same keys stops (the end check).
// Empty early pages stop the run where a range starts after a folder name
// (or list exactly where none does); short ones, which end inside a key's
// versions, list exactly, the cut key listed again whole
// (end_check.relisted_rows).
func TestVersionsEarlyFinalPage(t *testing.T) {
	defer keyrange.SetRequeueBackoff(time.Millisecond, time.Millisecond)()
	entries := minioGroups()
	stopped, relisted := false, false
	for _, short := range []int{0, 6} {
		for _, page := range []int{1000, 7} {
			for _, workers := range []int{1, 8, 64} {
				what := fmt.Sprintf("short %d, page %d, workers %d", short, page, workers)
				rows, p, err := listEarlyFinal(t, entries, short, page, workers, false, "")
				switch {
				case err != nil && short == 0 && errors.Is(err, source.ErrOmitted) && !errors.Is(err, source.ErrProtocol) && earlyFinalOmission.MatchString(err.Error()):
					stopped = true
				case err != nil:
					t.Fatalf("%s: %v", what, err)
				case !slices.Equal(entryIDs(rows), wantIDs(entries)):
					t.Fatalf("%s: exit 0 with %d of %d entries", what, len(rows), len(entries))
				default:
					relisted = relisted || short > 0 && p.Stats().Counters.Value("end_check.relisted_rows") > 0
				}
			}
		}
	}
	if !stopped || !relisted {
		t.Fatalf("stopped %v, relisted %v: the early final pages did not engage", stopped, relisted)
	}
}

// TestVersionsEarlyFinalResume: a resumed versions listing whose first
// key-marker is answered early is never taken as complete: by key ranges
// it lists the rest exactly or stops, and the sequential chain, which
// emits its pages whole, stops with omitted_keys.
func TestVersionsEarlyFinalResume(t *testing.T) {
	defer keyrange.SetRequeueBackoff(time.Millisecond, time.Millisecond)()
	entries := minioGroups()
	const after = "g3/"
	var want []client.Version
	for _, e := range entries {
		if e.Key > after {
			want = append(want, e)
		}
	}
	for _, short := range []int{0, 6} {
		rows, _, err := listEarlyFinal(t, entries, short, 1000, 1, true, after)
		if !errors.Is(err, source.ErrOmitted) {
			t.Fatalf("sequential, short %d: %d of %d entries, err %v: want omitted_keys", short, len(rows), len(want), err)
		}
		for _, workers := range []int{1, 8} {
			rows, _, err := listEarlyFinal(t, entries, short, 7, workers, false, after)
			if err != nil && !errors.Is(err, source.ErrOmitted) || err == nil && !slices.Equal(entryIDs(rows), wantIDs(want)) {
				t.Fatalf("ranges, short %d, workers %d: %d of %d entries, err %v", short, workers, len(rows), len(want), err)
			}
		}
	}
}

// lastKeyVersions is 1,500 keys z-x/NNNN, then z/a with three entries (a
// version, then two delete markers, which have version ids too), the
// last key: a listing resumed after the folder name z/ starts with z/a,
// which earlyFinalVersions answers early and short, while nothing follows
// z/a to contradict it.
func lastKeyVersions() (entries, after []client.Version) {
	for i := range 1500 {
		entries = append(entries, ver(fmt.Sprintf("z-x/%04d", i), "v1", true, false))
	}
	entries = append(entries, ver("z/a", "v3", true, false), ver("z/a", "v2", false, true), ver("z/a", "v1", false, true))
	slices.SortStableFunc(entries, func(a, b client.Version) int { return strings.Compare(a.Key, b.Key) })
	for _, e := range entries {
		if e.Key > "z/" {
			after = append(after, e)
		}
	}
	return entries, after
}

// TestVersionsLastKeyCut: resumed after z/, earlyFinalVersions answers
// with the first one or two of z/a's three entries, final, every time it
// is asked after z/. Nothing follows z/a, so no key contradicts the page,
// and the run exited 0 without z/a's other entries, by key ranges (the
// seed's first page, then the ranges) and by the resumed sequential chain.
// Now z/a's entries are confirmed by its own prefix, which the store
// answers whole: the run stops with omitted_keys, never exits 0 short.
func TestVersionsLastKeyCut(t *testing.T) {
	defer keyrange.SetRequeueBackoff(time.Millisecond, time.Millisecond)()
	entries, want := lastKeyVersions()
	for _, short := range []int{1, 2} {
		for _, workers := range []int{0, 1, 8} {
			rows, p, err := listEarlyFinal(t, entries, short, 1000, max(workers, 1), workers == 0, "z/")
			cut := p.Stats().Counters.Value("end_check.groups_cut")
			if err == nil && !slices.Equal(entryIDs(rows), wantIDs(want)) || err != nil && (!errors.Is(err, source.ErrOmitted) ||
				errors.Is(err, source.ErrProtocol)) || cut == 0 {
				t.Errorf("short %d, workers %d: err %v, %d of %d entries %q, groups cut %d: want them all or omitted_keys", short, workers,
					err, len(rows), len(want), entryIDs(rows), cut)
			}
		}
	}
}

// TestVersionsLastKeyWhole: on a store that lists versions as S3 does, the
// same listing resumed after z/ is exact, its last key's entries confirmed
// at one request a claim.
func TestVersionsLastKeyWhole(t *testing.T) {
	entries, want := lastKeyVersions()
	for _, workers := range []int{0, 1, 8} {
		opt := Options{Bucket: "b", Workers: max(workers, 1), Client: &textMarkers{entries: entries, exact: true}}
		opt.Policy.Seed, opt.Policy.Sequential = workers > 0, workers == 0
		p, err := NewVersions(context.Background(), opt)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Restart("z/"); err != nil {
			t.Fatal(err)
		}
		sink := &versionCollector{}
		_, err = order.Run(context.Background(), p, &lockedVersions{c: sink}, &VersionsSchema, order.Options{Workers: max(workers, 1), Budget: 1 << 20, Groups: true})
		c := p.Stats().Counters
		checks, requests := c.Value("end_check.group_checks"), c.Value("end_check.group_requests")
		if err != nil || !slices.Equal(entryIDs(sink.rows), wantIDs(want)) || checks == 0 || requests != checks || c.Value("end_check.groups_cut") != 0 {
			t.Errorf("workers %d: err %v, %d of %d entries, group checks %d, requests %d: want them all, one request a check", workers, err,
				len(sink.rows), len(want), checks, requests)
		}
	}
}

// TestVersionsUnsafeTerminalKey: on a store that lists versions as S3 does,
// a listing whose last key holds a control character, with versions across
// pages, lists exactly: the end check's ladder starts below that key (S3
// refuses the character in a bound) and drops its versions, which repeat
// the key.
func TestVersionsUnsafeTerminalKey(t *testing.T) {
	var entries []client.Version
	for i := range 300 {
		entries = append(entries, ver(fmt.Sprintf("p/a%04d", i), "v1", true, false))
	}
	for _, id := range []string{"v4", "v3", "v2", "v1"} {
		entries = append(entries, ver("p/x\x01", id, id == "v4", false))
	}
	for _, page := range []int{1, 2, 1000} {
		for _, workers := range []int{1, 8} {
			opt := Options{Bucket: "b", Workers: workers, Client: &textMarkers{entries: entries, exact: true}}
			opt.Policy.Seed, opt.Policy.PageSize = true, page
			p, err := NewVersions(context.Background(), opt)
			if err != nil {
				t.Fatal(err)
			}
			sink := &versionCollector{}
			_, err = order.Run(context.Background(), p, &lockedVersions{c: sink}, &VersionsSchema, order.Options{Workers: workers, Budget: 1 << 20, Groups: true})
			if err != nil || !slices.Equal(entryIDs(sink.rows), wantIDs(entries)) {
				t.Fatalf("page %d, workers %d: %d of %d entries, err %v", page, workers, len(sink.rows), len(entries), err)
			}
		}
	}
}
