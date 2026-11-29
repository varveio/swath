// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"errors"
	"fmt"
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

// TestVersionsEarlyFinalPage: a versions listing on a store that ends a
// listing early after a key-marker inside a folder lists every entry once
// or stops with omitted_keys, never finishes without some. Live on MinIO,
// --all-versions at 64 workers listed 13,600 of 16,000 entries and exited
// 0; the current-object listing of the same keys stops (the end check).
// A short final page can end inside a key's versions: the chain lists that
// key again whole (end_check.relisted_rows) rather than continue after it,
// and some of those listings must come out exact.
func TestVersionsEarlyFinalPage(t *testing.T) {
	defer keyrange.SetRequeueBackoff(time.Millisecond, time.Millisecond)()
	entries := minioGroups()
	exactRelisted := false
	for _, short := range []int{0, 6} {
		for _, page := range []int{1000, 7} {
			for _, workers := range []int{1, 8, 64} {
				f := &earlyFinalVersions{textMarkers{entries: entries, exact: true}, short}
				opt := Options{Bucket: "b", Workers: workers, Client: f}
				opt.Policy.Seed, opt.Policy.PageSize = true, page
				p, err := NewVersions(context.Background(), opt)
				if err != nil {
					t.Fatal(err)
				}
				sink := &versionCollector{}
				_, err = order.Run(context.Background(), p, &lockedVersions{c: sink}, &VersionsSchema, order.Options{Workers: workers, Budget: 1 << 20, Groups: true})
				switch {
				case err != nil && errors.Is(err, source.ErrOmitted):
				case err != nil:
					t.Fatalf("short %d, page %d, workers %d: %v", short, page, workers, err)
				case !slices.Equal(entryIDs(sink.rows), wantIDs(entries)):
					t.Fatalf("short %d, page %d, workers %d: exit 0 with %d of %d entries", short, page, workers, len(sink.rows), len(entries))
				case p.Stats().Counters.Value("end_check.relisted_rows") > 0:
					exactRelisted = true
				}
			}
		}
	}
	if !exactRelisted {
		t.Fatal("no exact listing listed a key again: the short pages did not engage")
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
