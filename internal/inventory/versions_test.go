// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/s3"
	"github.com/varveio/swath/internal/source/s3/client"
)

type versionAPI struct {
	rows    []client.Version
	crashAt int
	// crashAfter, when set, holds the crash until it is closed (or the
	// run's context ends; 20 s fails the run, not crashed).
	crashAfter <-chan struct{}
}

func (p *versionAPI) Route(string) string { return "https://versions.invalid/b" }
func (p *versionAPI) ListObjectsV2(context.Context, *client.ListInput) (*client.Page, error) {
	return &client.Page{Contents: []client.Object{{Key: "a"}, {Key: "b"}, {Key: "c"}, {Key: "d"}}}, nil
}
func (p *versionAPI) ListObjectVersions(ctx context.Context, in *client.VersionsInput) (*client.VersionPage, error) {
	i := sort.Search(len(p.rows), func(i int) bool { return p.rows[i].Key > in.KeyMarker })
	if in.VersionIDMarker != "" {
		n, _ := strconv.Atoi(in.VersionIDMarker)
		i = n + 1
	}
	if p.crashAt > 0 && i >= p.crashAt {
		if p.crashAfter != nil {
			select {
			case <-p.crashAfter:
			case <-ctx.Done():
				return nil, context.Cause(ctx)
			case <-time.After(20 * time.Second):
				return nil, errors.New("the crash's barrier not met after 20 s")
			}
		}
		return nil, faults.ErrCrash
	}
	return versionsPage(p.rows, in.Prefix, i, 2), nil
}

// versionsPage is a page of at most size of rows from index i on, those
// under prefix (the end check lists a page's last key by its prefix),
// truncated when more of them follow, its markers the last entry's.
func versionsPage(rows []client.Version, prefix string, i, size int) *client.VersionPage {
	under := func(v client.Version) bool { return strings.HasPrefix(v.Key, prefix) }
	out := &client.VersionPage{}
	for ; i < len(rows) && len(out.Versions) < size; i++ {
		if under(rows[i]) {
			out.Versions = append(out.Versions, rows[i])
		}
	}
	if slices.ContainsFunc(rows[i:], under) {
		last := out.Versions[len(out.Versions)-1]
		out.IsTruncated, out.NextKeyMarker, out.NextVersionIDMarker = true, last.Key, last.VersionID
	}
	return out
}
func versionFixture(crashAt int) *versionAPI {
	p := &versionAPI{crashAt: crashAt}
	for i, n := range []int{3, 5000, 2, 3} {
		for j := range n {
			p.rows = append(p.rows, client.Version{Object: client.Object{Key: string(rune('a' + i)), Size: int64(j), Mtime: 1}, VersionID: strconv.Itoa(len(p.rows)), IsLatest: j == 0, DeleteMarker: j%7 == 6})
		}
	}
	return p
}
func versionListingConfig(out string, versions, resume bool, api *versionAPI) Config {
	return Config{Source: SourceConfig{URI: "s3://b", Options: &s3.Options{Client: api, AllVersions: versions, Policy: keyrange.Policy{PageSize: 2}}},
		Output: OutputConfig{Dir: out, Resume: resume}, Limits: Limits{Workers: 1, Encoders: 1, PartSize: 64 << 20, PartMaxRows: 2}}
}

// TestVersionsResumeAfterCrashDuringHotGroup: A crash inside a hot key retains only
// complete groups; resume reproduces the clean parts and reports its new rows.
//
// The crash, inside b's listing, waits until part a is recorded and b's
// part has taken rows of b. A crash may lose a part not yet recorded (its
// rows are listed again), and when a worker rather than the drainer lists
// the range, nothing holds the listing until the rows are handed on: without
// the barrier the crash can come first, with nothing recorded, or with
// part a recorded and b's part not yet opened.
func TestVersionsResumeAfterCrashDuringHotGroup(t *testing.T) {
	ref, out := filepath.Join(t.TempDir(), "ref"), filepath.Join(t.TempDir(), "out")
	if _, err := Run(context.Background(), versionListingConfig(ref, true, false, versionFixture(0))); err != nil {
		t.Fatal(err)
	}
	api, inB := versionFixture(4200), make(chan struct{})
	api.crashAfter = inB
	var recorded atomic.Bool
	open := sync.OnceFunc(func() { close(inB) })
	restore := faults.Set(func(p string) error {
		switch {
		case p == "recorded":
			recorded.Store(true) // part a's: records follow the ordinals
		case p == "encoding" && recorded.Load():
			open() // a later part's batch: part a's were all encoded before its record
		}
		return nil
	})
	_, err := Run(context.Background(), versionListingConfig(out, true, false, api))
	restore()
	if !errors.Is(err, faults.ErrCrash) {
		t.Fatalf("did not stop mid-group: %v", err)
	}
	j, err := journal.Read(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(j.Records) != 1 || string(j.Records[0].Part.MaxKey) != "a" {
		t.Fatalf("durable prefix after mid-b crash: %+v", j.Records)
	}
	rep, err := Run(context.Background(), versionListingConfig(out, true, true, versionFixture(0)))
	if err != nil {
		t.Fatal(err)
	}
	checkVersionReport(t, rep, map[string]int64{"rows_retained": 3, "rows_emitted": 5005, "versions": 4291, "delete_markers": 714, "distinct_keys": 3, "live_objects": 3}, "noncurrent")
	m1, m2 := manifestOf(t, ref), manifestOf(t, out)
	if len(m1.Parts) != len(m2.Parts) {
		t.Fatalf("parts %d vs %d", len(m1.Parts), len(m2.Parts))
	}
	for i := range m1.Parts {
		if m1.Parts[i].PartInfo != m2.Parts[i].PartInfo {
			t.Fatalf("part %d differs", i)
		}
	}
}

// TestResumeRefusesVersionModeSwitch: Resume refuses a schema change between current
// objects and all versions in either direction.
func TestResumeRefusesVersionModeSwitch(t *testing.T) {
	for _, versions := range []bool{false, true} {
		t.Run(fmt.Sprint(versions), func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "out")
			var appends atomic.Int64
			restore := faults.Set(func(point string) error {
				if point == "journal-append" && appends.Add(1) == 2 {
					return faults.ErrCrash
				}
				return nil
			})
			_, err := Run(context.Background(), versionListingConfig(out, versions, false, versionFixture(0)))
			restore()
			if !errors.Is(err, faults.ErrCrash) {
				t.Fatalf("did not leave interrupted journal: %v", err)
			}
			_, err = Run(context.Background(), versionListingConfig(out, !versions, true, versionFixture(0)))
			if err == nil || !strings.Contains(err.Error(), "schema") {
				t.Fatalf("mode switch not refused by schema identity: %v", err)
			}
		})
	}
}
