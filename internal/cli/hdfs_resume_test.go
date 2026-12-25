// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/hdfs/hdfstest"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/objfile/gcs"
	"github.com/varveio/swath/objfile/gcs/gcsfake"
	"github.com/varveio/swath/reader"
)

// hdfsResumeNamespace has a tree in which every fourth directory refuses
// its listing while refuse is set.
func hdfsResumeNamespace(refuse *atomic.Bool) *hdfstest.Namespace {
	ns := hdfstest.New()
	ns.Limit = 3
	for i := range 12 {
		dir := fmt.Sprintf("/d%02d", i)
		ns.Add(dir+"/", dir+"/sub/", dir+"/sub/x", dir+"/sub/y", dir+"/f", dir+"-", dir+"/u/")
	}
	ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool {
		var i int
		if n, _ := fmt.Sscanf(r.Path, "/d%d", &i); !refuse.Load() || n != 1 || i%4 != 3 || strings.Count(r.Path, "/") != 1 {
			return false
		}
		hdfstest.Exception(w, http.StatusForbidden, "AccessControlException", "")
		return true
	}
	return ns
}

func hdfsCoverage(t *testing.T, dir string) *reader.Coverage {
	t.Helper()
	d, err := reader.OpenDir(t.Context(), dir, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	return d.Metadata().Coverage
}

func unreadKeys(us []reader.Unread) []string {
	var keys []string
	for _, u := range us {
		keys = append(keys, string(u.Key))
	}
	return keys
}

// TestHDFSDatasetResumes: a dataset run stopped once its nth part is
// recorded, for every n, the last included, is continued by a resume to the
// dataset of an uninterrupted run: every part byte for byte, and the
// directories that refused in the manifest, those the first attempt met
// included. Where they no longer refuse, the resume lists the ones after
// the last published key, and still reports those before it, which it does
// not visit: the dataset lacks what is below them.
func TestHDFSDatasetResumes(t *testing.T) {
	t.Setenv(hdfs.TokenEnv, "")
	t.Setenv(hdfs.UserEnv, "alice")
	var refuse atomic.Bool
	url := hdfsResumeNamespace(&refuse).NameNode(t, 0).URL
	config := func(out string, resume bool) inventory.Config {
		cfg := treeResumeConfig("", out, resume)
		cfg.Source = inventory.SourceConfig{URI: "hdfs://ns1", Options: &hdfs.Options{NameNodes: []string{url}}}
		cfg.Limits.PartMaxRows = 4
		cfg.Filter = &filter.Spec{Exclude: []string{"d05/sub/**"}}
		return cfg
	}
	// run stops the run once its nth part is recorded (0: never).
	run := func(out string, resume bool, nth int64) (inventory.Report, int64, error) {
		var seen atomic.Int64
		defer faults.Set(func(p string) error {
			if p == "recorded" && seen.Add(1) == nth {
				return faults.ErrCrash
			}
			return nil
		})()
		rep, err := inventory.Run(t.Context(), config(out, resume))
		return rep, seen.Load(), err
	}
	refuse.Store(true)
	ref := filepath.Join(t.TempDir(), "ref")
	rep, parts, err := run(ref, false, 0)
	if err != nil || parts < 8 || rep.Outcome.Complete || rep.Outcome.Unreadables() != 3 {
		t.Fatalf("%d parts, %+v, %v", parts, rep.Outcome, err)
	}
	refKeys, refused := datasetKeys(t, ref), []string{"d03/", "d07/", "d11/"}
	want := hdfsCoverage(t, ref)
	if !slices.Equal(unreadKeys(want.Unread), refused) {
		t.Fatalf("unread %q", unreadKeys(want.Unread))
	}
	refuse.Store(false)
	opened := filepath.Join(t.TempDir(), "open")
	if _, _, err := run(opened, false, 0); err != nil {
		t.Fatal(err)
	}
	openKeys := datasetKeys(t, opened)

	for nth := int64(1); nth <= parts; nth++ {
		for _, still := range []bool{true, false} {
			what := fmt.Sprintf("stopped after part %d of %d, still refused %t", nth, parts, still)
			out := filepath.Join(t.TempDir(), "ds")
			refuse.Store(true)
			if _, _, err := run(out, false, nth); !errors.Is(err, faults.ErrCrash) {
				t.Fatalf("%s: %v", what, err)
			}
			refuse.Store(still)
			rep, _, err := run(out, true, 0)
			if err != nil {
				t.Fatalf("%s: %v", what, err)
			}
			cov, got := hdfsCoverage(t, out), datasetKeys(t, out)
			if still {
				sameParts(t, ref, out)
				cov.ListingStartedAt, cov.ListingFinishedAt = want.ListingStartedAt, want.ListingFinishedAt
				if !reflect.DeepEqual(cov, want) {
					t.Errorf("%s: coverage %+v, want %+v", what, cov, want)
				}
				continue
			}
			kept := int(rep.Output.RowsRetained)
			last := refKeys[kept-1]
			var unread []string
			for _, k := range refused {
				if k < last || nth == parts {
					unread = append(unread, k)
				}
			}
			rest := slices.DeleteFunc(slices.Clone(openKeys), func(k string) bool { return k <= last })
			if nth == parts {
				rest = nil
			}
			if !slices.Equal(got, append(slices.Clone(refKeys[:kept]), rest...)) {
				t.Errorf("%s: %q", what, got)
			}
			if n := int64(len(unread)); !slices.Equal(unreadKeys(cov.Unread), unread) || *cov.Unreadable != n || *cov.Complete != (n == 0) || cov.UnreadTruncated ||
				rep.Outcome.Unreadables() != n || rep.Outcome.Complete != (n == 0) {
				t.Errorf("%s: after %q: coverage %+v (unread %q), want %q; outcome %+v", what, last, cov, unreadKeys(cov.Unread), unread, rep.Outcome)
			}
		}
	}

	// Stopped after every part, one an attempt.
	refuse.Store(true)
	out := filepath.Join(t.TempDir(), "ds")
	_, _, err = run(out, false, 1)
	for errors.Is(err, faults.ErrCrash) {
		_, _, err = run(out, true, 1)
	}
	if err != nil {
		t.Fatal(err)
	}
	sameParts(t, ref, out)
	if got := hdfsCoverage(t, out); !reflect.DeepEqual(got.Unread, want.Unread) || *got.Unreadable != 3 || *got.Complete {
		t.Errorf("an attempt a part: coverage %+v", got)
	}
}

// TestHDFSBucketDatasetResumes: a run writing to a bucket, stopped and then
// resumed once nothing refuses any more, commits a manifest and a report
// that agree on what is missing. A directory before the last recorded part
// is journaled with it, as in a local run, and still named. A listing of no
// row has no part to journal one with: the manifest its first attempt saved
// is the one committed.
func TestHDFSBucketDatasetResumes(t *testing.T) {
	t.Setenv(hdfs.TokenEnv, "")
	t.Setenv(hdfs.UserEnv, "alice")
	for _, tc := range []struct {
		name, stop string
		nth        int64
		filter     *filter.Spec
		unread     []string
	}{
		{"parts recorded", "recorded", 8, nil, []string{"d03/"}},
		{"no row, the manifest saved", "candidate-saved", 1, &filter.Spec{Include: []string{"none"}}, []string{"d03/", "d07/", "d11/"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var refuse atomic.Bool
			refuse.Store(true)
			url, bucket := hdfsResumeNamespace(&refuse).NameNode(t, 0).URL, gcsfake.New("dst")
			srv := httptest.NewServer(bucket)
			defer srv.Close()
			const loc = "gs://dst/inv"
			work := filepath.Join(t.TempDir(), "work")
			run := func(resume bool) (inventory.Report, error) {
				var seen atomic.Int64
				defer faults.Set(func(p string) error {
					if !resume && p == tc.stop && seen.Add(1) == tc.nth {
						return faults.ErrCrash
					}
					return nil
				})()
				cfg := treeResumeConfig("", work, resume)
				cfg.Source = inventory.SourceConfig{URI: "hdfs://ns1", Options: &hdfs.Options{NameNodes: []string{url}}}
				cfg.Limits.PartMaxRows, cfg.Filter = 4, tc.filter
				cfg.Output.Remote = &inventory.RemoteOutput{Location: loc, ChunkSize: 256 << 10,
					Open: func(ctx context.Context, stats *dataset.UploadStats) (*dataset.Remote, func() error, error) {
						c, err := gcs.NewClient(gcs.ClientOptions{Endpoint: srv.URL + "/storage/v1/"})
						if err != nil {
							return nil, nil, err
						}
						l, err := objfile.ParseLocation(loc)
						if err != nil {
							return nil, nil, err
						}
						w := gcs.NewWriter(c, "dst", gcs.WriteOptions{ChunkSize: 256 << 10, Retried: stats.Retried})
						return &dataset.Remote{Location: l, Opener: objfile.Root(gcs.New(c, "dst"), l.Prefix), Writer: objfile.RootWriter(w, l.Prefix)}, c.Close, nil
					}}
				return inventory.Run(t.Context(), cfg)
			}
			if _, err := run(false); !errors.Is(err, faults.ErrCrash) {
				t.Fatal(err)
			}
			refuse.Store(false)
			rep, err := run(true)
			if err != nil {
				t.Fatal(err)
			}
			o, _ := bucket.Get("inv/" + dataset.ManifestName)
			var m dataset.Manifest
			if err := json.Unmarshal(o.Data, &m); err != nil {
				t.Fatal(err)
			}
			if got := unreadKeys(m.Coverage.Unread); !slices.Equal(got, tc.unread) || m.Coverage.Unreadable != int64(len(tc.unread)) || m.Coverage.Complete {
				t.Errorf("unread %q, coverage %+v", got, m.Coverage)
			}
			o, _ = bucket.Get("inv/" + dataset.ReportName)
			var stored inventory.Report
			if err := json.Unmarshal(o.Data, &stored); err != nil {
				t.Fatal(err)
			}
			for what, out := range map[string]inventory.Outcome{"returned": rep.Outcome, "stored": stored.Outcome} {
				if out.Complete != m.Coverage.Complete || out.Unreadables() != m.Coverage.Unreadable || out.StopReason != m.Coverage.StopReason {
					t.Errorf("the report %s has %+v, the manifest %+v", what, out, m.Coverage)
				}
			}
		})
	}
}
