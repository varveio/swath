// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/objfile/s3/s3fake"
)

// TestManifestKey: an s3:// SOURCE's key names the manifest as given: a
// .json itself, else the manifest.json under it, a "//" in it kept.
func TestManifestKey(t *testing.T) {
	for in, want := range map[string]string{
		"":                         "manifest.json",
		"daily/reports":            "daily/reports/manifest.json",
		"daily/reports/":           "daily/reports/manifest.json",
		"daily//reports/":          "daily//reports/manifest.json",
		"daily//reports":           "daily//reports/manifest.json",
		"daily/reports/other.json": "daily/reports/other.json",
	} {
		if got := manifestKey(in); got != want {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
	}
}

// TestLocalManifestLimit: a local manifest over importer.MaxManifestBytes is
// refused as a remote one is, before it is parsed.
func TestLocalManifestLimit(t *testing.T) {
	p := filepath.Join(t.TempDir(), "manifest.json")
	if err := os.WriteFile(p, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(p, importer.MaxManifestBytes+1); err != nil { // sparse
		t.Fatal(err)
	}
	if _, err := load(context.Background(), p, "", nil); !errors.Is(err, objfile.ErrTooLarge) {
		t.Fatalf("%v; want objfile.ErrTooLarge", err)
	}
}

// TestRedacted: credentials in SOURCE or OUT reach neither the error nor
// the report.
func TestRedacted(t *testing.T) {
	local := writeInventory(t, t.TempDir(), currentCols, []string{cur("a", 1)})
	for _, o := range []Options{
		{Source: "s3://user:secret@bucket/manifest.json", Common: importer.Common{Destination: importer.Destination{Out: filepath.Join(t.TempDir(), "out")}}},
		{Source: "s3://user:secret@bucket/daily/", Common: importer.Common{Destination: importer.Destination{Out: filepath.Join(t.TempDir(), "out")}}},
		{Source: local, Common: importer.Common{Destination: importer.Destination{Out: "az://acct/c/out?sv=1&sig=secret", Remote: &inventory.RemoteOutput{Location: "az://acct/c/out?sv=1&sig=secret"}}}},
		{Source: local, Common: importer.Common{Destination: importer.Destination{Out: "s3://user:secret@out/ds", Remote: &inventory.RemoteOutput{Location: "s3://user:secret@out/ds"}}}},
	} {
		o.Common = importertest.Completed(t, o.Common)
		rep, err := Run(context.Background(), o)
		if err == nil {
			t.Fatalf("%+v: no error", o)
		}
		b, jerr := json.Marshal(rep)
		if jerr != nil {
			t.Fatal(jerr)
		}
		if strings.Contains(err.Error(), "secret") || strings.Contains(string(b), "secret") {
			t.Errorf("a credential is shown:\nerror: %v\nreport: %s", err, b)
		}
		if rep.Source == "" || rep.Output == "" {
			t.Errorf("the report names no source or output: %s", b)
		}
	}
}

// remoteImport is an import of a local inventory into s3://out/ds at a
// fake bucket served by h (which hands what it does not answer to dst).
func remoteImport(t *testing.T, h http.Handler) (*Report, error) {
	t.Helper()
	return remoteRun(context.Background(), t, h, func(*Options) {})
}

// remoteRun is remoteImport's import, run with ctx, its options changed
// by edit.
func remoteRun(ctx context.Context, t *testing.T, h http.Handler, edit func(*Options)) (*Report, error) {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "none"))
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	src := writeInventory(t, t.TempDir(), currentCols, []string{cur("a", 1), cur("b", 2)}, []string{cur("c", 3)})
	o := Options{Source: src, Common: importer.Common{Workers: 2, PartSize: 1,
		Destination: importer.Destination{Out: "s3://out/ds", Remote: &inventory.RemoteOutput{Location: "s3://out/ds", Endpoint: srv.URL, Region: "us-east-1"}}}}
	edit(&o)
	o.Common = importertest.Completed(t, o.Common)
	return Run(ctx, o)
}

// isPart reports whether r uploads a part.
func isPart(r *http.Request) bool {
	return r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/out/ds/"+dataset.DataDir+"/")
}

// within runs f and fails the test when it has not returned in a minute:
// f is held at a point only the behavior under test releases.
func within(t *testing.T, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(time.Minute):
		t.Fatal("still held after a minute")
	}
}

// TestUploadFailureCancels: a part's upload that fails cancels the others
// in flight, and its error is the import's. The failing upload answers
// once a second one is in flight, which is held until it is cancelled.
func TestUploadFailureCancels(t *testing.T) {
	dst := s3fake.New("out")
	second := make(chan struct{})
	cancelled := make(chan struct{}) // the held upload's request ended
	release := make(chan struct{})   // closed when the test ends: nothing is held past it
	defer close(release)
	var parts atomic.Int32
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isPart(r) {
			switch parts.Add(1) {
			case 1:
				select {
				case <-second:
				case <-release:
				}
				w.WriteHeader(http.StatusForbidden)
				return
			case 2:
				// Read whole, so the server watches the connection and
				// ends the request's context when the client goes.
				_, _ = io.Copy(io.Discard, r.Body)
				close(second)
				select {
				case <-r.Context().Done():
					close(cancelled)
				case <-release:
				}
				return
			}
		}
		dst.ServeHTTP(w, r)
	})
	var err error
	within(t, func() { _, err = remoteImport(t, h) })
	if err == nil || errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "StatusCode: 403") {
		t.Fatalf("%v; want the 403", err)
	}
	// The import returned: the held upload's request ended, which only
	// its cancellation does. The server sees it a moment later.
	within(t, func() { <-cancelled })
}

// TestCleanupBounded: the cleanup of a cancelled import's parts is
// bounded by the destination's FinalizeTimeout. The import is cancelled
// as its second part uploads, the first created; every request after
// that is held until its context ends.
func TestCleanupBounded(t *testing.T) {
	dst := s3fake.New("out")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	release := make(chan struct{})
	defer close(release)
	var parts, held atomic.Int32
	var stopped atomic.Bool
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isPart(r) && parts.Add(1) == 2 {
			cancel()
			stopped.Store(true)
		}
		if stopped.Load() {
			held.Add(1)
			select {
			case <-r.Context().Done():
			case <-release:
			}
			return
		}
		dst.ServeHTTP(w, r)
	})
	var rep *Report
	var err error
	within(t, func() {
		rep, err = remoteRun(ctx, t, h, func(o *Options) { o.Workers, o.Remote.FinalizeTimeout = 1, 100*time.Millisecond })
	})
	if !errors.Is(err, context.Canceled) || held.Load() < 2 {
		t.Fatalf("%v, %d requests held; want context.Canceled, the upload and the cleanup held", err, held.Load())
	}
	var left int
	for _, n := range dst.Names() {
		if strings.HasPrefix(n, "ds/"+dataset.DataDir+"/") {
			left++
		}
	}
	if left != 1 {
		t.Fatalf("%d parts left (%q); want the first, its delete held", left, dst.Names())
	}
	if rep.OrphansLeft != 1 || rep.OrphansUnproven != 1 {
		t.Errorf("%d uploads left, %d unproven; want the first and the second", rep.OrphansLeft, rep.OrphansUnproven)
	}
}

// TestUploadedAsEncoded: parts go to the bucket as they are encoded, none
// through the scratch directory; those of files found to overlap once they
// are uploaded, which are then merged, are deleted; and the cut file is a
// local import's.
func TestUploadedAsEncoded(t *testing.T) {
	src := writeInventory(t, t.TempDir(), currentCols, []string{cur("a", 1), cur("c", 2)}, []string{cur("b", 3)}, []string{cur("z", 4)})
	dst, s3, scratch := s3fake.New("out"), s3fake.New("out"), t.TempDir()
	var uploads atomic.Int32
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isPart(r) {
			uploads.Add(1)
			_ = filepath.WalkDir(scratch, func(path string, _ os.DirEntry, err error) error {
				if filepath.Ext(path) == ".parquet" {
					t.Errorf("%s: a part on disk", path)
				}
				return err
			})
		}
		dst.ServeHTTP(w, r)
	})
	rep, err := remoteRun(t.Context(), t, h, func(o *Options) { o.Source, o.Scratch = src, scratch })
	if err != nil {
		t.Fatal(err)
	}
	if rep.Stream == nil || rep.Stream.Clusters != 1 || rep.Cuts != "written" {
		t.Errorf("%+v, cuts %s; want one group merged", rep.Stream, rep.Cuts)
	}
	manifest, _ := dst.Get("ds/" + dataset.ManifestName)
	want := dataset.ManifestParts(manifest.Data)
	var got int
	for _, n := range dst.Names() {
		if name := strings.TrimPrefix(n, "ds/"); strings.HasPrefix(name, dataset.DataDir+"/") {
			got++
			if !want[name] {
				t.Errorf("%s is left, not the dataset's", name)
			}
		}
	}
	if got != rep.Parts || int(uploads.Load()) <= got {
		t.Errorf("%d parts of %d in the bucket, %d uploaded; want more uploaded", got, rep.Parts, uploads.Load())
	}
	if rep, err = remoteRun(t.Context(), t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		s3.ServeHTTP(w, r)
	}), func(o *Options) { o.Source = src }); err != nil || rep.OrphansLeft != 3 {
		t.Errorf("%v, %d uploads left, their deletion refused; want 3", err, rep.OrphansLeft)
	}
	local := filepath.Join(t.TempDir(), "out")
	if _, err := Run(t.Context(), Options{Source: src, Common: importertest.Completed(t, importer.Common{Workers: 2, PartSize: 1, Destination: importer.Destination{Out: local}})}); err != nil {
		t.Fatal(err)
	}
	cuts, err := os.ReadFile(filepath.Join(local, dataset.CutsName))
	if b, ok := dst.Get("ds/" + dataset.CutsName); err != nil || !ok || string(b.Data) != string(cuts) {
		t.Errorf("cuts %q, a local import's %q, %v", b.Data, cuts, err)
	}
}

// TestUploadsRecordUnreadable: an import that cannot read its record of the
// uploads says that it does not know what it left. The record is damaged as
// the manifest is created.
func TestUploadsRecordUnreadable(t *testing.T) {
	dst, scratch := s3fake.New("out"), t.TempDir()
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.Path == "/out/ds/"+dataset.ManifestName {
			records, _ := filepath.Glob(filepath.Join(scratch, "*", "remote", dataset.AllocatedRel))
			if len(records) != 1 {
				t.Errorf("records of the uploads: %q; want one", records)
			}
			for _, p := range records {
				if err := os.WriteFile(p, []byte("damaged\n"), 0o644); err != nil {
					t.Error(err)
				}
			}
		}
		dst.ServeHTTP(w, r)
	})
	rep, err := remoteRun(t.Context(), t, h, func(o *Options) { o.Scratch = scratch })
	if err != nil {
		t.Fatal(err)
	}
	if rep.OrphansLeft != -1 || rep.OrphansUnproven != -1 {
		t.Errorf("%d uploads left, %d unproven; want -1, not known", rep.OrphansLeft, rep.OrphansUnproven)
	}
}

// TestLostRace: when another run's manifest lands first, this run's parts
// are deleted, but for any the winner's manifest names; the winner's parts
// stay. The winner, another import's dataset made to name one of this
// run's parts too, is created as this run's manifest creation arrives.
func TestLostRace(t *testing.T) {
	other := s3fake.New("out")
	if _, err := remoteImport(t, other); err != nil {
		t.Fatal(err)
	}
	m, _ := other.Get("ds/" + dataset.ManifestName)
	var theirs []string
	for _, n := range other.Names() {
		if strings.HasPrefix(n, "ds/"+dataset.DataDir+"/") {
			theirs = append(theirs, n)
		}
	}
	dst := s3fake.New("out")
	var winner []byte
	var ours []string // this run's parts at the race
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && r.URL.Path == "/out/ds/"+dataset.ManifestName && winner == nil {
			for _, n := range dst.Names() {
				ours = append(ours, strings.TrimPrefix(n, "ds/"))
			}
			if len(ours) < 2 {
				t.Errorf("%d parts uploaded; the race needs two", len(ours))
			}
			for _, n := range theirs {
				o, _ := other.Get(n)
				dst.Put(n, o.Data)
			}
			winner = []byte(strings.Replace(string(m.Data), `"`+strings.TrimPrefix(theirs[0], "ds/")+`"`, `"`+ours[0]+`"`, 1))
			if keep := dataset.ManifestParts(winner); !keep[ours[0]] {
				t.Errorf("the winner's manifest does not name %s: %v", ours[0], keep)
			}
			dst.Put("ds/"+dataset.ManifestName, winner)
		}
		dst.ServeHTTP(w, r)
	})
	_, err := remoteImport(t, h)
	if !errors.Is(err, dataset.ErrLostRace) {
		t.Fatalf("%v; want dataset.ErrLostRace", err)
	}
	want := append([]string{"ds/" + ours[0], "ds/" + dataset.ManifestName}, theirs...)
	slices.Sort(want)
	if got := dst.Names(); !slices.Equal(got, want) {
		t.Fatalf("left %q, want %q: this run's other parts deleted, the winner's manifest and parts kept", got, want)
	}
	if m, _ := dst.Get("ds/" + dataset.ManifestName); string(m.Data) != string(winner) {
		t.Fatalf("the winner's manifest was replaced: %s", m.Data)
	}
}

// TestCommitUnresolved: a manifest creation neither confirmed nor refuted
// (it fails, and so does its read-back) may still stand: no part of the
// run is deleted.
func TestCommitUnresolved(t *testing.T) {
	dst := s3fake.New("out")
	manifest := "ds/" + dataset.ManifestName
	var creating atomic.Bool
	dst.SetFault(func(op, name string, after bool) int {
		switch {
		case name != manifest:
		case op == s3fake.OpCreate:
			creating.Store(true)
			return http.StatusInternalServerError
		case creating.Load(): // the read-back
			return http.StatusForbidden
		}
		return 0
	})
	_, err := remoteImport(t, dst)
	if !errors.Is(err, dataset.ErrCommitUnresolved) {
		t.Fatalf("%v; want dataset.ErrCommitUnresolved", err)
	}
	var parts int
	for _, n := range dst.Names() {
		if strings.HasPrefix(n, "ds/"+dataset.DataDir+"/") {
			parts++
		}
	}
	if parts < 2 {
		t.Fatalf("%d parts left of the run (%q): an unresolved commit's parts were deleted", parts, dst.Names())
	}
}

// TestCommitTimeout: the manifest's creation is bounded by the
// destination's CommitTimeout. The creation and its read-back are held
// until their requests end, which only the bound does; the commit is then
// unresolved and its parts stay.
func TestCommitTimeout(t *testing.T) {
	dst := s3fake.New("out")
	release := make(chan struct{})
	defer close(release)
	var uploaded atomic.Bool
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isPart(r) {
			uploaded.Store(true)
		}
		if r.URL.Path == "/out/ds/"+dataset.ManifestName && uploaded.Load() { // not the check for a dataset there before
			select {
			case <-r.Context().Done():
			case <-release:
			}
			return
		}
		dst.ServeHTTP(w, r)
	})
	var err error
	within(t, func() {
		_, err = remoteRun(context.Background(), t, h, func(o *Options) { o.Remote.CommitTimeout = 100 * time.Millisecond })
	})
	if !errors.Is(err, dataset.ErrCommitUnresolved) {
		t.Fatalf("%v; want dataset.ErrCommitUnresolved", err)
	}
}

// TestCancelledNotCommitted: an import cancelled before its commit
// commits nothing, even with nothing to convert (an empty bucket's
// report): a dataset it was to replace stays, and a fresh output gets no
// manifest.
func TestCancelledNotCommitted(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out")
	if _, _, err := importInto(t, writeInventory(t, t.TempDir(), currentCols, []string{cur("old", 1)}), Options{Common: importer.Common{Destination: importer.Destination{Out: out}}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	empty := writeInventory(t, t.TempDir(), currentCols)
	fresh := filepath.Join(t.TempDir(), "fresh")
	for _, d := range []importer.Destination{{Out: out, Overwrite: true}, {Out: fresh}} {
		if _, err := Run(ctx, Options{Source: empty, Common: importertest.Completed(t, importer.Common{Destination: d})}); !errors.Is(err, context.Canceled) {
			t.Errorf("-o %s: %v; want context.Canceled", d.Out, err)
		}
	}
	if got := keysOf(scan(t, out)); !slices.Equal(got, []string{"old"}) {
		t.Fatalf("the cancelled import replaced the dataset: %q", got)
	}
	if dataset.Committed(fresh) {
		t.Fatal("the cancelled import committed a dataset")
	}
}

// TestCancelledInPublish: an import cancelled once its parts are in place
// commits nothing either: a dataset it was to replace stays, without what
// was to replace it, and a fresh output gets no manifest.
func TestCancelledInPublish(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out")
	if _, _, err := importInto(t, writeInventory(t, t.TempDir(), currentCols, []string{cur("old", 1)}), Options{Common: importer.Common{Destination: importer.Destination{Out: out}}}); err != nil {
		t.Fatal(err)
	}
	next := writeInventory(t, t.TempDir(), currentCols, []string{cur("new", 1)})
	fresh := filepath.Join(t.TempDir(), "fresh")
	for _, d := range []importer.Destination{{Out: out, Overwrite: true}, {Out: fresh}} {
		ctx, cancel := context.WithCancel(context.Background())
		reached := false
		restore := faults.Set(func(p string) error {
			if p == "published" {
				reached = true
				cancel()
			}
			return nil
		})
		_, err := Run(ctx, Options{Source: next, Common: importertest.Completed(t, importer.Common{Destination: d})})
		restore()
		if !errors.Is(err, context.Canceled) || !reached {
			t.Errorf("-o %s: %v (parts in place: %t); want context.Canceled", d.Out, err, reached)
		}
	}
	if got := keysOf(scan(t, out)); !slices.Equal(got, []string{"old"}) || dataset.NextFound(out) {
		t.Errorf("the cancelled import left %q, a replacement %t", got, dataset.NextFound(out))
	}
	if dataset.Committed(fresh) {
		t.Error("the cancelled import committed a dataset")
	}
}

// TestOverwritePendingInstallation: an --overwrite whose installation was
// cut short after the replaced dataset was retired (out holds no dataset,
// the replacement is pending) is finished by the next --overwrite, which
// then replaces it in turn.
func TestOverwritePendingInstallation(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out")
	over := Options{Common: importer.Common{Destination: importer.Destination{Out: out, Overwrite: true}}}
	if _, _, err := importInto(t, writeInventory(t, t.TempDir(), currentCols, []string{cur("old", 1)}), Options{Common: importer.Common{Destination: importer.Destination{Out: out}}}); err != nil {
		t.Fatal(err)
	}
	restore := faults.Set(func(p string) error {
		if p == "install-retired" {
			return faults.ErrCrash
		}
		return nil
	})
	_, _, err := importInto(t, writeInventory(t, t.TempDir(), currentCols, []string{cur("mid", 1)}), over)
	restore()
	if !errors.Is(err, faults.ErrCrash) || dataset.Committed(out) || !dataset.InstallPending(out) {
		t.Fatalf("the cut-short installation: %v (committed %v, pending %v)", err, dataset.Committed(out), dataset.InstallPending(out))
	}
	if _, _, err := importInto(t, writeInventory(t, t.TempDir(), currentCols, []string{cur("new", 1)}), over); err != nil {
		t.Fatal(err)
	}
	if got := keysOf(scan(t, out)); !slices.Equal(got, []string{"new"}) {
		t.Fatalf("keys %q", got)
	}
	noScratch(t, out)
}
