// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source/gcs/gcstest"
	"github.com/varveio/swath/internal/source/objhttp/objhttptest"
	"github.com/varveio/swath/internal/source/s3"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// segReport is what TestSegmentsReplayDurableFiles reads of a run report,
// and of a resume the part limit its journal held (limit: 0 when the
// interrupted run published no part).
type segReport struct {
	limit  int64
	Output struct {
		RowsFetched  int64 `json:"rows_fetched"`
		RowsFiltered int64 `json:"rows_filtered"`
		RowsEmitted  int64 `json:"rows_emitted"`
	} `json:"output"`
	Diagnostics struct {
		Resources struct {
			Spill *struct {
				Durable *struct {
					SealedFiles int64 `json:"sealed_files"`
					Resume      *struct {
						Accepted             int64 `json:"accepted"`
						ReplayedRows         int64 `json:"replayed_rows"`
						ReplayedCertificates int64 `json:"replayed_certificates"`
					} `json:"resume"`
				} `json:"durable"`
			} `json:"spill"`
			Drain struct {
				Segments *struct {
					Reason            string `json:"reason"`
					Workers           int    `json:"workers"`
					Rows              int64  `json:"rows"`
					DurableFilesRead  int    `json:"durable_files_read"`
					DurableBoundaries int    `json:"durable_boundaries"`
					CertificatesRead  int64  `json:"certificates_read"`
					CertifiedRows     int64  `json:"certified_rows"`
					CertificateScanNs int64  `json:"certificate_scan_ns"`
				} `json:"segments"`
			} `json:"drain"`
		} `json:"resources"`
	} `json:"diagnostics"`
}

func readSegReport(t *testing.T, at, path string) segReport {
	t.Helper()
	var r segReport
	if b, err := os.ReadFile(path); err != nil || json.Unmarshal(b, &r) != nil {
		t.Fatalf("%s: report: %v", at, err)
	}
	if r.Diagnostics.Resources.Drain.Segments == nil || r.Diagnostics.Resources.Spill == nil || r.Diagnostics.Resources.Spill.Durable == nil {
		t.Fatalf("%s: no segments or durable spill in the report", at)
	}
	return r
}

// frontierGate holds the frontier of one run: its first listing request
// (the second from the start of the keyspace: the seed's is the first,
// as listing's frontierHold) goes unanswered while every other range
// lists, spills and seals behind a drainer that cannot move. It is
// released on the run's own signal (SWATH_TEST_LAST_RANGE_FILE,
// lastRangeFile): every range but the held one is done and a durable
// file is sealed. The clean run's drainer starts once listing has ended
// (SWATH_TEST_DRAIN_AFTER_LISTING), so the sealed files ahead are the
// segments' to read: a drainer already in the frontier's range could, on a
// loaded machine, read them all before it learned that listing had ended.
// A signal that does not come within two minutes is a failure of the
// fixture (late), not a release.
type frontierGate struct {
	signal  string // the file the run creates
	starts  atomic.Int64
	held    atomic.Bool // the frontier's request was held
	late    atomic.Bool // no signal within the cap
	release chan struct{}
	stop    chan struct{}
}

func newFrontierGate(signal string) *frontierGate {
	g := &frontierGate{signal: signal, release: make(chan struct{}), stop: make(chan struct{})}
	go g.watch()
	return g
}

// watch opens the gate once the frontier is held and the run has
// signaled; after two minutes it marks the gate late and opens it so
// the run ends (the test fails on late).
func (g *frontierGate) watch() {
	defer close(g.release)
	for deadline := time.Now().Add(2 * time.Minute); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		select {
		case <-g.stop:
			return
		default:
		}
		if _, err := os.Stat(g.signal); err == nil && g.held.Load() {
			return
		}
	}
	g.late.Store(true)
}

// close stops the watch (the run has ended).
func (g *frontierGate) close() { close(g.stop) }

func (g *frontierGate) serve(h http.Handler, w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if q.Get("delimiter") == "" && q.Get("start-after") == "" && q.Get("continuation-token") == "" && g.starts.Add(1) == 2 {
		g.held.Store(true)
		select {
		case <-g.release:
		case <-r.Context().Done(): // a killed run
			return
		}
	}
	h.ServeHTTP(w, r)
}

// TestSegmentsReplayDurableFiles: the segment tail replays durable spill
// files (order.Cache) by offset, beside run-private ones. A journaled
// sorted run on the S3 fake whose first folder is held until the rest has
// been served (frontierGate: the ranges ahead spill, capture and seal
// certificates) and whose row budget leaves
// room for several segment workers: the clean run engages segments that
// read durable files, with part boundaries inside their frames. Then runs
// killed after a seal, after a ledger append, and in a resume's recovery
// replay, each resumed: the resume engages segments that replay its reused
// certificates (#288), its rows reconcile (fetched - filtered + replayed =
// emitted), and the dataset is the clean run's, byte for byte. The
// clean run's and every resume's drainer starts only once listing is done
// (SWATH_TEST_DRAIN_AFTER_LISTING), so the certificates are left to the
// segments, not replayed by the drainer while the gaps are listed. The
// segments are planned once the router can state its cut rule, which a
// resume whose interrupted run published no part (no part limit in its
// journal) can only once its own part 0 has closed by size: a certificate
// the drainer reaches before then is the drainer's. Resumes
// are killed in their segment tail too (faults.SegmentPoints, the
// certificates' scan at spill-replay, a certified frame a segment reads at
// spill-replay-frame) and resumed again, and a resume whose certificate
// scans outlast the stall timeout is not stopped as stuck. A segment that could not read a
// durable file fails the run (the offset reader opens it through the output
// root and checks its CRC); nothing falls back to the serial
// drain silently.
func TestSegmentsReplayDurableFiles(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary")
	}
	// The child's build is this test process's, which the parts' created_by
	// names: resumeSlowScan writes the same bytes.
	const pkg = buildinfo.Module + "/internal/buildinfo"
	b := buildinfo.Read()
	bin := buildSwath(t, "-buildvcs=false", "-ldflags=-X "+pkg+".Version="+b.Version+" -X "+pkg+".Revision="+b.Revision)
	h := s3test.Handler(s3test.Backend(t, gcstest.Keys(150000)))
	var gate atomic.Pointer[frontierGate] // the run's; nil on a resume, which lists only gaps
	url := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := r.URL.Query()["list-type"]; ok {
			if g := gate.Load(); g != nil {
				g.serve(h, w, r)
				return
			}
		}
		h.ServeHTTP(w, r)
	}))
	env := append(os.Environ(), "GOMAXPROCS=4")
	runtime := []string{"--part-interval=0", "--encoders", "4", "--sort-buffer", "12MiB", "--spill-budget", "512MiB"}
	args := func(out string, extra ...string) []string {
		a := []string{"list", "s3://bkt", "--endpoint-url", url, "--s3-path-style", "--anonymous", "--workers", "32", "--part-size", "16KiB", "-o", out}
		return append(append(a, runtime...), extra...)
	}
	run := func(at string, cmd *exec.Cmd, kill string, extra ...string) {
		t.Helper()
		var g *frontierGate
		cmd.Env = append(append(env, extra...), "SWATH_TEST_KILL_AT="+kill)
		if cmd.Args[1] == "list" {
			signal := filepath.Join(t.TempDir(), "last-range")
			g = newFrontierGate(signal)
			cmd.Env = append(cmd.Env, "SWATH_TEST_LAST_RANGE_FILE="+signal)
		}
		gate.Store(g)
		out, err := cmd.CombinedOutput()
		if g != nil {
			g.close()
			if kill == "" && (!g.held.Load() || g.late.Load()) {
				t.Fatalf("%s: the frontier held %v, the run's signal missing %v", at, g.held.Load(), g.late.Load())
			}
		}
		if kill == "" {
			if err != nil {
				t.Fatalf("%s: %v\n%s", at, err, out)
			}
			return
		}
		if err == nil || !selfKilled(cmd.ProcessState) {
			t.Fatalf("%s: not killed at %s (not reached): %v\n%s", at, kill, err, out)
		}
	}
	// reconciled requires every row emitted once: fetched - filtered +
	// replayed = emitted.
	reconciled := func(at string, r segReport) {
		t.Helper()
		sg, o := r.Diagnostics.Resources.Drain.Segments, r.Output
		var replayed, certs int64
		if res := r.Diagnostics.Resources.Spill.Durable.Resume; res != nil {
			replayed, certs = res.ReplayedRows, res.ReplayedCertificates
		}
		t.Logf("%s: segments %s, %d workers, %d rows, %d durable files read, %d boundaries in them, %d of %d certificates replayed (%d rows); %d fetched, %d replayed, %d emitted",
			at, sg.Reason, sg.Workers, sg.Rows, sg.DurableFilesRead, sg.DurableBoundaries, sg.CertificatesRead, certs, sg.CertifiedRows, o.RowsFetched, replayed, o.RowsEmitted)
		if o.RowsFetched-o.RowsFiltered+replayed != o.RowsEmitted {
			t.Fatalf("%s: rows do not reconcile: %d fetched - %d filtered + %d replayed != %d emitted", at, o.RowsFetched, o.RowsFiltered, replayed, o.RowsEmitted)
		}
	}
	// engaged requires reconciled rows and segments over durable files,
	// and on a resume that reuses certificates, segments that replay them,
	// or, when its journal held no part limit, a drainer that replayed them
	// in the rows it handed on before the segments.
	engaged := func(at string, r segReport) {
		t.Helper()
		reconciled(at, r)
		sg, o := r.Diagnostics.Resources.Drain.Segments, r.Output
		if sg.Reason != "engaged" || sg.Workers < 2 || sg.Rows == 0 || sg.DurableFilesRead < 1 {
			t.Fatalf("%s: the segments did not replay durable files: %+v", at, *sg)
		}
		res := r.Diagnostics.Resources.Spill.Durable.Resume
		if res == nil {
			return
		}
		drainer := res.ReplayedCertificates - sg.CertificatesRead
		switch {
		case drainer < 0:
		case sg.CertificatesRead >= 1 && sg.CertifiedRows >= 1:
			return
		case r.limit == 0 && drainer >= 1 && res.ReplayedRows-sg.CertifiedRows <= o.RowsEmitted-sg.Rows:
			return
		}
		t.Fatalf("%s: segments %+v: want them to replay certificates (%d replayed, %d accepted, part limit %d)", at, *sg, res.ReplayedCertificates, res.Accepted, r.limit)
	}
	same := func(at, ref, out string) {
		t.Helper()
		sameParts(t, at, ref, out)
		if a, b := manifestBytes(t, ref), manifestBytes(t, out); !bytes.Equal(a, b) {
			t.Fatalf("%s: the manifest differs", at)
		}
	}

	ref := filepath.Join(t.TempDir(), "ref")
	report := filepath.Join(t.TempDir(), "ref.json")
	run("clean run", exec.Command(bin, args(ref, "--report", report)...), "", "SWATH_TEST_DRAIN_AFTER_LISTING=1")
	r := readSegReport(t, "clean run", report)
	engaged("clean run", r)
	if sg := r.Diagnostics.Resources.Drain.Segments; sg.Reason != "engaged" || sg.DurableFilesRead < 1 {
		t.Fatalf("clean run: segments %+v: want engaged over durable files", *sg)
	}
	if r.Diagnostics.Resources.Drain.Segments.DurableBoundaries < 1 || r.Diagnostics.Resources.Spill.Durable.SealedFiles < 1 {
		t.Fatalf("clean run: %d segment boundaries inside durable frames, %d sealed files: want both", r.Diagnostics.Resources.Drain.Segments.DurableBoundaries, r.Diagnostics.Resources.Spill.Durable.SealedFiles)
	}

	resume := func(at, out, kill string, extra ...string) segReport {
		t.Helper()
		rep := filepath.Join(t.TempDir(), "resume.json")
		st, err := journal.Read(out)
		if err != nil {
			t.Fatalf("%s: journal: %v", at, err)
		}
		extra = append(extra, "SWATH_TEST_DRAIN_AFTER_LISTING=1")
		run(at+" resume", exec.Command(bin, append(append([]string{"resume", "--report", rep}, runtime...), out)...), kill, extra...)
		if kill != "" {
			return segReport{}
		}
		r := readSegReport(t, at+" resume", rep)
		if last := st.Last(); last != nil {
			r.limit = last.Limit
		}
		return r
	}
	// Each kill leaves the first certificate durable by construction:
	// under SWATH_TEST_SERIAL_SEALS seal n waits for the (n-1)-th
	// record cycle to start ("cycle-records", emitted before its append
	// and sync), and the one flusher starts a cycle only once the one
	// before has synced. So the third seal and the second append each
	// come after the first record's ledger sync. (A kill at the second
	// seal came after the first cycle started, not after it synced: on
	// macOS, whose fsync is slow, the kill landed before it, the resume
	// found no certificate and replayed nothing, #333.)
	for _, kill := range []string{"spill-seal:3", "spill-ledger-append:2"} {
		out := filepath.Join(t.TempDir(), "ds")
		run(kill, exec.Command(bin, args(out)...), kill, "SWATH_TEST_SERIAL_SEALS=1")
		engaged(kill, resume(kill, out, ""))
		same(kill, ref, out)
	}
	// Mid replay: certificates synced (the fourth ledger sync), the
	// resume killed in its recovery replay after its first frame, a second
	// resume replays them again.
	at := "spill-replay-frame"
	out := filepath.Join(t.TempDir(), "ds")
	run(at, exec.Command(bin, args(out)...), "spill-ledger-sync:4", "SWATH_TEST_SERIAL_SEALS=1")
	resume(at, out, "spill-replay-frame:2")
	r = resume(at+" again", out, "")
	engaged(at, r)
	if res := r.Diagnostics.Resources.Spill.Durable.Resume; res == nil || res.ReplayedRows == 0 {
		t.Fatalf("%s: the second resume replayed no certificate", at)
	}
	same(at, ref, out)
	// Killed in the resume's segment tail: with the segments planned, a
	// segment's part published, every row handed on, at the certificates'
	// scan and at a certified frame a segment reads. The resume after it
	// replays from max(cs, K) whatever certificates are left, or none.
	for _, kill := range []string{"segments-begun:1", "segment-published:1", "segments-written:1", "spill-replay:1", "spill-replay-frame:2"} {
		at := "resume " + kill
		out := filepath.Join(t.TempDir(), "ds")
		run(at, exec.Command(bin, args(out)...), "spill-ledger-sync:4", "SWATH_TEST_SERIAL_SEALS=1")
		resume(at, out, kill)
		reconciled(at, resume(at+" again", out, ""))
		same(at, ref, out)
	}
	at = "slow scan"
	out = filepath.Join(t.TempDir(), "ds")
	run(at, exec.Command(bin, args(out)...), "spill-ledger-sync:12", "SWATH_TEST_SERIAL_SEALS=1")
	rep := filepath.Join(t.TempDir(), "slow.json")
	resumeSlowScan(t, h, append(append([]string{"--report", rep}, runtime...), out))
	r = readSegReport(t, at, rep)
	engaged(at, r)
	if d := time.Duration(r.Diagnostics.Resources.Drain.Segments.CertificateScanNs); d < 3600*time.Millisecond {
		t.Fatalf("%s: the scans took %s, not past the stall timeout", at, d)
	}
	same(at, ref, out)
}

// resumeSlowScan resumes with args an interrupted run whose listing h
// answers. A slow scan is progress: each certificate's scan held 1.2 s at
// its start keeps the scans, which hand no row on, past a 3 s stall timeout:
// twelve ledger syncs, one seal each (SWATH_TEST_SERIAL_SEALS), leave eleven
// certificates or more, scanned at most three at once (GOMAXPROCS 4). The
// bytes they read keep the watchdog's liveness rising (progress
// scanned_bytes), so the resume is not stopped as stuck. It runs in this
// process, in a synctest bubble: only the held scans take time, however
// loaded the machine.
func resumeSlowScan(t *testing.T, h http.Handler, args []string) {
	t.Helper()
	stderr := captureStderr(t)
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	s3.CommandHTTPClient = objhttptest.InMemory(h.ServeHTTP)
	defer func() { s3.CommandHTTPClient = nil }()
	synctest.Test(t, func(t *testing.T) {
		defer faults.Set(func(p string) error {
			if p == "spill-replay" {
				time.Sleep(1200 * time.Millisecond)
			}
			return nil
		})()
		// The drainer starts once every range is listed, as in the child
		// processes' resumes (SWATH_TEST_DRAIN_AFTER_LISTING). A failed
		// range ends the listing without the event: the drainer then goes
		// on, so that the run ends with that failure.
		listed := make(chan struct{})
		defer order.SetDurableEvents(func(e string) {
			switch e {
			case "listing-done":
				close(listed)
			case "drain-start":
				select {
				case <-listed:
				case <-time.After(2 * time.Minute):
					t.Error("slow scan resume: no listing-done within two minutes of the drainer's start")
				}
			}
		})()
		if err := resume(t.Context(), append([]string{"--no-progress", "--stall-timeout", "3s"}, args...), io.Discard); err != nil {
			t.Fatalf("slow scan resume: %v\n%s", err, stderr)
		}
	})
}
