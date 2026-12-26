// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash/crc32"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source/azblob/azblobtest"
	"github.com/varveio/swath/internal/source/gcs/gcstest"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// These tests isolate their processes, fake services and datasets. Build before
// t.Parallel so compiler processes do not compete with the running crash arms;
// go test -parallel bounds the concurrent tests.

// TestSIGKILLResume kills a real swath process with SIGKILL once parts are
// published, resumes it with swath resume, and requires the dataset to be
// byte-identical to an uninterrupted run's.
func TestSIGKILLResume(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := buildSwath(t)
	t.Parallel()
	url := s3test.Serve(t, s3test.Handler(s3test.Backend(t, s3test.Keys(6000, 11))))
	args := func(out string, extra ...string) []string {
		return append([]string{"list", "s3://bkt", "--endpoint-url", url, "--s3-path-style", "--anonymous", "--workers", "8",
			"--part-size", "4KiB", "--sort-buffer", "512KiB", "-o", out}, extra...)
	}
	ref := filepath.Join(t.TempDir(), "ref")
	if out, err := exec.Command(bin, args(ref)...).CombinedOutput(); err != nil {
		t.Fatalf("reference run: %v\n%s", err, out)
	}
	out := filepath.Join(t.TempDir(), "ds")
	// The one committer blocks with the fourth part published: the run cannot
	// go on to its commit.
	cmd := exec.Command(bin, args(out)...)
	done, _ := startHeld(t, cmd, "renamed:4")
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-done
	if kept, _ := filepath.Glob(filepath.Join(out, "data", "*.parquet")); len(kept) != 4 || dataset.Committed(out) {
		t.Fatalf("killed with %d parts published, committed %v; want 4, uncommitted", len(kept), dataset.Committed(out))
	}
	// Only runtime flags may change on resume: a frozen one is a usage error.
	if o, err := exec.Command(bin, "resume", out, "--part-size", "8KiB").CombinedOutput(); err == nil || !bytes.Contains(o, []byte("--part-size is fixed for the run")) {
		t.Fatalf("resume with a frozen flag: %v\n%s", err, o)
	} else if ee, ok := err.(*exec.ExitError); !ok || ee.ExitCode() != 2 {
		t.Fatalf("resume with a frozen flag: exit %v, want 2", err)
	}
	if o, err := exec.Command(bin, "resume", "--workers", "3", out).CombinedOutput(); err != nil {
		t.Fatalf("resume: %v\n%s", err, o)
	}
	parts, _ := filepath.Glob(filepath.Join(ref, "data", "*.parquet"))
	got, _ := filepath.Glob(filepath.Join(out, "data", "*.parquet"))
	if len(parts) < 5 || len(got) != len(parts) {
		t.Fatalf("%d parts, reference %d", len(got), len(parts))
	}
	for _, p := range parts {
		a, _ := os.ReadFile(p)
		b, err := os.ReadFile(filepath.Join(out, "data", filepath.Base(p)))
		if err != nil || !bytes.Equal(a, b) {
			t.Fatalf("%s differs after resume (%v)", filepath.Base(p), err)
		}
	}
	insp, err := exec.Command(bin, "show", "--journal", out).Output()
	if err != nil || !bytes.Contains(insp, []byte(`"type":"header"`)) {
		t.Fatalf("show --journal: %v %s", err, insp)
	}
}

// TestSIGKILLAtEveryPoint makes the real process SIGKILL itself at each
// crash point (response read, encoding, journal append and sync, rename,
// publication, ...), resumes, and compares with an uninterrupted run, for
// each journaled provider. The byte-comparison arms run (and resume) with
// --part-interval=0: the default 30 s interval would close a part by time
// when a run under load is slow, and the part boundaries would then differ
// between runs whose rows agree. The "s3-interval" arm runs with a 1 ms
// part interval against a slower bucket, so parts are closed by time and
// boundaries depend on timing: it requires the clean run's rows, in order,
// and no refusal.
func TestSIGKILLAtEveryPoint(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := buildSwath(t)
	t.Parallel()
	b := s3test.Backend(t, s3test.Keys(4000, 7))
	url := s3test.Serve(t, s3test.Handler(b))
	slowURL := s3test.Serve(t, s3test.Delayed(s3test.Handler(b), 3*time.Millisecond))
	gcs := gcstest.Bucket(t, gcstest.Keys(4000), 0)
	az := azblobtest.Serve(t, gcstest.Keys(4000))
	// The hostile corpus: names at U+E000 and above listed through the
	// byte-order adapter, its pairs on both sides of the filler.
	azh := azblobtest.Serve(t, azblobtest.Keys())
	common := []string{"--workers", "8", "--part-size", "4KiB", "--sort-buffer", "512KiB"}
	// The planned arm's prior: a dataset of the same keys, its page index
	// read as the run goes (its cut file removed).
	prior := filepath.Join(t.TempDir(), "prior")
	if out, err := exec.Command(bin, append(append([]string{"diag", "list", "s3://bkt", "--endpoint-url", url, "--s3-path-style", "--anonymous"}, common...), "-o", prior)...).CombinedOutput(); err != nil {
		t.Fatalf("prior: %v\n%s", err, out)
	}
	if err := os.Remove(filepath.Join(prior, dataset.CutsName)); err != nil {
		t.Fatal(err)
	}
	// unsplit: the first occurrences the seeded arms never reach (their
	// ranges are a page each; the s3-unseeded and azblob-unseeded arms
	// cross split).
	unsplit := map[string]bool{"s3 split": true, "gcs split": true, "azblob split": true, "s3-interval split": true}
	for _, prov := range []struct {
		name    string
		src     []string
		runtime []string // also given to swath resume
		byTime  bool     // parts are closed by time: compare rows, not part bytes
		more    []string // points beyond the common ones on this arm's path
	}{
		// Seeded (the default) and unseeded: the seed tiles these keys
		// into ranges of a page each, so the seeded arms never split, and
		// it moves response-read to its own requests and changes how
		// ranges finish; the unseeded arm splits.
		{"s3", []string{"s3://bkt", "--endpoint-url", url, "--s3-path-style", "--anonymous"}, []string{"--part-interval=0"}, false, nil},
		{"s3-unseeded", []string{"s3://bkt", "--endpoint-url", url, "--s3-path-style", "--anonymous", "--no-seed"}, []string{"--part-interval=0"}, false, nil},
		// Planned from a counted prior through the frontier window: tiles
		// of 20 pages of 100, split on demand; its reader killed too.
		{"s3-planned", []string{"s3://bkt", "--endpoint-url", url, "--s3-path-style", "--anonymous", "--seed-from", prior, "--page-size", "100",
			"--seed-from-tile-pages", "20"}, []string{"--part-interval=0"}, false, []string{"seed-from-part"}},
		{"gcs", []string{"gs://bkt", "--endpoint-url", gcs, "--anonymous"}, []string{"--part-interval=0"}, false, nil},
		// 1,000, as the others, so the seed tiles these keys as it does
		// theirs whatever the provider's default.
		{"azblob", []string{"az://" + az.Account + "/" + az.Container, "--endpoint-url", strings.TrimSuffix(az.Endpoint, "/"+az.Account),
			"--anonymous", "--page-size", "1000"}, []string{"--part-interval=0"}, false, nil},
		// Unseeded, as s3-unseeded: one range whose owner splits, so the
		// split points and recovery after an owner split are crossed on the
		// Azure route too.
		{"azblob-unseeded", []string{"az://" + az.Account + "/" + az.Container, "--endpoint-url", strings.TrimSuffix(az.Endpoint, "/"+az.Account),
			"--anonymous", "--page-size", "1000", "--no-seed"}, []string{"--part-interval=0"}, false, nil},
		// The hostile corpus, unseeded so that it splits: crashes inside
		// the adapter's split spans resume to the same parts.
		{"azblob-hostile", []string{"az://" + azh.Account + "/" + azh.Container, "--endpoint-url", strings.TrimSuffix(azh.Endpoint, "/"+azh.Account),
			"--anonymous", "--page-size", "1000", "--no-seed"}, []string{"--part-interval=0"}, false, nil},
		{"s3-interval", []string{"s3://bkt", "--endpoint-url", slowURL, "--s3-path-style", "--anonymous"}, []string{"--part-interval", "1ms"}, true, nil},
	} {
		args := func(out string, extra ...string) []string {
			a := append(append(append(append([]string{"diag", "list"}, prov.src...), common...), prov.runtime...), "-o", out)
			return append(a, extra...)
		}
		ref := filepath.Join(t.TempDir(), "ref")
		if out, err := exec.Command(bin, args(ref)...).CombinedOutput(); err != nil {
			t.Fatalf("%s reference: %v\n%s", prov.name, err, out)
		}
		for _, point := range append([]string{"response-read", "split", "range-done", "encoding", "part-closed", "journal-append", "journal-sync",
			"recorded", "rename", "renamed-unsynced", "renamed", "published", "manifest"}, prov.more...) {
			nths := []string{"1", "5"}
			if point == "journal-append" {
				// The first part's record (1 is the header's): the
				// calibrating part claimed but unrecorded.
				nths = append(nths, "2")
			}
			for _, nth := range nths {
				at := prov.name + " " + point + ":" + nth
				out := filepath.Join(t.TempDir(), "ds")
				cmd := exec.Command(bin, args(out)...)
				cmd.Env = append(os.Environ(), "SWATH_TEST_KILL_AT="+point+":"+nth)
				err := cmd.Run()
				if err == nil {
					// A later occurrence is optional (a run may hold
					// fewer parts or splits); every first one is
					// reached, or the matrix no longer crosses it.
					if nth == "1" && !unsplit[prov.name+" "+point] {
						t.Errorf("%s never reached: the run completed", at)
						continue
					}
					t.Logf("%s not reached; run completed", at)
					continue
				}
				if !selfKilled(cmd.ProcessState) {
					t.Fatalf("%s: not killed: %v", at, err)
				}
				if o, err := exec.Command(bin, append(append([]string{"resume"}, prov.runtime...), out)...).CombinedOutput(); err != nil {
					switch {
					case point == "manifest" && bytes.Contains(o, []byte("already complete")):
						// Killed after the commit: the dataset is complete,
						// which is what swath resume reports.
					case bytes.Contains(o, []byte("before recording its command")):
						// Killed before the journal header was durable:
						// nothing was published; the run starts over.
						if o, err := exec.Command(bin, args(out, "--overwrite")...).CombinedOutput(); err != nil {
							t.Fatalf("%s rerun: %v\n%s", at, err, o)
						}
					default:
						t.Fatalf("%s resume: %v\n%s", at, err, o)
					}
				}
				if prov.byTime {
					sameRows(t, at, ref, out)
				} else {
					sameParts(t, at, ref, out)
				}
			}
		}
	}
}

// TestSIGKILLDurableSpill makes the real process SIGKILL itself at each of
// the durable spill's steps (faults.SpillPoints: a durable file's header (with the
// capture start), later frames and trailer writes, its seal's fsync, the flusher's
// directory sync, ledger append, ledger sync and unlink), at the first and
// fourth occurrence, then inside a resume's recovery (faults.
// RecoveryPoints: the ledger's truncation, the retirements' append, their
// sync, an unlink, the directory sync, the first recovery replay) on a
// damaged crashed output that reaches each one; a resume follows, and the
// parts must equal an uninterrupted run's. The fixture is the durable
// tests' slow frontier: the first tiles' requests are slow, so the
// ranges ahead of them spill and seal certificates. Every point must be
// reached: a run that completes instead fails the test. The fourth-cycle
// ledger arms are reached by construction: those children run with
// SWATH_TEST_SERIAL_SEALS, each seal waiting for the earlier seals'
// ledger cycles, so four seals are four appends however they fall in time.
// The recovery arms' crashed runs are serialized too, their first part's
// close held (SWATH_TEST_HANG_AT=part-closed:1: K stays ⊥), and killed at
// the sixth ledger sync: six seal records are written (five synced), and
// damageLedger leaves certificates live above K for the recovery replay
// by construction. Before, they were killed at
// the first unlink, which fires only once K covers a certificate, and in
// about one run in six none was left live above K: spill-replay (or its
// first frame) went unreached.
func TestSIGKILLDurableSpill(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := buildSwath(t)
	t.Parallel()
	h := s3test.Handler(s3test.Backend(t, gcstest.Keys(30000)))
	url := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if _, ok := q["list-type"]; ok && q.Get("delimiter") == "" && q.Get("continuation-token") == "" && q.Get("start-after") < "d06/" {
			time.Sleep(50 * time.Millisecond) // the slow frontier
		}
		time.Sleep(time.Millisecond)
		h.ServeHTTP(w, r)
	}))
	runtime := []string{"--part-interval=0"}
	args := func(out string) []string {
		return append([]string{"list", "s3://bkt", "--endpoint-url", url, "--s3-path-style", "--anonymous", "--workers", "32",
			"--part-size", "6KiB", "--sort-buffer", "128KiB", "--spill-budget", "64MiB", "-o", out}, runtime...)
	}
	ref := filepath.Join(t.TempDir(), "ref")
	if out, err := exec.Command(bin, args(ref)...).CombinedOutput(); err != nil {
		t.Fatalf("reference: %v\n%s", err, out)
	}
	// killed runs cmd with SWATH_TEST_KILL_AT=at (and env) and requires
	// the SIGKILL.
	killed := func(at string, cmd *exec.Cmd, env ...string) {
		t.Helper()
		cmd.Env = append(append(os.Environ(), "SWATH_TEST_KILL_AT="+at), env...)
		out, err := cmd.CombinedOutput()
		if err == nil || !selfKilled(cmd.ProcessState) {
			t.Fatalf("%s: not killed there (not reached): %v\n%s", at, err, out)
		}
	}
	resume := func(at, out string) {
		t.Helper()
		if o, err := exec.Command(bin, append(append([]string{"resume"}, runtime...), out)...).CombinedOutput(); err != nil {
			t.Fatalf("%s resume: %v\n%s", at, err, o)
		}
		sameParts(t, at, ref, out)
	}
	for _, point := range faults.SpillPoints {
		nths := []string{"1", "4"}
		if point == "spill-dir-sync" {
			nths = []string{"1", "2"} // spill/ and spill/durable/: two per run
		}
		for _, nth := range nths {
			at := point + ":" + nth
			out := filepath.Join(t.TempDir(), "ds")
			killed(at, exec.Command(bin, args(out)...), "SWATH_TEST_SERIAL_SEALS=1")
			resume(at, out)
		}
	}
	for _, point := range faults.RecoveryPoints {
		at := "recovery " + point
		out := filepath.Join(t.TempDir(), "ds")
		// The first part never closes (SWATH_TEST_HANG_AT holds its close
		// forever), so no part is published and K stays ⊥, while the
		// ranges ahead keep spilling and sealing.
		killed("spill-ledger-sync:6", exec.Command(bin, args(out)...), "SWATH_TEST_SERIAL_SEALS=1", "SWATH_TEST_HANG_AT=part-closed:1")
		damageLedger(t, out)
		if k, live := lastKey(t, out), liveCerts(t, out); k != "" || eligibleCerts(live, k) == 0 {
			t.Fatalf("%s: with the first part held, K is %q and %d of %d live certificates lie above it", at, k, eligibleCerts(live, k), len(live))
		}
		killed(point+":1", exec.Command(bin, append(append([]string{"resume"}, runtime...), out)...))
		resume(at, out)
	}
}

// damageLedger damages a killed run's durable spill so a resume's
// recovery reaches each of its steps: a recorded file removed (retired:
// the append, sync, unlink and directory sync) and an interior ledger
// record zeroed with the last one intact (the truncation); the records
// before it stand (accepted certificates: the recovery replay).
func damageLedger(t *testing.T, out string) {
	t.Helper()
	dir := filepath.Join(out, ".swath", "spill", "durable")
	path := filepath.Join(dir, "ledger")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var offs []int
	for off := 0; off+9 <= len(b); off += 8 + int(binary.LittleEndian.Uint32(b[off:])) {
		offs = append(offs, off)
	}
	// The victim must be live in the surviving prefix (a seal with no
	// retirement after it): killed at the first unlink, the ledger already
	// holds that file's retirement, and removing a retired file retires
	// nothing (listing's damagedSnapshot has the flake this avoids).
	retired := map[string]bool{}
	for _, off := range offs {
		if b[off+8] == 'X' {
			retired[string(b[off+9:off+25])] = true
		}
	}
	victim := -1
	for i := 1; i+2 < len(offs); i++ {
		if b[offs[i]+8] != 'S' || retired[string(b[offs[i]+9:offs[i]+25])] {
			continue
		}
		name := hex.EncodeToString(b[offs[i]+9:offs[i]+25]) + ".spill"
		if os.Remove(filepath.Join(dir, name)) == nil {
			victim = i
			break
		}
	}
	if victim < 0 {
		t.Fatalf("no recorded file to remove among %d ledger frames", len(offs))
	}
	lost := len(offs) - 2 // interior (the last frame stays intact), after the victim: the records before it stand
	if lost <= victim {
		t.Fatalf("ledger of %d frames: no interior record after the victim's", len(offs))
	}
	clear(b[offs[lost]:offs[lost+1]])
	os.WriteFile(path, b, 0o644)
}

// TestSIGKILLInSegments makes the real process SIGKILL itself inside the
// segment-parallel tail (faults.SegmentPoints: the segments committed and
// none opened; a segment's part published with later ones open; every row
// handed on and the last part held before the router's Close), resumes,
// and requires the parts byte-identical, and the manifest but for its
// observation times, to an
// uninterrupted run's. The tail engages by construction: the drainer
// starts only once listing is done (SWATH_TEST_DRAIN_AFTER_LISTING), so
// every row waits for the tail. Before, the fixture relied on listing
// against an undelayed bucket outrunning four encoders; on a slow runner
// the drain kept up and the tail was too small (CI: 9 segments, 6,538
// rows, no spill read) or never engaged in a kill run. The
// clean run must report segments engaged with more than one worker, and
// every kill must be reached, so a fixture that stops reaching the tail
// fails instead of passing vacuously. Two arms: a row budget that holds
// the rest in memory, and one that spills it, so the segments read spill
// frames on their own descriptors; both large enough for three workers
// (the budget sizes them: order.budgetWorkers). The child runs at GOMAXPROCS 4
// whatever the box (segments need two processors beside the drainer), and
// with --part-interval=0, so part boundaries are the size rule's alone.
func TestSIGKILLInSegments(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := buildSwath(t)
	t.Parallel()
	url := s3test.Serve(t, s3test.Handler(s3test.Backend(t, s3test.Keys(150000, 13))))
	env := append(os.Environ(), "GOMAXPROCS=4", "SWATH_TEST_DRAIN_AFTER_LISTING=1")
	for _, arm := range []struct {
		name, budget string
		spilled      bool // the segments read spill frames
	}{{"memory", "96MiB", false}, {"spill", "12MiB", true}} {
		runtime := []string{"--part-interval=0", "--encoders", "4", "--sort-buffer", arm.budget}
		args := func(out string, extra ...string) []string {
			a := []string{"list", "s3://bkt", "--endpoint-url", url, "--s3-path-style", "--anonymous", "--workers", "32",
				"--part-size", "16KiB", "-o", out}
			return append(append(a, runtime...), extra...)
		}
		ref := filepath.Join(t.TempDir(), "ref")
		report := filepath.Join(t.TempDir(), "report.json")
		cmd := exec.Command(bin, args(ref, "--report", report)...)
		cmd.Env = env
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s reference run: %v\n%s", arm.name, err, out)
		}
		var rep struct {
			Diagnostics struct {
				Resources struct {
					Drain struct {
						Segments *struct {
							Reason     string `json:"reason"`
							Segments   int    `json:"segments"`
							Workers    int    `json:"workers"`
							MaxWorkers int    `json:"max_workers"`
							Rows       int64  `json:"rows"`
							ReadNs     int64  `json:"read_ns"`
							WorkersBy  string `json:"workers_by"`
							PerWorker  int64  `json:"per_worker_bytes"`
						} `json:"segments"`
					} `json:"drain"`
				} `json:"resources"`
			} `json:"diagnostics"`
		}
		if b, err := os.ReadFile(report); err != nil || json.Unmarshal(b, &rep) != nil {
			t.Fatalf("%s report: %v", arm.name, err)
		}
		sg := rep.Diagnostics.Resources.Drain.Segments
		if sg == nil || sg.Reason != "engaged" || sg.Workers < 2 || sg.MaxWorkers < 2 || sg.Segments < 4 || (sg.ReadNs > 0) != arm.spilled {
			t.Fatalf("%s: the fixture does not reach the segment tail it means to: %+v", arm.name, sg)
		}
		t.Logf("%s reference: %d segments, %d workers (cap %d, by %s at %d bytes each), %d rows, %d ns reading spill", arm.name, sg.Segments, sg.Workers, sg.MaxWorkers, sg.WorkersBy, sg.PerWorker, sg.Rows, sg.ReadNs)
		for _, point := range faults.SegmentPoints {
			nths := []string{"1"}
			if point == "segment-published" {
				nths = append(nths, "2")
			}
			for _, nth := range nths {
				at := arm.name + " " + point + ":" + nth
				out := filepath.Join(t.TempDir(), "ds")
				cmd := exec.Command(bin, args(out)...)
				cmd.Env = append(env, "SWATH_TEST_KILL_AT="+point+":"+nth)
				o, err := cmd.CombinedOutput()
				if err == nil {
					t.Fatalf("%s not reached: the run completed\n%s", at, o)
				}
				if !selfKilled(cmd.ProcessState) {
					t.Fatalf("%s: not killed: %v\n%s", at, err, o)
				}
				res := exec.Command(bin, append(append([]string{"resume"}, runtime...), out)...)
				res.Env = env
				if o, err := res.CombinedOutput(); err != nil {
					t.Fatalf("%s resume: %v\n%s", at, err, o)
				}
				sameParts(t, at, ref, out)
				if a, b := manifestBytes(t, ref), manifestBytes(t, out); !bytes.Equal(a, b) {
					t.Fatalf("%s: the manifest differs:\n%s\n%s", at, a, b)
				}
			}
		}
	}
}

// manifestBytes is dir's manifest without its observation times
// (published_at, the listing's start and finish), which differ between
// runs whose datasets agree.
func manifestBytes(t *testing.T, dir string) []byte {
	t.Helper()
	var m dataset.Manifest
	b, err := os.ReadFile(filepath.Join(dir, dataset.ManifestName))
	if err != nil || json.Unmarshal(b, &m) != nil {
		t.Fatalf("manifest of %s: %v", dir, err)
	}
	m.PublishedAt, m.Coverage.ListingStartedAt, m.Coverage.ListingFinishedAt = time.Time{}, jsontime.Time{}, jsontime.Time{}
	b, err = json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// sameRows compares the keys of two datasets, in manifest order: parts
// closed by time differ between runs, their rows may not.
func sameRows(t *testing.T, at, ref, out string) {
	t.Helper()
	want, got := datasetKeys(t, ref), datasetKeys(t, out)
	if !slices.Equal(want, got) {
		t.Fatalf("%s: %d rows, want %d (or they differ)", at, len(got), len(want))
	}
}

// TestSIGKILLAfterReplacementInstalled: a process killed after an
// --overwrite run installed its manifest (SWATH_TEST_KILL_AT=manifest:1),
// before it removed the replaced dataset, leaves the new dataset committed
// and the old one retired in .swath/next. swath resume reports the dataset
// complete and removes the retired one; before, it left it there for good.
func TestSIGKILLAfterReplacementInstalled(t *testing.T) {
	bin := buildSwath(t)
	src := t.TempDir()
	for _, n := range []string{"a", "b", "c"} {
		if err := os.WriteFile(filepath.Join(src, n), []byte("12"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	out := filepath.Join(t.TempDir(), "ds")
	if o, err := exec.Command(bin, "list", src, "-o", out, "-q").CombinedOutput(); err != nil {
		t.Fatalf("first run: %v\n%s", err, o)
	}
	if err := os.WriteFile(filepath.Join(src, "d"), []byte("12"), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, "list", src, "-o", out, "--overwrite", "-q")
	cmd.Env = append(os.Environ(), "SWATH_TEST_KILL_AT=manifest:1")
	o, err := cmd.CombinedOutput()
	if err == nil || !selfKilled(cmd.ProcessState) {
		t.Fatalf("not killed at the manifest: %v\n%s", err, o)
	}
	if !dataset.Committed(out) || !dataset.NextFound(out) || dataset.Staged(out) {
		t.Fatalf("after the kill: committed %v, next %v, staged %v", dataset.Committed(out), dataset.NextFound(out), dataset.Staged(out))
	}
	if o, err := exec.Command(bin, "resume", out).CombinedOutput(); err != nil || !strings.Contains(string(o), "already complete") {
		t.Fatalf("resume: %v\n%s", err, o)
	}
	if dataset.NextFound(out) {
		t.Fatal("the retired dataset is left after the resume")
	}
	var m dataset.Manifest
	b, err := os.ReadFile(filepath.Join(out, dataset.ManifestName))
	if err != nil || json.Unmarshal(b, &m) != nil || len(m.Parts) != 1 || m.Parts[0].Rows != 4 { // the four files
		t.Fatalf("the installed dataset: %v %+v", err, m.Parts)
	}
}

// selfKilled reports whether ps ended as SWATH_TEST_KILL_AT ends a
// process: by SIGKILL, or on Windows, where kill terminates the process
// without a signal, with exit code 137.
func selfKilled(ps *os.ProcessState) bool {
	if runtime.GOOS == "windows" {
		return ps.ExitCode() == 137
	}
	ws, ok := ps.Sys().(syscall.WaitStatus)
	return ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL
}

// swathMain is the swath binary's package, relative to this package's
// directory (a test's working directory).
const swathMain = "../../cmd/swath"

// buildSwath builds the command for the subprocess tests, with go build's
// flags besides its own.
func buildSwath(t *testing.T, flags ...string) string {
	t.Helper()
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := filepath.Join(t.TempDir(), "swath")
	if runtime.GOOS == "windows" {
		bin += ".exe" // os/exec runs a file there only by an executable extension
	}
	args := append([]string{"build", "-tags", "swathtest", "-o", bin}, flags...)
	if out, err := exec.Command("go", append(args, swathMain)...).CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

// startHeld starts cmd, a process of buildSwath's binary, with
// SWATH_TEST_HANG_AT=spec and returns once it is held there; done delivers
// its exit. It fails the test if the process ends without reaching spec.
func startHeld(t *testing.T, cmd *exec.Cmd, spec string) (done <-chan error, stderr *watchedBuffer) {
	t.Helper()
	stderr = watchFor(regexp.QuoteMeta(hangMarker(spec)) + "\n")
	cmd.Stderr = stderr
	cmd.Env = append(cmd.Environ(), "SWATH_TEST_HANG_AT="+spec)
	wait := startProcess(t, cmd)
	exited := make(chan error, 1)
	go func() { exited <- wait() }()
	select {
	case <-stderr.seen:
	case err := <-exited:
		t.Fatalf("exited (%v) before %s: %s", err, spec, stderr)
	case <-time.After(time.Minute): // a guard
		t.Fatalf("%s not reached within a minute: %s", spec, stderr)
	}
	return exited, stderr
}

// ledgerCert is a sealed certificate's interval (cs, ce].
type ledgerCert struct {
	cs, ce string
	open   bool
}

// ledgerPrefix is the ledger's durable prefix in out (contract §2: frames
// up to the first invalid one): each frame's offset, type and body.
func ledgerPrefix(t *testing.T, out string) (b []byte, offs []int, types []byte, bodies [][]byte) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(out, order.DurableDir, "ledger"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil, nil
	}
	if err != nil {
		t.Fatal(err)
	}
	tab := crc32.MakeTable(crc32.Castagnoli)
	for off := 0; off+9 <= len(b); {
		n := int(binary.LittleEndian.Uint32(b[off:]))
		if n < 1 || off+8+n > len(b) {
			break
		}
		if crc32.Update(crc32.Checksum(b[off:off+4], tab), tab, b[off+8:off+8+n]) != binary.LittleEndian.Uint32(b[off+4:]) {
			break
		}
		offs, types, bodies = append(offs, off), append(types, b[off+8]), append(bodies, b[off+9:off+8+n])
		off += 8 + n
	}
	return b, offs, types, bodies
}

// liveCerts is the certificates sealed and not retired in out's ledger
// prefix: what a resume's recovery accepts when their files are intact.
func liveCerts(t *testing.T, out string) []ledgerCert {
	t.Helper()
	_, _, types, bodies := ledgerPrefix(t, out)
	live := map[string]ledgerCert{}
	str := func(b []byte) (string, []byte) {
		n, k := binary.Uvarint(b)
		if k <= 0 || uint64(len(b)-k) < n {
			t.Fatalf("malformed ledger record")
		}
		return string(b[k : k+int(n)]), b[k+int(n):]
	}
	for i, typ := range types {
		body := bodies[i]
		switch {
		case typ == 'S' && len(body) > 16:
			cs, rest := str(body[16:])
			ce, rest := str(rest)
			live[string(body[:16])] = ledgerCert{cs: cs, ce: ce, open: len(rest) > 0 && rest[0] == 1}
		case typ == 'X' && len(body) >= 16:
			delete(live, string(body[:16]))
		}
	}
	certs := make([]ledgerCert, 0, len(live))
	for _, c := range live {
		certs = append(certs, c)
	}
	return certs
}

// lastKey is K: the last key of the last part the journal in out records
// ("" with none).
func lastKey(t *testing.T, out string) string {
	t.Helper()
	st, err := journal.Read(out)
	if err != nil {
		t.Fatalf("journal: %v", err)
	}
	k := ""
	for _, r := range st.Records {
		if r.Type == "part" {
			k = string(r.Part.MaxKey)
		}
	}
	return k
}

// eligibleCerts counts the certificates with keys above K: those a resume
// replays.
func eligibleCerts(certs []ledgerCert, k string) int {
	n := 0
	for _, c := range certs {
		if c.open || c.ce > k {
			n++
		}
	}
	return n
}
