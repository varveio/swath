// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/hdfstest"
	lst "github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/refresh"
	"github.com/varveio/swath/source/hdfs"
)

// WebHDFSEnv names the HTTP address of a NameNode serving, quiesced, the
// namespace of one variant under hdfstest.EmulatorEnv: what
// scripts/ci/hdfs-local.sh hands its HDFS_LIVE_HOOK.
const WebHDFSEnv = "SWATH_HDFS_WEBHDFS"

// TestHDFSEmulatorLive lists the live namespace with swath list and
// imports its image with swath import, and compares the two datasets row
// by row, in every column: equal but for blocks, which the live listing
// writes null. It compares the listing with the oracle, live-listing.jsonl,
// too, and the manifests' sources, for the whole namespace and a
// directory. The listing's requests are exactly a LISTSTATUS_BATCH per
// page of each directory, dfs.ls.limit entries a page, a GETFILESTATUS
// for the root and for each name holding U+FFFD, and the NameNode's /jmx.
func TestHDFSEmulatorLive(t *testing.T) {
	url := os.Getenv(WebHDFSEnv)
	if url == "" {
		t.Skip("set " + WebHDFSEnv + " and " + hdfstest.EmulatorEnv + " (scripts/ci/hdfs-local.sh with HDFS_LIVE_HOOK)")
	}
	dirs := hdfstest.Dirs(t, hdfsFixtures, true)
	first := listHDFS(t, url, "")
	var dir string
	for _, d := range dirs {
		if versionBlockPool(t, d) == first.blockPool {
			dir = d
		}
	}
	if dir == "" {
		t.Fatalf("no variant under %s has the block pool %s the NameNode at %s serves", os.Getenv(hdfstest.EmulatorEnv), first.blockPool, url)
	}
	t.Logf("variant %s", filepath.Base(dir))
	for _, prefix := range []string{"", "names/"} {
		t.Run("scope="+prefix, func(t *testing.T) {
			live := first
			if prefix != "" {
				live = listHDFS(t, url, prefix)
			}
			imported := importHDFS(t, dir, prefix)
			got, want := readHDFS(t, live.out), readHDFS(t, imported)
			if len(got) != len(want) {
				t.Fatalf("listed %d rows, imported %d", len(got), len(want))
			}
			for i := range got {
				if got[i].Blocks != nil {
					t.Fatalf("listed row %s: blocks not null", got[i])
				}
				g := got[i]
				g.Blocks = want[i].Blocks
				if g.String() != want[i].String() {
					t.Fatalf("row %d:\n listed   %s\n imported %s", i, got[i], want[i])
				}
			}
			oracle := hdfstest.Want(t, dir, prefix)
			for i := range oracle {
				oracle[i].Blocks = nil
			}
			hdfstest.Compare(t, got, oracle)
			if ls, im := manifestSource(t, live.out), manifestSource(t, imported); ls != im {
				t.Fatalf("listed source %+v, imported %+v", ls, im)
			}
			pages, checks := hdfsRequests(t, dir, prefix)
			v := live.counters
			// The attempts: the pages, the root's status and the U+FFFD
			// checks, and the one NameNode's /jmx.
			t.Logf("%d rows; %d requests: %d LISTSTATUS_BATCH, %d GETFILESTATUS (%d U+FFFD checks), 1 JMX, %d retries",
				len(got), v["attempts"], v["tree.pages"], v["attempts"]-v["tree.pages"]-1, v["hdfs.replacement_char_checks"], v["retries"])
			if want := pages + 1 + checks + 1; v["tree.pages"] != pages || v["hdfs.replacement_char_checks"] != checks || v["attempts"] != want || v["retries"] != 0 {
				t.Fatalf("pages %d, U+FFFD checks %d, attempts %d, retries %d: want %d, %d, %d, none",
					v["tree.pages"], v["hdfs.replacement_char_checks"], v["attempts"], v["retries"], pages, checks, want)
			}
		})
	}
}

// WritableEnv, set, says the NameNode under WebHDFSEnv has left safemode
// and may be changed: TestHDFSEmulatorRefresh then changes the namespace,
// its last step, which ends what the NameNode can be compared with.
const WritableEnv = "SWATH_HDFS_WRITABLE"

// TestHDFSEmulatorRefresh refreshes deep/ of an import of the live
// namespace's image, given its block pool (--hdfs-blockpool-id), through
// the NameNode: the new version's rows are the import's, but for blocks,
// null in the replaced ranges (deep and every key under deep/). An import
// given another block pool is refused. The refreshed version takes a
// refresh of link/, whose symbolic links stay links; a refresh of the link
// link/to-dir/ is refused, and a lookup at or through a link follows
// none. With
// WritableEnv it then makes a directory under deep/ over WebHDFS and
// refreshes again: the rows change in that range alone, by the new
// directory and its parent's modification time.
func TestHDFSEmulatorRefresh(t *testing.T) {
	url := os.Getenv(WebHDFSEnv)
	if url == "" {
		t.Skip("set " + WebHDFSEnv + " and " + hdfstest.EmulatorEnv + " (scripts/ci/hdfs-local.sh with HDFS_LIVE_HOOK)")
	}
	ctx := context.Background()
	bp := listHDFS(t, url, "deep/").blockPool
	var dir string
	for _, d := range hdfstest.Dirs(t, hdfsFixtures, true) {
		if versionBlockPool(t, d) == bp {
			dir = d
		}
	}
	if dir == "" {
		t.Fatalf("no variant has the block pool %s", bp)
	}
	src, err := hdfs.Open(ctx, "emu", hdfs.Options{NameNodes: []string{url}, User: "hadoop"})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	prepare := func(ds, base, prefix string) (refresh.Result, error) {
		return refresh.Prepare(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: base, Prefix: []byte(prefix), Workers: 4})
	}
	// same checks that the rows of version of ds are the import's, but
	// for blocks, null in the ranges refreshes of prefixes replaced, and
	// returns how many rows the last restated.
	var imported []hdfstest.Row // the import's, below
	same := func(ds, version string, prefixes ...string) (n int) {
		t.Helper()
		refreshed := readHDFSAt(t, ds, version)
		if len(imported) != len(refreshed) {
			t.Fatalf("refreshed %d rows, imported %d", len(refreshed), len(imported))
		}
		in := func(k, prefix string) bool {
			return k == strings.TrimSuffix(prefix, "/") || strings.HasPrefix(k, prefix)
		}
		for i := range refreshed {
			r := refreshed[i]
			if slices.ContainsFunc(prefixes, func(p string) bool { return in(r.Key, p) }) {
				if r.Blocks != nil {
					t.Fatalf("refreshed row %s: blocks not null", r)
				}
				r.Blocks = imported[i].Blocks
			}
			if in(r.Key, prefixes[len(prefixes)-1]) {
				n++
			}
			if r.String() != imported[i].String() {
				t.Fatalf("row %d:\n refreshed %s\n imported  %s", i, refreshed[i], imported[i])
			}
		}
		return n
	}

	other := importHDFS(t, dir, "", "--hdfs-blockpool-id", "BP-1-127.0.0.1-1")
	if _, err := prepare(other, manifestSHA256(t, other), "deep/"); !errors.Is(err, refresh.ErrIncompatibleDataset) || !strings.Contains(err.Error(), "block pool") {
		t.Fatalf("an import of another block pool: %v", err)
	}

	ds := importHDFS(t, dir, "", "--hdfs-blockpool-id", bp)
	imported = readHDFS(t, ds)
	res, err := prepare(ds, manifestSHA256(t, ds), "deep/")
	if err != nil {
		t.Fatal(err)
	}
	n := same(ds, res.ManifestSHA256, "deep/")
	t.Logf("variant %s: %d of %d rows restated, %d entries read", filepath.Base(dir), n, len(imported), res.Summary.Entries)
	refreshed := readHDFSAt(t, ds, res.ManifestSHA256)

	// The refreshed version keeps the import's origin, and so takes a
	// second refresh.
	links, err := prepare(ds, res.ManifestSHA256, "link/")
	if err != nil {
		t.Fatalf("a second refresh: %v", err)
	}
	if n := same(ds, links.ManifestSHA256, "deep/", "link/"); n != 4 {
		t.Fatalf("refresh of link/ restated %d rows, want link and its 3 symbolic links", n)
	}
	if _, err := prepare(ds, res.ManifestSHA256, "link/to-dir/"); !errors.Is(err, refresh.ErrIncompleteWalk) {
		t.Fatalf("a refresh of a symbolic link to a directory: %v", err)
	}
	for key, want := range map[string]lst.LookupState{"link/to-dir": lst.LookupPresent, "link/dangling": lst.LookupPresent,
		"link/to-dir/": lst.LookupAbsent, "link/to-dir/d01": lst.LookupAbsent} {
		r, err := src.Lookup(ctx, []byte(key))
		if err != nil || r.State != want || want == lst.LookupPresent && r.Entry.Kind != lst.KindSymlink {
			t.Fatalf("lookup %s: %+v, %v", key, r, err)
		}
	}

	if os.Getenv(WritableEnv) == "" {
		return
	}
	mkdir, err := http.NewRequestWithContext(ctx, http.MethodPut, url+"/webhdfs/v1/deep/d01/swath-refresh?op=MKDIRS&user.name=hadoop", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(mkdir)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("MKDIRS: %s", resp.Status)
	}
	again, err := prepare(ds, res.ManifestSHA256, "deep/")
	if err != nil {
		t.Fatal(err)
	}
	before, after := map[string]string{}, map[string]string{}
	for _, r := range refreshed {
		before[r.Key] = r.String()
	}
	for _, r := range readHDFSAt(t, ds, again.ManifestSHA256) {
		after[r.Key] = r.String()
	}
	var changed []string
	for k, v := range after {
		if before[k] != v {
			changed = append(changed, k)
		}
	}
	for k := range before {
		if _, ok := after[k]; !ok {
			changed = append(changed, k)
		}
	}
	slices.Sort(changed)
	if want := []string{"deep/d01/", "deep/d01/swath-refresh/"}; !slices.Equal(changed, want) {
		t.Fatalf("changed rows %q, want %q", changed, want)
	}
}

// manifestSHA256 is the SHA-256 of dir's manifest.json, which names its
// first snapshot.
func manifestSHA256(t *testing.T, dir string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, dataset.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

// liveHDFS is a swath list of the emulator's namespace: its dataset and
// what its report says.
type liveHDFS struct {
	out       string
	blockPool string
	counters  map[string]int64
}

// listHDFS lists hdfs://emu/prefix through the NameNode at url.
func listHDFS(t *testing.T, url, prefix string) liveHDFS {
	t.Helper()
	stderr := captureStderr(t)
	tmp := t.TempDir()
	l := liveHDFS{out: filepath.Join(tmp, "ds")}
	report := filepath.Join(tmp, "report.json")
	// As the namespace's superuser, who reads every directory (the oracle's walk did).
	args := []string{"list", "hdfs://emu/" + prefix, "--hdfs-namenode", url, "--hdfs-user", "hadoop", "-o", l.out, "--report", report}
	if err := dispatch(context.Background(), args, &bytes.Buffer{}); err != nil {
		t.Fatalf("list: %v\n%s", err, stderr)
	}
	var rep struct {
		Diagnostics struct {
			Source struct {
				Stats struct {
					NameNodes []struct {
						BlockPool string `json:"blockpool_id"`
					} `json:"namenodes"`
					Counters struct {
						Values map[string]int64 `json:"values"`
					} `json:"counters"`
				} `json:"stats"`
			} `json:"source"`
		} `json:"diagnostics"`
	}
	b, err := os.ReadFile(report)
	if err == nil {
		err = json.Unmarshal(b, &rep)
	}
	if err != nil {
		t.Fatal(err)
	}
	st := rep.Diagnostics.Source.Stats
	if len(st.NameNodes) != 1 || st.NameNodes[0].BlockPool == "" {
		t.Fatalf("report's NameNodes %+v", st.NameNodes)
	}
	l.blockPool, l.counters = st.NameNodes[0].BlockPool, st.Counters.Values
	return l
}

// importHDFS imports dir's image below prefix as nameservice emu, with
// flags.
func importHDFS(t *testing.T, dir, prefix string, flags ...string) string {
	t.Helper()
	stderr := captureStderr(t)
	out := filepath.Join(t.TempDir(), "ds")
	args := append([]string{"import", "hdfs-fsimage", filepath.Join(dir, "fsimage"), "-o", out, "--hdfs-nameservice", "emu"}, flags...)
	if prefix != "" {
		args = append(args, "--prefix", prefix)
	}
	if err := dispatch(context.Background(), args, &bytes.Buffer{}); err != nil {
		t.Fatalf("import: %v\n%s", err, stderr)
	}
	return out
}

// versionBlockPool is the blockpoolID of dir's VERSION file.
func versionBlockPool(t *testing.T, dir string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "VERSION"))
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(b)) {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "blockpoolID="); ok {
			return v
		}
	}
	t.Fatalf("%s/VERSION has no blockpoolID", dir)
	return ""
}

// datasetSource is what a manifest says of its dataset's source and scope.
type datasetSource struct{ Kind, URI, Container, Scope, Prefix string }

func manifestSource(t *testing.T, dir string) datasetSource {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, dataset.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Extensions struct {
			Swath struct {
				Source map[string]string `json:"source"`
				Scope  map[string]string `json:"scope"`
			} `json:"swath"`
		} `json:"extensions"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	x := m.Extensions.Swath
	return datasetSource{x.Source["kind"], x.Source["uri"], x.Source["container"], x.Scope["kind"], x.Scope["prefix"]}
}

// hdfsRequests are the LISTSTATUS_BATCH pages a walk of the directory
// keyed prefix takes by live-listing.jsonl (each directory's children
// over dfs.ls.limit, rounded up, an empty directory one page), and the
// names in it holding U+FFFD.
func hdfsRequests(t *testing.T, dir, prefix string) (pages, checks int64) {
	t.Helper()
	var m struct {
		Settings map[string]string `json:"settings"`
	}
	b, err := os.ReadFile(filepath.Join(dir, "meta.json"))
	if err == nil {
		err = json.Unmarshal(b, &m)
	}
	if err != nil {
		t.Fatal(err)
	}
	limit := int64(1000)
	if s, ok := m.Settings["dfs.ls.limit"]; ok {
		if limit, err = strconv.ParseInt(s, 10, 64); err != nil {
			t.Fatal(err)
		}
	}
	f, err := os.Open(filepath.Join(dir, "live-listing.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	root := "/" + strings.TrimSuffix(prefix, "/")
	s := bufio.NewScanner(f)
	s.Buffer(nil, 1<<20)
	for s.Scan() {
		var r struct {
			Path     string `json:"path"`
			Type     string `json:"type"`
			Children int64  `json:"children"`
		}
		if err := json.Unmarshal(s.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		in := r.Path == root || strings.HasPrefix(r.Path, strings.TrimSuffix(root, "/")+"/")
		if !in {
			continue
		}
		if r.Type == "DIRECTORY" {
			pages += max(1, (r.Children+limit-1)/limit)
		}
		if r.Path != root && strings.ContainsRune(r.Path[strings.LastIndexByte(r.Path, '/'):], '\uFFFD') {
			checks++
		}
	}
	if err := s.Err(); err != nil {
		t.Fatal(err)
	}
	return pages, checks
}
