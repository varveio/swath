// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/shapes/shaperun"
	"github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/hdfs/hdfstest"
)

// The provider page saves only what is below the named directory, and a
// standby given first is no obstacle.
func TestDocsHDFSListing(t *testing.T) {
	const example = "swath list hdfs://analytics/data/ --hdfs-namenode http://nn1.example.com:9870 --hdfs-namenode http://nn2.example.com:9870 -o inventory"
	docBlock(t, "sources/hdfs.md", "hdfs-prefix", "sh", example+"\n")

	t.Chdir(t.TempDir())
	t.Setenv(hdfs.TokenEnv, "")
	t.Setenv(hdfs.UserEnv, "alice")
	ns := hdfstest.New()
	ns.Add("/data/", "/data/a/", "/data/a/f", "/data-old/", "/data-old/g")
	ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool {
		if r.NameNode == 0 {
			hdfstest.Exception(w, http.StatusForbidden, "StandbyException", "Operation category READ is not supported in state standby")
		}
		return r.NameNode == 0
	}
	command := strings.NewReplacer("http://nn1.example.com:9870", ns.NameNode(t, 0).URL, "http://nn2.example.com:9870", ns.NameNode(t, 1).URL).Replace(example)
	stderr := captureSyncStderr(t)
	if code := conclude(dispatch(t.Context(), strings.Fields(command)[1:], io.Discard)); code != 0 {
		t.Fatalf("example exited %d: %s", code, stderr)
	}
	if line, _, _ := strings.Cut(strings.TrimSpace(stderr.String()), "\n"); !strings.HasPrefix(line, "complete: 2 entries, 9 B in ") {
		t.Fatalf("unexpected closing line %q", line)
	}
	keys, err := shaperun.DatasetKeys("inventory")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"data/a/", "data/a/f"}; !slices.Equal(keys, want) {
		t.Fatalf("saved keys %q, want %q", keys, want)
	}
	asked, served := 0, map[string]bool{}
	for _, r := range ns.Requests() {
		if r.NameNode == 0 {
			asked++
		} else if r.Op == "LISTSTATUS_BATCH" {
			served[r.Path] = true
		}
	}
	if asked == 0 || !served["/data"] || !served["/data/a"] {
		t.Fatalf("the standby was asked %d times and the other NameNode listed %v, want both folders", asked, served)
	}
	// docs/format/schemas.md: du totals the dataset.
	var out strings.Builder
	if code := conclude(dispatch(t.Context(), []string{"du", "--from-dataset", "inventory", "--format", "tsv"}, &out)); code != 0 || !strings.Contains(out.String(), "total\t0\t1\t1\t9\t") {
		t.Fatalf("du --from-dataset: exit %d: %s%s", code, out.String(), stderr)
	}
}

// TestHDFSSecrets: neither a delegation token nor the user's name is in
// anything a run writes at its most verbose: stderr, the report, the
// manifest.
func TestHDFSSecrets(t *testing.T) {
	for _, env := range []string{hdfs.TokenEnv, hdfs.UserEnv} {
		t.Run(env, func(t *testing.T) {
			t.Chdir(t.TempDir())
			t.Setenv(hdfs.TokenEnv, "")
			t.Setenv(hdfs.UserEnv, "alice")
			t.Setenv(env, "TESTSECRET")
			ns := hdfstest.New()
			ns.Add("/a/", "/a/f")
			var failed atomic.Bool
			ns.Fault = func(w http.ResponseWriter, _ hdfstest.Request) bool { // a retry is logged too
				if failed.Swap(true) {
					return false
				}
				hdfstest.Exception(w, http.StatusServiceUnavailable, "RetriableException", "busy, TESTSECRET")
				return true
			}
			stderr := captureSyncStderr(t)
			args := []string{"list", "hdfs://ns1", "--hdfs-namenode", ns.TLSNameNode(t, 0).URL, "--no-verify-ssl", "-vv", "--log-format", "json", "-o", "ds", "--report", "report.json"}
			if code := conclude(dispatch(t.Context(), args, io.Discard)); code != 0 {
				t.Fatalf("exit %d: %s", code, stderr)
			}
			said := map[string]string{"stderr": stderr.String()}
			for _, name := range []string{"report.json", "ds/manifest.json", "ds/run.json"} {
				b, err := os.ReadFile(name)
				if err != nil {
					t.Fatal(err)
				}
				said[name] = string(b)
			}
			if !strings.Contains(said["stderr"], "LISTSTATUS_BATCH") && !strings.Contains(said["stderr"], "/webhdfs/v1") {
				t.Fatalf("no request is logged: %s", said["stderr"])
			}
			for where, text := range said {
				if i := strings.Index(text, "TESTSECRET"); i >= 0 {
					t.Errorf("%s: %s", where, text[max(0, i-200):i+10])
				}
			}
		})
	}
}
