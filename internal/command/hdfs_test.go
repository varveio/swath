// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/shapes/shaperun"
	"github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/hdfs/hdfstest"
)

// TestHDFSResume: swath resume, replaying the recorded command, finishes an
// interrupted HDFS listing. What the first attempt could not read still
// makes the run partial, though it could be read by now. The NameNodes'
// addresses do not change.
func TestHDFSResume(t *testing.T) {
	t.Setenv(hdfs.TokenEnv, "")
	t.Setenv(hdfs.UserEnv, "alice")
	ns := hdfstest.New()
	ns.Add("/a/", "/a/x", "/b", "/c/", "/c/y", "/d")
	var refuse atomic.Bool
	refuse.Store(true)
	ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool {
		if r.Path != "/a" || !refuse.Load() {
			return false
		}
		hdfstest.Exception(w, http.StatusForbidden, "AccessControlException", "")
		return true
	}
	dir := filepath.Join(t.TempDir(), "ds")
	stderr := captureStderr(t)
	var out bytes.Buffer
	restore := faults.Set(func(p string) error {
		if p == "recorded" {
			return faults.ErrCrash
		}
		return nil
	})
	err := run(context.Background(), []string{"hdfs://ns1/", "--hdfs-namenode", "http://127.0.0.1:1", "--hdfs-namenode", ns.NameNode(t, 0).URL,
		"--workers", "1", "--part-max-rows", "2", "--part-interval", "0", "-o", dir}, &out, false)
	restore()
	if !errors.Is(err, faults.ErrCrash) {
		t.Fatalf("%v\n%s", err, stderr)
	}
	refuse.Store(false)
	if err := resume(context.Background(), []string{dir, "--hdfs-namenode", "http://127.0.0.1:2"}, &out); exitOf(err) != exitUsage {
		t.Errorf("resume from another NameNode: exit %d: %v", exitOf(err), err)
	}
	if err := resume(context.Background(), []string{dir}, &out); exitOf(err) != exitIncomplete || !strings.Contains(err.Error(), "1 entry could not be read") {
		t.Fatalf("resume: exit %d: %v\n%s", exitOf(err), err, stderr)
	}
	if keys, err := shaperun.DatasetKeys(dir); err != nil || !slices.Equal(keys, []string{"a/", "b", "c/", "c/y", "d"}) {
		t.Errorf("%q, %v", keys, err)
	}
}

// TestHDFSNamesUnreadable: a listing names the directories the user may not
// list, up to five, on stderr, and in its report; swath show -v names them from
// the dataset.
func TestHDFSNamesUnreadable(t *testing.T) {
	t.Setenv(hdfs.TokenEnv, "")
	t.Setenv(hdfs.UserEnv, "bob")
	ns := hdfstest.New()
	ns.Add("/a/", "/a/x", "/no1/", "/no2/", "/no3/", "/no4/", "/no5/", "/no6/")
	ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool {
		if !strings.HasPrefix(r.Path, "/no") {
			return false
		}
		hdfstest.Exception(w, http.StatusForbidden, "AccessControlException", "")
		return true
	}
	stderr := captureStderr(t)
	dir, report := filepath.Join(t.TempDir(), "ds"), filepath.Join(t.TempDir(), "report.json")
	err := run(context.Background(), []string{"hdfs://ns1/", "--hdfs-namenode", ns.NameNode(t, 0).URL, "-o", dir, "--report", report, "--no-progress"}, io.Discard, false)
	if exitOf(err) != exitIncomplete {
		t.Fatalf("exit %d: %v", exitOf(err), err)
	}
	if got := stderr.String(); !strings.Contains(got, "/no1: the user may not list it (AccessControlException)\n") || strings.Count(got, "the user may not list it") != unreadableShown {
		t.Errorf("stderr:\n%s", got)
	}
	if b, err := os.ReadFile(report); err != nil || !strings.Contains(string(b), `"/no6: the user may not list it (AccessControlException)"`) {
		t.Errorf("the report does not name them (%v)", err)
	}
	var out bytes.Buffer
	if err := show([]string{dir, "-v"}, &out); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); !strings.Contains(got, "unread    no1/ (") || !strings.Contains(got, "... and 1 more, all in the manifest\n") || strings.Contains(got, "no6/ (") {
		t.Errorf("show -v:\n%s", got)
	}
}

// TestHDFSDuUnreadable: swath du over HDFS marks the row of a directory the
// user may not list, whose figures are unknown, as it does a local one's.
func TestHDFSDuUnreadable(t *testing.T) {
	t.Setenv(hdfs.TokenEnv, "")
	t.Setenv(hdfs.UserEnv, "alice")
	ns := hdfstest.New()
	ns.Add("/a/", "/a/x", "/locked/", "/locked/y")
	ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool {
		if r.Path != "/locked" {
			return false
		}
		hdfstest.Exception(w, http.StatusForbidden, "AccessControlException", "")
		return true
	}
	captureStderr(t)
	var out bytes.Buffer
	err := runDu(context.Background(), []string{"hdfs://ns1/", "--hdfs-namenode", ns.NameNode(t, 0).URL, "--depth=1", "--format=tsv", "--no-stats", "--no-progress"}, &out)
	if exitOf(err) != exitIncomplete {
		t.Fatalf("exit %d: %v", exitOf(err), err)
	}
	got := map[string]string{} // each prefix's objects, directories and size
	for _, l := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		f := strings.Split(l, "\t")
		got[f[len(f)-1]] = strings.Join(f[2:5], " ")
	}
	if got["a/"] != "1 0 4" || got["locked/"] != `\N \N \N` {
		t.Errorf("figures %q:\n%s", got, out.String())
	}
}
