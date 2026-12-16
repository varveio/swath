// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/hdfstest"
	"github.com/varveio/swath/reader"
)

const hdfsFixtures = "../importer/hdfsfsimage/testdata"

// TestImportHDFS imports each checked-in image with swath import, reads
// the published dataset back with the public reader and compares every
// row, in every column, with the WebHDFS walk of the same namespace.
func TestImportHDFS(t *testing.T) {
	for _, dir := range hdfstest.Dirs(t, hdfsFixtures, false) {
		t.Run(filepath.Base(dir), func(t *testing.T) { checkHDFSImport(t, dir, "") })
	}
}

// TestHDFSEmulatorImport is TestImportHDFS on the images in the directory
// SWATH_HDFS_EMULATOR names (scripts/ci/hdfs-local.sh OUTDIR).
func TestHDFSEmulatorImport(t *testing.T) {
	for _, dir := range hdfstest.Dirs(t, hdfsFixtures, true) {
		t.Run(filepath.Base(dir), func(t *testing.T) { checkHDFSImport(t, dir, "") })
	}
}

// TestImportHDFSPrefix imports a directory of the namespace: its
// subtree, keyed from the namespace root, scoped to it.
func TestImportHDFSPrefix(t *testing.T) {
	checkHDFSImport(t, filepath.Join(hdfsFixtures, "emulator", "plain"), "names/a/")
}

// checkHDFSImport imports dir's image below prefix in parts of a few
// rows and checks the dataset: its rows, its manifest's source, scope and
// origin, no listing time, and the report.
func checkHDFSImport(t *testing.T, dir, prefix string) {
	stderr := captureStderr(t)
	out := filepath.Join(t.TempDir(), "ds")
	args := []string{"import", "hdfs-fsimage", filepath.Join(dir, "fsimage"), "-o", out, "--hdfs-nameservice", "emu", "--hdfs-version-file", filepath.Join(dir, "VERSION"),
		"--part-size", "1", "-j", "3", "--report", "-"}
	if prefix != "" {
		args = append(args, "--prefix", prefix)
	}
	var stdout bytes.Buffer
	if err := dispatch(context.Background(), args, &stdout); err != nil {
		t.Fatalf("import: %v\n%s", err, stderr)
	}
	want := hdfstest.Want(t, dir, prefix)
	hdfstest.Compare(t, readHDFS(t, out), want)

	var rep struct {
		Kind     string          `json:"kind"`
		Rows     int64           `json:"rows"`
		Parts    int             `json:"parts"`
		SchemaID string          `json:"schema_id"`
		Cuts     string          `json:"cuts_file"`
		Origin   json.RawMessage `json:"origin"`
		HDFS     struct {
			Walk *struct {
				Ms int64 `json:"ms"`
			} `json:"walk"`
		} `json:"hdfs"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
		t.Fatalf("report: %v\n%s", err, stdout.String())
	}
	if rep.Kind != "hdfs-fsimage" || rep.Rows != int64(len(want)) || rep.Parts < 2 || rep.SchemaID != "swath/hdfs-entries/v1" || rep.Cuts != "written" || rep.HDFS.Walk == nil {
		t.Fatalf("report %s", stdout.String())
	}
	if !strings.Contains(stderr.String(), "swath: imported ") {
		t.Fatalf("stderr: %s", stderr)
	}
	b, err := os.ReadFile(filepath.Join(out, dataset.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Extensions struct {
			Swath struct {
				Source   map[string]string `json:"source"`
				Scope    map[string]string `json:"scope"`
				Coverage map[string]any    `json:"coverage"`
				Origin   map[string]any    `json:"origin"`
			} `json:"swath"`
		} `json:"extensions"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	x := m.Extensions.Swath
	wantURI, wantScope := "hdfs://emu", "whole"
	if prefix != "" {
		wantURI, wantScope = "hdfs://emu/"+prefix, "prefix"
	}
	_, started := x.Coverage["listing_started_at"]
	_, finished := x.Coverage["listing_finished_at"]
	if x.Source["kind"] != "hdfs" || x.Source["uri"] != wantURI || x.Scope["kind"] != wantScope || x.Coverage["complete"] != true || started || finished {
		t.Fatalf("manifest source %v scope %v coverage %v", x.Source, x.Scope, x.Coverage)
	}
	if o := x.Origin; o["kind"] != "hdfs-fsimage" || o["image"] != "fsimage" || o["cluster_id"] == nil || len(o["image_sha256"].(string)) != 64 {
		t.Fatalf("origin %v", o)
	}
	var reported map[string]any
	if err := json.Unmarshal(rep.Origin, &reported); err != nil || len(reported) != len(x.Origin) {
		t.Fatalf("the report's origin %s is not the manifest's %v", rep.Origin, x.Origin)
	}
	var shown bytes.Buffer
	if err := show([]string{out}, &shown); err != nil {
		t.Fatal(err)
	}
	imported := fmt.Sprintf("\n  imported  from an HDFS image at transaction %.0f\n", x.Origin["transaction_id"])
	if s := shown.String(); !strings.Contains(s, imported) || strings.Contains(s, "listed") || !strings.Contains(s, " entries") {
		t.Fatalf("show:\n%s", s)
	}
}

// readHDFS is the dataset in dir read with the public reader, its schema
// and parts checked.
func readHDFS(t *testing.T, dir string) []hdfstest.Row {
	t.Helper()
	return readHDFSAt(t, dir, "")
}

// readHDFSAt is readHDFS of the snapshot of dir whose manifest's SHA-256
// is version ("" for the dataset's own manifest).
func readHDFSAt(t *testing.T, dir, version string) []hdfstest.Row {
	t.Helper()
	ctx := context.Background()
	var d *reader.Dataset
	var err error
	if version == "" {
		d, err = reader.OpenDir(ctx, dir, seekparquet.OpenOptions{})
	} else {
		d, err = reader.OpenDirSnapshot(ctx, dir, version, seekparquet.OpenOptions{})
	}
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.CheckSchema(ctx); err != nil {
		t.Fatalf("CheckSchema: %v", err)
	}
	if err := d.SeekParquet().Verify(ctx, nil); err != nil {
		t.Fatalf("Verify: %v", err)
	}
	spec, _ := reader.Schema(reader.HDFSEntriesV1)
	var out []hdfstest.Row
	err = d.SeekParquet().Scan(ctx, seekparquet.Query{Columns: spec.ColumnNames()}, nil, func(b *seekparquet.Batch) error {
		for i := range b.Len() {
			e, err := reader.DecodeHDFSEntry(b.Row(i))
			if err != nil {
				return err
			}
			r := hdfstest.Row{Key: string(e.Key), Kind: e.Kind, Size: e.Size, Mtime: e.LastModified.UnixMicro(), Mode: e.Mode,
				Owner: e.Owner, Group: e.Group, Replication: e.Replication, Blocks: e.BlockCount, Inode: e.Inode}
			if e.AccessedAt != nil {
				at := e.AccessedAt.UnixMicro()
				r.Atime = &at
			}
			if e.LinkTarget != nil {
				l := string(*e.LinkTarget)
				r.Link = &l
			}
			out = append(out, r)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestImportHDFSRefusals: an image the decoder does not read, a missing
// nameservice, an image that is no local file and another kind's flag
// are refused before anything is published; the command lines among them
// as usage errors.
func TestImportHDFSRefusals(t *testing.T) {
	captureStderr(t)
	img := fsimagetest.Sample(fsimagetest.Options{})
	img.EditSummary = func(s *fsimagetest.Summary) { s.Codec = "org.apache.hadoop.io.compress.SnappyCodec" }
	snappy := filepath.Join(t.TempDir(), "fsimage")
	if _, err := img.WriteFile(snappy); err != nil {
		t.Fatal(err)
	}
	good := filepath.Join(t.TempDir(), "fsimage")
	if _, err := fsimagetest.Sample(fsimagetest.Options{}).WriteFile(good); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "ds")
	for _, c := range []struct {
		args  []string
		usage bool
		want  string
	}{
		{[]string{snappy, "--hdfs-nameservice", "ns"}, false, "dfs.image.compress=false"},
		{[]string{good}, true, "--hdfs-nameservice NAME is required"},
		{[]string{good, "--hdfs-nameservice", "n s"}, true, "nameservice"},
		{[]string{good, "--hdfs-nameservice", "ns", "--prefix", "nope/"}, false, "names no directory"},
		{[]string{good, "--hdfs-nameservice", "ns", "-o", "s3://bkt/ds", "--overwrite"}, true, "--overwrite: replacing a dataset in a bucket is not supported"},
		{[]string{"s3://bkt/fsimage", "--hdfs-nameservice", "ns"}, true, "the image is a file on local disk, not a URL"},
		{[]string{good, "--hdfs-nameservice", "ns", "--mode", "range"}, true, "unknown flag --mode"},
	} {
		err := dispatch(context.Background(), append([]string{"import", "hdfs-fsimage", "-o", out, "-q"}, c.args...), &bytes.Buffer{})
		var u usageError
		if err == nil || errors.As(err, &u) != c.usage || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%q: %v, want a usage error %t saying %q", c.args, err, c.usage, c.want)
		}
		if _, err := os.Stat(out); !os.IsNotExist(err) {
			t.Fatalf("%q: left %s", c.args, out)
		}
	}
}

// TestImportSourceRefused: a local SOURCE that does not exist is refused
// by the kind as such, by the name it gives it, and reported; a URL as the
// image, credentials and all, is a usage error that shows no credential
// and writes no report.
func TestImportSourceRefused(t *testing.T) {
	stderr := captureStderr(t)
	out := filepath.Join(t.TempDir(), "ds")
	for kind, args := range map[string][]string{
		"hdfs-fsimage": {filepath.Join(t.TempDir(), "fsimage_typo"), "--hdfs-nameservice", "ns"},
		"s3-inventory": {filepath.Join(t.TempDir(), "manifest_typo.json")},
	} {
		report := filepath.Join(t.TempDir(), "r.json")
		err := dispatch(context.Background(), append([]string{"import", kind, "-o", out, "-q", "--report", report}, args...), &bytes.Buffer{})
		var u usageError
		operand := map[string]string{"hdfs-fsimage": "IMAGE: ", "s3-inventory": "SOURCE: "}[kind]
		if !errors.Is(err, os.ErrNotExist) || errors.As(err, &u) || !strings.HasPrefix(err.Error(), operand) {
			t.Errorf("%s: a missing local source: %v", kind, err)
		}
		if b, rerr := os.ReadFile(report); rerr != nil || !strings.Contains(string(b), `"kind": "`+kind+`"`) {
			t.Errorf("%s: a missing local source: report %s (%v)", kind, b, rerr)
		}
	}
	report := filepath.Join(t.TempDir(), "r.json")
	err := dispatch(context.Background(), []string{"import", "hdfs-fsimage", "s3://user:secret@bkt/fsimage", "-o", out, "-q", "--hdfs-nameservice", "ns", "--report", report}, &bytes.Buffer{})
	var u usageError
	if !errors.As(err, &u) || strings.Contains(err.Error(), "secret") || strings.Contains(stderr.String(), "secret") {
		t.Errorf("an S3 URL as the image: %v\n%s", err, stderr)
	}
	if _, err := os.Stat(report); !os.IsNotExist(err) {
		t.Errorf("an S3 URL as the image: a report was written (%v)", err)
	}
}
