// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package dataset

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/reader"
)

func part(i int, lo, hi string, n int64) Part {
	return Part{Path: TempPath("/x", i), PartInfo: PartInfo{MinKey: Key(lo), MaxKey: Key(hi), Rows: n}}
}

func TestCheck(t *testing.T) {
	if err := Check([]Part{part(0, "a", "c", 2), part(1, "d", "f", 3)}, 5); err != nil {
		t.Fatal(err)
	}
	for name, parts := range map[string][]Part{
		"overlap":  {part(0, "a", "d", 2), part(1, "d", "f", 3)},
		"gap":      {part(0, "a", "c", 2), part(2, "d", "f", 3)},
		"rowcount": {part(0, "a", "c", 2), part(1, "d", "f", 2)},
		"inverted": {part(0, "c", "a", 2), part(1, "d", "f", 3)},
	} {
		var ie *InvariantError
		if err := Check(parts, 5); !errors.As(err, &ie) {
			t.Errorf("%s: gate passed", name)
		}
	}
}

func touch(t *testing.T, p string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func exists(t *testing.T, paths ...string) {
	t.Helper()
	for _, p := range paths {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("%s should survive: %v", p, err)
		}
	}
}

const id = "swath/local-entries/v0"

func TestPrepareNeverDeletesTheTree(t *testing.T) {
	T := t.TempDir()
	src := filepath.Join(T, "src")
	keep := filepath.Join(src, "keep", "file.txt")
	touch(t, keep)
	for name, tc := range map[string]struct {
		out     string
		replace bool
		want    error
	}{
		"ancestor":            {T, true, ErrOutIsRoot},
		"root":                {src, true, ErrOutIsRoot},
		"inside, new":         {filepath.Join(src, "out"), true, ErrInsideRoot},
		"inside, not empty":   {filepath.Join(src, "keep"), false, ErrNotEmpty},
		"foreign, replace":    {filepath.Join(T, "foreign"), true, ErrNotDataset},
		"foreign, no replace": {filepath.Join(T, "foreign"), false, ErrNotEmpty},
	} {
		touch(t, filepath.Join(T, "foreign", "precious.txt"))
		err := Prepare(tc.out, src, id, tc.replace)
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
		if strings.HasPrefix(name, "inside") && !errors.Is(err, ErrInsideRoot) {
			t.Errorf("%s: err = %v, not %v: --overwrite would be refused", name, err, ErrInsideRoot)
		}
		exists(t, keep, filepath.Join(T, "foreign", "precious.txt"))
	}
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(T, alias); err == nil {
		if err := Prepare(T, filepath.Join(alias, "src"), id, true); !errors.Is(err, ErrOutIsRoot) {
			t.Errorf("ancestor via alias: %v", err)
		}
		exists(t, keep)
	}
}

func TestReplaceRemovesOnlyOwnEntries(t *testing.T) {
	out := filepath.Join(t.TempDir(), "ds")
	for _, f := range []string{"data/part-00000.parquet", ManifestName, legacySuccess, legacySymlink, ".swath/journal", ".swath/lock", "notes.txt"} {
		touch(t, filepath.Join(out, f))
	}
	if err := Prepare(out, t.TempDir(), id, true); err != nil {
		t.Fatal(err)
	}
	exists(t, filepath.Join(out, "notes.txt"), filepath.Join(out, DataDir), filepath.Join(out, ".swath/lock"))
	for _, gone := range []string{"data/part-00000.parquet", ManifestName, legacySuccess, legacySymlink, ".swath/journal"} {
		if _, err := os.Stat(filepath.Join(out, gone)); !os.IsNotExist(err) {
			t.Errorf("%s survived", gone)
		}
	}
}

// TestPublishFailureLeavesNoManifest: the manifest is the commit; a failed
// publication has none.
func TestPublishFailureLeavesNoManifest(t *testing.T) {
	out := t.TempDir()
	touch(t, filepath.Join(out, DataDir, "x"))
	touch(t, TempPath(out, 0))
	// A non-empty directory where manifest.json goes makes the commit fail.
	touch(t, filepath.Join(out, ManifestName, "blocker"))
	err := Publish(out, Meta{SchemaID: id}, []Part{{Path: TempPath(out, 0), PartInfo: PartInfo{Rows: 1, MinKey: "a", MaxKey: "a"}}}, nil)
	if err == nil {
		t.Fatal("publish succeeded")
	}
	if Committed(out) {
		t.Fatal("a failed publish committed")
	}
}

// TestOverwriteRemovesTheCommitFirst (review item 43): --overwrite
// is a destructive replacement, and its first durable step is to remove the
// previous dataset's commit record: a crash part way through the removal
// leaves a directory with no dataset (and its old parts), never a manifest
// naming parts already removed. Before, data/ went first.
func TestOverwriteRemovesTheCommitFirst(t *testing.T) {
	out := filepath.Join(t.TempDir(), "ds")
	for _, f := range []string{"data/part-00000.parquet", ManifestName, legacySuccess, ".swath/lock"} {
		touch(t, filepath.Join(out, f))
	}
	restore := faults.Set(func(p string) error {
		if p == "overwrite-uncommitted" {
			return faults.ErrCrash
		}
		return nil
	})
	err := Prepare(out, t.TempDir(), id, true)
	restore()
	if !errors.Is(err, faults.ErrCrash) {
		t.Fatalf("the crash point was not reached: %v", err)
	}
	if Committed(out) {
		t.Fatal("the manifest outlived the start of the overwrite")
	}
	if _, err := os.Stat(filepath.Join(out, legacySuccess)); !os.IsNotExist(err) {
		t.Fatal("the earlier layout's commit marker outlived the start of the overwrite")
	}
	exists(t, filepath.Join(out, "data/part-00000.parquet"))
}

// TestOverwriteInterruptedUnjournaled: an unjournaled run (a local
// listing) stopped before its commit leaves data/, error.json and the
// output lock; --overwrite replaces that output (the lock and the outcome
// file are this tool's marks), where before it refused it as not a
// dataset while swath resume found nothing to resume. data/ without a mark
// of ours is still refused.
func TestOverwriteInterruptedUnjournaled(t *testing.T) {
	out := t.TempDir()
	for _, d := range []string{DataDir, Workspace} {
		if err := os.MkdirAll(filepath.Join(out, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	os.WriteFile(filepath.Join(out, DataDir, "part-00000.parquet"), []byte("x"), 0o644)
	os.WriteFile(filepath.Join(out, ErrorName), []byte(`{"class":"deadline"}`), 0o644)
	os.WriteFile(filepath.Join(out, Workspace, LockName), nil, 0o644)
	if Resumable(out) {
		t.Fatal("an unjournaled run reads as resumable")
	}
	if err := Prepare(out, "", "swath/local-files/v1", true); err != nil {
		t.Fatalf("overwrite: %v", err)
	}
	if _, err := os.Stat(filepath.Join(out, ErrorName)); !os.IsNotExist(err) {
		t.Fatal("error.json kept")
	}
	foreign := t.TempDir()
	os.MkdirAll(filepath.Join(foreign, DataDir), 0o755)
	if err := Prepare(foreign, "", "swath/local-files/v1", true); !errors.Is(err, ErrNotDataset) {
		t.Fatalf("data/ without a mark of ours: %v, want ErrNotDataset", err)
	}
}

// TestOverwriteRefusesFormat2: --overwrite replaces a current SeekParquet
// dataset of the run's schema, but refuses a format 2 dataset of builds from
// 2026-11-05 to 2026-11-08 of the same schema id, even beside a journal, and
// leaves it as it was.
func TestOverwriteRefusesFormat2(t *testing.T) {
	const schemaID = "swath/s3-objects/v1"
	current := t.TempDir()
	touch(t, filepath.Join(current, DataDir, PartName(0)))
	os.WriteFile(filepath.Join(current, ManifestName), []byte(`{"format":"`+seekparquet.Format+`","format_version":0,"draft_revision":1,"schema_id":"`+schemaID+`"}`), 0o644)
	if _, err := Usable(current, "", schemaID, true); err != nil {
		t.Fatalf("current dataset: %v", err)
	}
	old := t.TempDir()
	manifest := []byte(`{"format":"swath-dataset","format_version":2,"schema_id":"` + schemaID + `","coverage":{"complete":true},"parts":[]}`)
	part := filepath.Join(old, DataDir, PartName(0))
	touch(t, part)
	touch(t, filepath.Join(old, JournalDir, "journal"))
	if err := os.WriteFile(filepath.Join(old, ManifestName), manifest, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := Prepare(old, "", schemaID, true); !errors.Is(err, ErrNotDataset) {
		t.Fatalf("format 2 dataset: %v, want ErrNotDataset", err)
	}
	if b, err := os.ReadFile(filepath.Join(old, ManifestName)); err != nil || !bytes.Equal(b, manifest) {
		t.Fatalf("manifest changed: %q, %v", b, err)
	}
	for _, kept := range []string{part, filepath.Join(old, JournalDir, "journal")} {
		if _, err := os.Stat(kept); err != nil {
			t.Fatalf("%s: %v", kept, err)
		}
	}
}

// TestOverwriteRefusesOtherSchema: --overwrite refuses a dataset of another
// schema, naming both, whatever its run left beside it, and leaves it as it was.
func TestOverwriteRefusesOtherSchema(t *testing.T) {
	const have, want = "swath/local-entries/v1", "swath/s3-objects/v1"
	for _, mark := range []string{"", filepath.Join(Workspace, LockName), filepath.Join(JournalDir, "journal"), ErrorName, legacySuccess} {
		out := t.TempDir()
		part, manifest := filepath.Join(out, DataDir, PartName(0)), filepath.Join(out, ManifestName)
		touch(t, part)
		if mark != "" {
			touch(t, filepath.Join(out, mark))
		}
		if err := os.WriteFile(manifest, []byte(`{"format":"`+seekparquet.Format+`","format_version":0,"draft_revision":1,"schema_id":"`+have+`"}`), 0o644); err != nil {
			t.Fatal(err)
		}
		err := Prepare(out, "", want, true)
		if !errors.Is(err, ErrNotDataset) || !strings.Contains(err.Error(), have) || !strings.Contains(err.Error(), want) {
			t.Errorf("beside %q: %v, want ErrNotDataset naming %s and %s", mark, err, have, want)
		}
		for _, kept := range []string{part, manifest} {
			if _, err := os.Stat(kept); err != nil {
				t.Errorf("beside %q: %v", mark, err)
			}
		}
	}
}

// TestOverwriteRefusesUnreadManifest: --overwrite refuses, with the error, an
// output whose manifest cannot be read, though an interrupted run's marks are
// beside it: what dataset it holds is not known.
func TestOverwriteRefusesUnreadManifest(t *testing.T) {
	for name, unread := range map[string]func(t *testing.T, manifest string){
		"a directory": func(t *testing.T, manifest string) {
			if err := os.Mkdir(manifest, 0o755); err != nil {
				t.Fatal(err)
			}
		},
		"no permission": func(t *testing.T, manifest string) {
			if err := os.WriteFile(manifest, []byte("{}"), 0); err != nil {
				t.Fatal(err)
			}
			if _, err := os.ReadFile(manifest); err == nil {
				t.Skip("the file's mode does not keep this user from reading it")
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			out := t.TempDir()
			part, manifest := filepath.Join(out, DataDir, PartName(0)), filepath.Join(out, ManifestName)
			touch(t, part)
			touch(t, filepath.Join(out, Workspace, LockName))
			unread(t, manifest)
			err := Prepare(out, "", "swath/s3-objects/v1", true)
			var pe *os.PathError
			if !errors.As(err, &pe) || pe.Path != manifest {
				t.Errorf("%v, want the error of reading %s", err, manifest)
			}
			for _, kept := range []string{part, manifest} {
				if _, err := os.Stat(kept); err != nil {
					t.Error(err)
				}
			}
		})
	}
}

// TestManaged: a directory is this tool's by its lock, its journal or a
// manifest that parses as this tool's (format and the swath extension's
// coverage); an unrelated data/ beside a _SUCCESS, another tool's manifest
// with a schema id, or an earlier build's format 2 manifest, is not.
func TestManaged(t *testing.T) {
	for _, tc := range []struct {
		name  string
		files map[string]string
		want  bool
	}{
		{"empty", nil, false},
		{"_SUCCESS beside data/", map[string]string{legacySuccess: "", DataDir + "/x": ""}, false},
		{"data/ alone", map[string]string{DataDir + "/x": ""}, false},
		{"another tool's manifest with a schema id", map[string]string{ManifestName: `{"schema_id":"other/v1"}`}, false},
		{"a schemaId manifest", map[string]string{ManifestName: `{"schemaId":"other"}`}, false},
		{"our format, no coverage", map[string]string{ManifestName: `{"format":"` + seekparquet.Format + `","extensions":{"swath":{}}}`}, false},
		{"our format, null coverage", map[string]string{ManifestName: `{"format":"` + seekparquet.Format + `","extensions":{"swath":{"coverage":null}}}`}, false},
		{"our format, coverage outside the extension", map[string]string{ManifestName: `{"format":"` + seekparquet.Format + `","coverage":{}}`}, false},
		{"another producer's SeekParquet dataset", map[string]string{ManifestName: `{"format":"` + seekparquet.Format + `","extensions":{"other":{"coverage":{}}}}`}, false},
		{"another format with coverage", map[string]string{ManifestName: `{"format":"other","coverage":{}}`}, false},
		{"not JSON", map[string]string{ManifestName: `{`}, false},
		{"our manifest", map[string]string{ManifestName: `{"format":"` + seekparquet.Format + `","extensions":{"swath":{"coverage":{"complete":true}}}}`}, true},
		{"an earlier build's format 2 manifest", map[string]string{ManifestName: `{"format":"swath-dataset","format_version":2,"coverage":{"complete":true}}`}, false},
		{"a lock", map[string]string{Workspace + "/" + LockName: ""}, true},
		{"a journal", map[string]string{JournalDir + "/journal": ""}, true},
	} {
		dir := t.TempDir()
		for name, body := range tc.files {
			p := filepath.Join(dir, filepath.FromSlash(name))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		if got := Managed(dir); got != tc.want {
			t.Errorf("%s: Managed = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestManifestShape: a published manifest has only SeekParquet's
// top-level members, part members and key declaration, with swath's own
// under extensions.swath (version 1 its first member), and reads back as it
// was written; a format 2 manifest of an earlier build, and an
// extensions.swath of another version or none, are refused.
func TestManifestShape(t *testing.T) {
	for _, groups := range []bool{false, true} {
		out := t.TempDir()
		touch(t, filepath.Join(out, DataDir, "x"))
		touch(t, TempPath(out, 0))
		cov := Coverage{Complete: true, StopReason: "end_of_scope"}
		part := Part{Path: TempPath(out, 0), PartInfo: PartInfo{Rows: 2, Bytes: 9, MinKey: "a", MaxKey: "b\xff", SHA256: strings.Repeat("0123456789abcdef", 4)}}
		if err := Publish(out, Meta{SchemaID: id, Groups: groups, Source: Source{Kind: "s3", URI: "s3://b/", Container: "b"}, Scope: Scope{Kind: "whole"}, Coverage: cov}, []Part{part}, nil); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(filepath.Join(out, ManifestName))
		if err != nil {
			t.Fatal(err)
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, b); err != nil {
			t.Fatal(err)
		}
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(compact.Bytes(), &raw); err != nil {
			t.Fatal(err)
		}
		if got := slices.Sorted(maps.Keys(raw)); !slices.Equal(got, []string{"draft_revision", "extensions", "format", "format_version", "key", "parts", "schema_id"}) {
			t.Fatalf("top-level members %q", got)
		}
		want := fmt.Sprintf(`{"column":"key","unique":%v}`, !groups)
		if string(raw["format"]) != `"seekparquet"` || string(raw["format_version"]) != "0" || string(raw["draft_revision"]) != "1" || string(raw["key"]) != want {
			t.Fatalf("manifest %s", b)
		}
		var parts []map[string]json.RawMessage
		if err := json.Unmarshal(raw["parts"], &parts); err != nil {
			t.Fatal(err)
		}
		if len(parts) != 1 || !slices.Equal(slices.Sorted(maps.Keys(parts[0])), []string{"bytes", "max_key_base64", "min_key_base64", "path", "rows", "sha256"}) ||
			string(parts[0]["max_key_base64"]) != `"Yv8="` {
			t.Fatalf("parts %s", raw["parts"])
		}
		var ext map[string]map[string]json.RawMessage
		if err := json.Unmarshal(raw["extensions"], &ext); err != nil {
			t.Fatal(err)
		}
		if got := slices.Sorted(maps.Keys(ext["swath"])); len(ext) != 1 || !slices.Equal(got, []string{"collected", "coverage", "published_at", "scope", "source", "version", "written_by"}) {
			t.Fatalf("extensions %s", raw["extensions"])
		}
		if !bytes.HasPrefix(raw["extensions"], []byte(`{"swath":{"version":1,`)) {
			t.Fatalf("extensions.swath.version is not its first member, 1: %s", raw["extensions"])
		}
		var m Manifest
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		if !m.Current() || m.MetadataVersion != reader.MetadataVersion || m.Key != (seekparquet.Key{Column: "key", Unique: !groups}) || m.Coverage.StopReason != "end_of_scope" || m.Source.Container != "b" ||
			len(m.Parts) != 1 || m.Parts[0].SHA256 != part.SHA256 || m.Parts[0].MaxKey != part.MaxKey || m.Parts[0].Path != "data/part-00000.parquet" {
			t.Fatalf("read back %+v", m)
		}
		if m.WrittenBy != buildinfo.Read() || m.WrittenBy.Tool != "swath" || m.WrittenBy.Version == "" {
			t.Fatalf("written_by %+v, want this build's %+v", m.WrittenBy, buildinfo.Read())
		}
	}
	legacy := `{"format":"swath-dataset","format_version":2,"schema_id":"x/v1","published_at":"2026-11-05T18:00:00Z",
		"source":{"kind":"s3","uri":"s3://b/","container":"b"},"scope":{"kind":"whole"},"coverage":{"complete":true,"stop_reason":"end_of_scope"},
		"parts":[{"path":"data/part-00000.parquet","rows":1,"bytes":5,"min_key_base64":"YQ==","max_key_base64":"YQ==","md5":"ab"}]}`
	var m Manifest
	if err := json.Unmarshal([]byte(legacy), &m); err == nil {
		t.Fatalf("format 2 read as %+v", m)
	}
	// extensions.swath without version 1 or 2 (an earlier build's, without
	// the member; a later contract's) is refused; one without the extension
	// reads, and one of version 2 with a partial refreshed range reads as
	// a partial refresh.
	manifest := func(ext string) string {
		return `{"format":"seekparquet","format_version":0,"draft_revision":1,"schema_id":"x/v1","key":{"column":"key","unique":true},` + ext +
			`"parts":[{"path":"data/part-00000.parquet","rows":1,"bytes":5,"min_key_base64":"YQ==","max_key_base64":"YQ=="}]}`
	}
	for _, sw := range []string{`{"published_at":"2026-11-08T18:00:00Z","coverage":{"complete":true}}`, `{"version":3}`} {
		if err := json.Unmarshal([]byte(manifest(`"extensions":{"swath":`+sw+`},`)), &m); err == nil || !strings.Contains(err.Error(), "unsupported swath metadata version") {
			t.Fatalf("extensions.swath %s: %v, want unsupported swath metadata version", sw, err)
		}
	}
	m = Manifest{}
	if err := json.Unmarshal([]byte(manifest("")), &m); err != nil || !m.Current() || m.MetadataVersion != 0 || m.Parts[0].MaxKey != "a" {
		t.Fatalf("a manifest without extensions.swath read as %+v: %v", m, err)
	}
	const r = `"start_key_base64":"YS8=","end_key_base64":"YTA=","listing_started_at":"2026-11-30T10:00:00Z","listing_finished_at":"2026-11-30T10:00:01Z"`
	for sw, partial := range map[string]bool{
		`{"version":2,"refreshed_ranges":[{` + r + `,"unread_truncated":true}]}`: true,
		`{"version":2,"refreshed_ranges":[{` + r + `}]}`:                         false,
		`{"version":1,"refreshed_ranges":[{` + r + `}]}`:                         false,
	} {
		m = Manifest{}
		if err := json.Unmarshal([]byte(manifest(`"extensions":{"swath":`+sw+`},`)), &m); err != nil || m.PartialRefresh != partial {
			t.Fatalf("extensions.swath %s: PartialRefresh %v, %v; want %v", sw, m.PartialRefresh, err, partial)
		}
	}
	if err := json.Unmarshal([]byte(manifest(`"extensions":{"swath":{"version":1,"refreshed_ranges":[{`+r+`,"unread_truncated":true}]}},`)), &m); err == nil {
		t.Fatal("a partial refreshed range at version 1 read")
	}
}

// TestManifestLimitsReadSwathsLargest: every manifest swath can write reads
// back. A part entry written at reader.ManifestKeyBytes is within its price in
// ManifestLimits (two base64 bounds and 1 KiB), so MaxParts of them and
// 1 MiB for the rest fit: the proof. (The module's default, 64 MiB, would
// refuse 30,000 one-row parts of 1,024-byte keys, about 82 MB.) A manifest
// of 3,000 such parts reads within ManifestLimits, and the same manifest
// is refused under a limit one byte short of it (ErrLimitExceeded).
func TestManifestLimitsReadSwathsLargest(t *testing.T) {
	part := func(i, keyBytes int) ManifestPart {
		lo := []byte(strings.Repeat("\xff", keyBytes))
		copy(lo, fmt.Sprintf("%08d", 2*i))
		hi := slices.Clone(lo)
		copy(hi, fmt.Sprintf("%08d", 2*i+1))
		return ManifestPart{Path: DataDir + "/" + PartName(i),
			PartInfo: PartInfo{Rows: 1 << 40, Bytes: 1 << 40, MinKey: Key(lo), MaxKey: Key(hi), SHA256: strings.Repeat("f", 64)}}
	}
	manifest := func(parts ...ManifestPart) []byte {
		t.Helper()
		b, err := json.Marshal(Manifest{Format: seekparquet.Format, DraftRevision: int(seekparquet.DraftRevision), SchemaID: "x/v1",
			Key: seekparquet.Key{Column: KeyColumn, Unique: true}, Coverage: Coverage{Exclusions: []string{}, Filters: []reader.Filter{}}, Parts: parts})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	entry := int64(len(manifest(part(0, reader.ManifestKeyBytes), part(1, reader.ManifestKeyBytes))) - len(manifest(part(0, reader.ManifestKeyBytes))))
	price := 2*int64(base64.StdEncoding.EncodedLen(reader.ManifestKeyBytes)) + 1<<10
	if entry > price || MaxParts*price+1<<20 > ManifestLimits.ManifestBytes || ManifestLimits.Parts != 0 {
		t.Fatalf("a part entry at %d-byte keys is %d bytes, priced %d; ManifestLimits %+v", reader.ManifestKeyBytes, entry, price, ManifestLimits)
	}
	// Written as JSON directly (MarshalManifest would check it again).
	head := manifest()
	i := bytes.Index(head, []byte(`"parts":[]`))
	if i < 0 {
		t.Fatalf("no empty parts member in %s", head)
	}
	var b bytes.Buffer
	b.Write(head[:i])
	b.WriteString(`"parts":[`)
	for n := range 3_000 {
		p := part(n, 1024)
		if n > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"path":"` + p.Path + `","rows":1,"bytes":1,"min_key_base64":"` + base64.StdEncoding.EncodeToString([]byte(p.MinKey)) +
			`","max_key_base64":"` + base64.StdEncoding.EncodeToString([]byte(p.MaxKey)) + `","sha256":"` + p.SHA256 + `"}`)
	}
	b.WriteByte(']')
	b.Write(head[i+len(`"parts":[]`):])
	var m Manifest
	if err := m.UnmarshalJSON(b.Bytes()); err != nil || len(m.Parts) != 3_000 {
		t.Fatalf("3,000 parts: %d read, %v", len(m.Parts), err)
	}
	if _, err := seekparquet.ParseManifest(b.Bytes(), seekparquet.Limits{ManifestBytes: int64(b.Len() - 1)}); !errors.Is(err, seekparquet.ErrLimitExceeded) {
		t.Fatalf("%d bytes under a limit of %d: %v", b.Len(), b.Len()-1, err)
	}
}

// TestManifestLimitsReadRefreshedEntries: a refreshed snapshot may have
// more entries than a listing's MaxParts parts (a refresh splits and adds
// entries), and ManifestLimits reads one of MaxParts+1 short-key entries,
// as the module's default, a million entries, does.
func TestManifestLimitsReadRefreshedEntries(t *testing.T) {
	var b bytes.Buffer
	b.WriteString(`{"format":"seekparquet","format_version":0,"draft_revision":1,"schema_id":"x/v1","key":{"column":"key","unique":true},"parts":[`)
	for n := range MaxParts + 1 {
		if n > 0 {
			b.WriteByte(',')
		}
		k := func(i int) string { return base64.StdEncoding.EncodeToString(fmt.Appendf(nil, "%08d", i)) }
		fmt.Fprintf(&b, `{"path":"data/e-%06d.parquet","rows":1,"bytes":1,"min_key_base64":"%s","max_key_base64":"%s"}`, n, k(2*n), k(2*n+1))
	}
	b.WriteString(`]}`)
	m, err := seekparquet.ParseManifest(b.Bytes(), ManifestLimits)
	if err != nil || len(m.Parts) != MaxParts+1 {
		t.Fatalf("%d entries: %d read, %v", MaxParts+1, len(m.Parts), err)
	}
}

// TestManifestPastLimitsRefused: publication encodes a manifest past
// ManifestLimits as ErrManifestTooLarge, and one at the limit as it writes
// it (EncodeJSON). The limit is lowered to the size of a two-part manifest
// of 16 KiB keys, which a long local key's manifest reaches at about
// MaxParts / 4 parts.
func TestManifestPastLimitsRefused(t *testing.T) {
	part := func(i int) ManifestPart {
		k := strings.Repeat("d/", 16<<10/2)
		return ManifestPart{Path: DataDir + "/" + PartName(i),
			PartInfo: PartInfo{Rows: 1, Bytes: 1, MinKey: Key(k + fmt.Sprintf("%08d", 2*i)), MaxKey: Key(k + fmt.Sprintf("%08d", 2*i+1)), SHA256: strings.Repeat("f", 64)}}
	}
	m := Manifest{Format: seekparquet.Format, DraftRevision: int(seekparquet.DraftRevision), SchemaID: "x/v1",
		Key: seekparquet.Key{Column: KeyColumn, Unique: true}, Coverage: Coverage{Exclusions: []string{}, Filters: []reader.Filter{}}, Parts: []ManifestPart{part(0), part(1)}}
	want, err := EncodeJSON(m)
	if err != nil {
		t.Fatal(err)
	}
	saved := ManifestLimits
	t.Cleanup(func() { ManifestLimits = saved })
	ManifestLimits.ManifestBytes = int64(len(want))
	if b, err := EncodeManifest(m); err != nil || !bytes.Equal(b, want) {
		t.Fatalf("a manifest at the limit: %d bytes, %v; want the %d EncodeJSON writes", len(b), err, len(want))
	}
	ManifestLimits.ManifestBytes--
	if _, err := EncodeManifest(m); !errors.Is(err, ErrManifestTooLarge) {
		t.Fatalf("a manifest one byte past the limit: %v, want ErrManifestTooLarge", err)
	}
}

// TestManifestObjectBytes: extensions.swath.committed_object_bytes is
// written when known, 0 included, and left out when unknown; it reads back
// as written, and a manifest read and written again keeps it byte for byte.
// A part's own count stays out of the manifest's parts (SeekParquet's
// members only).
func TestManifestObjectBytes(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	for _, want := range []*int64{nil, n(0), n(12345)} {
		m := Manifest{Format: seekparquet.Format, FormatVersion: int(seekparquet.FormatVersion), DraftRevision: int(seekparquet.DraftRevision), SchemaID: id,
			Key: seekparquet.Key{Column: KeyColumn, Unique: true}, Source: Source{Kind: "s3", URI: "s3://b/"}, Scope: Scope{Kind: "whole"},
			Coverage: Coverage{Complete: true, StopReason: "end_of_scope", Exclusions: []string{}, Filters: []reader.Filter{}}, CommittedObjectBytes: want,
			Parts: []ManifestPart{{Path: "data/part-00000.parquet", PartInfo: PartInfo{Rows: 2, Bytes: 9, MinKey: "a", MaxKey: "b", SHA256: strings.Repeat("0123456789abcdef", 4)}}}}
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		var raw struct {
			Extensions map[string]map[string]json.RawMessage `json:"extensions"`
			Parts      []map[string]json.RawMessage          `json:"parts"`
		}
		if err := json.Unmarshal(b, &raw); err != nil {
			t.Fatal(err)
		}
		got, has := raw.Extensions["swath"]["committed_object_bytes"]
		if has != (want != nil) || has && string(got) != fmt.Sprint(*want) {
			t.Fatalf("%v: committed_object_bytes %s (present %v)", want, got, has)
		}
		if _, has := raw.Parts[0]["object_bytes"]; has {
			t.Fatalf("a part carries object_bytes: %s", b)
		}
		var back Manifest
		if err := json.Unmarshal(b, &back); err != nil {
			t.Fatal(err)
		}
		if (back.CommittedObjectBytes == nil) != (want == nil) || want != nil && *back.CommittedObjectBytes != *want {
			t.Fatalf("%v: read back %v", want, back.CommittedObjectBytes)
		}
		if tot := back.Totals(); tot.Rows != 2 || tot.Bytes != 9 || (tot.CommittedObjectBytes == nil) != (want == nil) {
			t.Fatalf("totals %+v", tot)
		}
		again, err := json.Marshal(back)
		if err != nil || !bytes.Equal(again, b) {
			t.Fatalf("rewritten: %v\n%s\n%s", err, again, b)
		}
	}
}

// TestManifestTotalsCountsFileOnce: entries that select rows of one file
// (row-range entries) count its bytes once and their rows each.
func TestManifestTotalsCountsFileOnce(t *testing.T) {
	m := Manifest{Parts: []ManifestPart{
		{Path: "data/part-00000.parquet", PartInfo: PartInfo{Rows: 2, Bytes: 100, MinKey: "a", MaxKey: "b"}},
		{Path: "patches/p/part-00000.parquet", PartInfo: PartInfo{Rows: 1, Bytes: 40, MinKey: "c", MaxKey: "c"}},
		{Path: "data/part-00000.parquet", PartInfo: PartInfo{Rows: 3, Bytes: 100, MinKey: "d", MaxKey: "f"}},
	}}
	if tot := m.Totals(); tot.Rows != 6 || tot.Bytes != 140 {
		t.Fatalf("totals %+v, want 6 rows and 140 bytes", tot)
	}
}

// TestManifestFilesystem: extensions.swath.filesystem is written when the
// source measured it, zero free space included, and left out otherwise; it
// reads back as written, and a manifest read and written again keeps it
// byte for byte.
func TestManifestFilesystem(t *testing.T) {
	at := jsontime.Of(time.Date(2026, 11, 13, 10, 0, 0, 123456000, time.UTC))
	for _, want := range []*FilesystemSpace{nil, {TotalBytes: 1 << 40, FreeBytes: 0, AvailableBytes: 0, MeasuredAt: at}, {TotalBytes: 100, FreeBytes: 500, AvailableBytes: 80, MeasuredAt: at}} {
		meta := Meta{SchemaID: id, Source: Source{Kind: "local", URI: "/data"}, Scope: Scope{Kind: "whole"},
			Coverage: Coverage{Complete: true, StopReason: "end_of_scope"}, Filesystem: want}
		m := newManifest(meta, nil, func(int, Part) string { return "" })
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		var raw struct {
			Extensions map[string]map[string]json.RawMessage `json:"extensions"`
		}
		if err := json.Unmarshal(b, &raw); err != nil {
			t.Fatal(err)
		}
		got, has := raw.Extensions["swath"]["filesystem"]
		if has != (want != nil) {
			t.Fatalf("%+v: filesystem %s (present %v)", want, got, has)
		}
		if want != nil {
			wantJSON := fmt.Sprintf(`{"total_bytes":%d,"free_bytes":%d,"available_bytes":%d,"measured_at":"2026-11-13T10:00:00.123456Z"}`, want.TotalBytes, want.FreeBytes, want.AvailableBytes)
			if string(got) != wantJSON {
				t.Fatalf("filesystem %s, want %s", got, wantJSON)
			}
		}
		var back Manifest
		if err := json.Unmarshal(b, &back); err != nil {
			t.Fatal(err)
		}
		if (back.Filesystem == nil) != (want == nil) || want != nil && *back.Filesystem != *want {
			t.Fatalf("%+v: read back %+v", want, back.Filesystem)
		}
		again, err := json.Marshal(back)
		if err != nil || !bytes.Equal(again, b) {
			t.Fatalf("rewritten: %v\n%s\n%s", err, again, b)
		}
	}
}

// TestManifestRootDirectory: extensions.swath.root_directory is written
// when the source read a fact of its root, a known 0 allocation included,
// each unknown fact and the whole unknown member left out; it reads back
// as written, and a manifest read and written again keeps it byte for byte.
func TestManifestRootDirectory(t *testing.T) {
	dev, zero, alloc := uint64(2049), int64(0), int64(4096)
	for _, c := range []struct {
		root *RootDirectory
		json string // "": no member
	}{
		{nil, ""},
		{&RootDirectory{Dev: &dev, AllocatedBytes: &alloc}, `{"dev":2049,"allocated_bytes":4096}`},
		{&RootDirectory{AllocatedBytes: &zero}, `{"allocated_bytes":0}`},
		{&RootDirectory{Dev: &dev}, `{"dev":2049}`},
	} {
		meta := Meta{SchemaID: id, Source: Source{Kind: "local", URI: "/data"}, Scope: Scope{Kind: "whole"},
			Coverage: Coverage{Complete: true, StopReason: "end_of_scope"}, RootDirectory: c.root}
		b, err := json.Marshal(newManifest(meta, nil, func(int, Part) string { return "" }))
		if err != nil {
			t.Fatal(err)
		}

		var raw struct {
			Extensions map[string]map[string]json.RawMessage `json:"extensions"`
		}
		if err := json.Unmarshal(b, &raw); err != nil {
			t.Fatal(err)
		}
		if got, has := raw.Extensions["swath"]["root_directory"]; has != (c.json != "") || string(got) != c.json {
			t.Fatalf("root_directory %s (present %v), want %q", got, has, c.json)
		}

		var back Manifest
		if err := json.Unmarshal(b, &back); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(back.RootDirectory, c.root) {
			t.Fatalf("read back %+v, want %+v", back.RootDirectory, c.root)
		}

		again, err := json.Marshal(back)
		if err != nil || !bytes.Equal(again, b) {
			t.Fatalf("rewritten: %v\n%s\n%s", err, again, b)
		}
	}
}

// TestObjectBytes: a dataset's object bytes are its parts' counts summed,
// unknown when one part has none; a dataset of no part holds 0 when its
// schema has a size column. A sum of 2^63-1, the most an int64 holds, is
// stated, and one more is refused.
func TestObjectBytes(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	str := func(v *int64, err error) string {
		switch {
		case err != nil:
			return err.Error()
		case v == nil:
			return "nil"
		}
		return fmt.Sprint(*v)
	}
	for _, c := range []struct {
		parts []Part
		sized bool
		want  string
	}{
		{nil, true, "0"},
		{nil, false, "nil"},
		{[]Part{{ObjectBytes: n(0)}}, true, "0"},
		{[]Part{{ObjectBytes: n(3)}, {ObjectBytes: n(4)}}, true, "7"},
		{[]Part{{ObjectBytes: n(3)}, {}}, true, "nil"}, // a retained part of an earlier build's
		{[]Part{{}, {}}, false, "nil"},
		{[]Part{{ObjectBytes: n(math.MaxInt64 - 1)}, {ObjectBytes: n(1)}}, true, "9223372036854775807"},
		{[]Part{{ObjectBytes: n(math.MaxInt64)}, {ObjectBytes: n(1)}}, true, "the files hold more than 9223372036854775807 bytes"},
	} {
		if got := str(ObjectBytes(c.parts, c.sized)); got != c.want {
			t.Errorf("%+v sized %v: %s, want %s", c.parts, c.sized, got, c.want)
		}
	}
}

// TestInterruptedV03Run: a directory an interrupted 0.3 run left is
// recognized by its own marks; --overwrite replaces it (state file,
// checkpoint, _staging, data), while a directory with only a generic
// _staging/ and data/ (no mark of 0.3's) is not swath's and is refused untouched.
func TestInterruptedV03Run(t *testing.T) {
	const schemaID = "swath/s3-objects/v1"
	for _, marks := range [][]string{{".swath-state.json"}, {".swath/checkpoint.sqlite"}, {".swath-state.json", "_staging/seg-0"}} {
		out := t.TempDir()
		for _, m := range append([]string{"data/part-w0-1.parquet"}, marks...) {
			touch(t, filepath.Join(out, m))
		}
		if !InterruptedV03(out) {
			t.Fatalf("%v: not recognized", marks)
		}
		if Resumable(out) {
			t.Fatalf("%v: resumable", marks)
		}
		if err := Prepare(out, "", schemaID, true); err != nil {
			t.Fatalf("%v: overwrite: %v", marks, err)
		}
		for _, gone := range []string{".swath-state.json", ".swath/checkpoint.sqlite", "_staging", "data/part-w0-1.parquet"} {
			if _, err := os.Stat(filepath.Join(out, gone)); !os.IsNotExist(err) {
				t.Errorf("%v: %s kept", marks, gone)
			}
		}
	}
	for _, marks := range [][]string{{"_staging/x"}, {"_staging/x", "notes.txt"}, {"_staging/other.txt", "data/mine.csv"}} {
		out := t.TempDir()
		for _, m := range marks {
			touch(t, filepath.Join(out, m))
		}
		if InterruptedV03(out) {
			t.Fatalf("%v: a _staging/ without a mark of 0.3 is recognized", marks)
		}
		if err := Prepare(out, "", schemaID, true); !errors.Is(err, ErrNotDataset) {
			t.Fatalf("%v: %v, want ErrNotDataset", marks, err)
		}
		if _, err := os.Stat(filepath.Join(out, marks[0])); err != nil {
			t.Fatalf("%v: refused directory changed: %v", marks, err)
		}
	}
	committed := t.TempDir()
	touch(t, filepath.Join(committed, ".swath-state.json"))
	touch(t, filepath.Join(committed, ManifestName))
	if InterruptedV03(committed) {
		t.Fatal("a committed directory reads as an interrupted run")
	}
}

// TestInstallNextFinishesAPartialRetirement: an --overwrite installation
// stopped part way through retiring the old dataset (a crash, or a refused
// retirement whose restore brought back everything but the manifest) is
// finished forward by InstallNext: out ends with the new manifest and
// exactly its parts, no old part, and at no fault point along the way does
// out hold a manifest beside a missing data/, or the old manifest at all.
func TestInstallNextFinishesAPartialRetirement(t *testing.T) {
	for name, retired := range map[string][]string{
		"manifest":         {ManifestName}, // also a restore that brought back data/ and run.json
		"manifest+data":    {ManifestName, DataDir},
		"all, not renamed": {ManifestName, DataDir, ReportName},
	} {
		t.Run(name, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "ds")
			next := NextDir(out)
			write := func(p, s string) {
				t.Helper()
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			for _, f := range []string{ManifestName, ReportName, "data/part-00000.parquet", "data/part-00001.parquet"} {
				write(filepath.Join(out, f), "old")
			}
			for _, f := range []string{ManifestName, ReportName, "data/part-00000.parquet"} {
				write(filepath.Join(next, f), "new")
			}
			retiring := filepath.Join(next, retiringName)
			if err := os.MkdirAll(retiring, 0o755); err != nil {
				t.Fatal(err)
			}
			for _, n := range retired {
				if err := os.Rename(filepath.Join(out, n), filepath.Join(retiring, n)); err != nil {
					t.Fatal(err)
				}
			}
			check := func(at string) {
				t.Helper()
				b, err := os.ReadFile(filepath.Join(out, ManifestName))
				if err != nil {
					return
				}
				if string(b) != "new" {
					t.Fatalf("at %s: the old manifest is back in out", at)
				}
				if _, err := os.Stat(filepath.Join(out, DataDir)); err != nil {
					t.Fatalf("at %s: a manifest beside a missing data/: %v", at, err)
				}
			}
			var points []string
			restore := faults.Set(func(p string) error {
				points = append(points, p)
				check(p)
				return nil
			})
			err := InstallNext(out)
			restore()
			if err != nil {
				t.Fatal(err)
			}
			check("the end")
			if !slices.Contains(points, "install-data") {
				t.Fatalf("the installation passed %v", points)
			}
			if b, _ := os.ReadFile(filepath.Join(out, ManifestName)); string(b) != "new" || InstallPending(out) {
				t.Fatalf("manifest %q, pending %v", b, InstallPending(out))
			}
			ents, err := os.ReadDir(filepath.Join(out, DataDir))
			if err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, e := range ents {
				parts = append(parts, e.Name())
				if b, _ := os.ReadFile(filepath.Join(out, DataDir, e.Name())); string(b) != "new" {
					t.Fatalf("%s holds %q", e.Name(), b)
				}
			}
			if !slices.Equal(parts, []string{"part-00000.parquet"}) {
				t.Fatalf("data/ holds %v, want the new dataset's one part", parts)
			}
			if b, _ := os.ReadFile(filepath.Join(out, ReportName)); string(b) != "new" {
				t.Fatalf("run.json %q", b)
			}
			if err := RemoveNext(out); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Lstat(next); !os.IsNotExist(err) {
				t.Fatalf("the replacement's directory is left: %v", err)
			}
		})
	}
}

// TestOverwriteRetiresSnapshotEntries verifies that --overwrite (both
// Prepare and InstallNext) removes/retires manifest.json first alongside
// CURRENT and cleanly removes owned snapshot entries in manifests/ and
// patches/ (and removes empty manifests/ and patches/) plus leftover
// .CURRENT.*.tmp files while preserving unrelated user files and the lock.
func TestOverwriteRetiresSnapshotEntries(t *testing.T) {
	for _, name := range []string{CurrentName, "current", ManifestsDir, "MANIFESTS", PatchesDir, "PATCHES"} {
		if !Reserved(name) {
			t.Errorf("Reserved(%q) = false, want true", name)
		}
	}

	snapManifest := ManifestsDir + "/" + strings.Repeat("a", 64) + ".json"
	tmpManifest := ManifestsDir + "/.manifest-deadbeef01234567.tmp"
	snapPatch := PatchesDir + "/" + strings.Repeat("b", 64) + ".parquet"
	tmpPatch := PatchesDir + "/.part-deadbeef01234567-0.tmp"
	spillPatch := PatchesDir + "/.part-cafebabe01234567-spill.tmp/chunk.spill"

	t.Run("Prepare", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "ds")
		manifest := fmt.Sprintf(`{"format":%q,"format_version":%d,"draft_revision":%d,"schema_id":%q}`,
			seekparquet.Format, seekparquet.FormatVersion, seekparquet.DraftRevision, id)
		for _, f := range []string{
			"data/part-00000.parquet",
			CurrentName,
			".CURRENT.deadbeef.tmp",
			snapManifest,
			tmpManifest,
			snapPatch,
			tmpPatch,
			spillPatch,
			".swath/journal",
			".swath/lock",
			"notes.txt",
		} {
			touch(t, filepath.Join(out, f))
		}
		if err := os.WriteFile(filepath.Join(out, ManifestName), []byte(manifest), 0o644); err != nil {
			t.Fatal(err)
		}

		// Crash right after commitEntries removal: manifest.json and CURRENT
		// must already be gone while data/, manifests/, and patches/ still sit there.
		restore := faults.Set(func(p string) error {
			if p == "overwrite-uncommitted" {
				return faults.ErrCrash
			}
			return nil
		})
		err := Prepare(out, t.TempDir(), id, true)
		restore()
		if !errors.Is(err, faults.ErrCrash) {
			t.Fatalf("expected crash at overwrite-uncommitted, got %v", err)
		}
		for _, gone := range []string{ManifestName, CurrentName} {
			if _, err := os.Stat(filepath.Join(out, gone)); !os.IsNotExist(err) {
				t.Fatalf("%s outlived overwrite-uncommitted", gone)
			}
		}
		exists(t,
			filepath.Join(out, "data/part-00000.parquet"),
			filepath.Join(out, snapManifest),
			filepath.Join(out, snapPatch),
		)

		// Finish Prepare (directory still has data/ + .swath/lock so replaceable accepts it).
		if err := Prepare(out, t.TempDir(), id, true); err != nil {
			t.Fatalf("Prepare(replace=true): %v", err)
		}
		exists(t, filepath.Join(out, "notes.txt"), filepath.Join(out, DataDir), filepath.Join(out, ".swath/lock"))
		for _, gone := range []string{
			"data/part-00000.parquet",
			ManifestName,
			CurrentName,
			".CURRENT.deadbeef.tmp",
			ManifestsDir,
			PatchesDir,
			".swath/journal",
		} {
			if _, err := os.Stat(filepath.Join(out, gone)); !os.IsNotExist(err) {
				t.Errorf("%s survived Prepare --overwrite", gone)
			}
		}
	})

	t.Run("InstallNext", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "ds")
		next := NextDir(out)
		write := func(p, s string) {
			t.Helper()
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		for _, f := range []string{
			ManifestName,
			CurrentName,
			"data/part-00000.parquet",
			snapManifest,
			tmpManifest,
			snapPatch,
			tmpPatch,
			spillPatch,
			"notes.txt",
		} {
			write(filepath.Join(out, f), "old")
		}
		for _, f := range []string{ManifestName, "data/part-00000.parquet"} {
			write(filepath.Join(next, f), "new")
		}

		// Verify commitEntries (manifest.json first, then CURRENT) are moved before data/manifests/patches.
		var checkedManifestFirst, checkedOrder bool
		retireCalls := 0
		restore := faults.Set(func(p string) error {
			if p == "install-retire" {
				retireCalls++
				if retireCalls == 2 {
					// First move was ManifestName; CurrentName must still be in out.
					if _, err := os.Lstat(filepath.Join(out, ManifestName)); !os.IsNotExist(err) {
						t.Errorf("before retiring CURRENT: %s still in out", ManifestName)
					}
					exists(t, filepath.Join(out, CurrentName))
					checkedManifestFirst = true
				}
				if retireCalls == 3 {
					// First two moves were commitEntries (ManifestName and CurrentName).
					for _, gone := range []string{ManifestName, CurrentName} {
						if _, err := os.Lstat(filepath.Join(out, gone)); !os.IsNotExist(err) {
							t.Errorf("before moving ownEntries: %s still in out", gone)
						}
					}
					exists(t,
						filepath.Join(out, DataDir),
						filepath.Join(out, snapManifest),
						filepath.Join(out, snapPatch),
					)
					checkedOrder = true
				}
			}
			return nil
		})
		err := InstallNext(out)
		restore()
		if err != nil {
			t.Fatalf("InstallNext: %v", err)
		}
		if !checkedManifestFirst || !checkedOrder {
			t.Fatalf("did not observe expected retirement order (manifestFirst=%v, order=%v)", checkedManifestFirst, checkedOrder)
		}
		if err := RemoveNext(out); err != nil {
			t.Fatalf("RemoveNext: %v", err)
		}

		exists(t, filepath.Join(out, "notes.txt"), filepath.Join(out, ManifestName), filepath.Join(out, "data/part-00000.parquet"))
		for _, gone := range []string{CurrentName, ManifestsDir, PatchesDir} {
			if _, err := os.Lstat(filepath.Join(out, gone)); !os.IsNotExist(err) {
				t.Errorf("%s survived InstallNext", gone)
			}
		}
		if b, _ := os.ReadFile(filepath.Join(out, ManifestName)); string(b) != "new" {
			t.Fatalf("manifest = %q, want \"new\"", b)
		}
	})
}

// TestOverwritePreservesUnrelatedFilesInSnapshotDirs verifies that --overwrite
// (both Prepare and InstallNext) removes swath-owned snapshot entries inside
// manifests/ and patches/ (and removes those directories when empty) while
// preserving unrelated user files inside them on both refreshed and
// never-refreshed datasets (Finding #C).
func TestOverwritePreservesUnrelatedFilesInSnapshotDirs(t *testing.T) {
	snapManifest := ManifestsDir + "/" + strings.Repeat("a", 64) + ".json"
	tmpManifest := ManifestsDir + "/.manifest-0123456789abcdef.tmp"
	snapPatch := PatchesDir + "/" + strings.Repeat("b", 64) + ".parquet"
	tmpPatch := PatchesDir + "/.part-0123456789abcdef-0.tmp"
	tmpSpill := PatchesDir + "/.part-0123456789abcdef-spill.tmp/spill-1"
	unrelatedManifest := ManifestsDir + "/unrelated.txt"
	unrelatedManifestJSON := ManifestsDir + "/custom.json"
	unrelatedManifestTmpDir := ManifestsDir + "/.manifest-user-notes.tmp/note.txt"
	unrelatedPatch := PatchesDir + "/unrelated.txt"
	unrelatedPatchParquet := PatchesDir + "/custom.parquet"
	unrelatedPatchTmp := PatchesDir + "/.part-user-work.tmp"

	manifest := fmt.Sprintf(`{"format":%q,"format_version":%d,"draft_revision":%d,"schema_id":%q}`,
		seekparquet.Format, seekparquet.FormatVersion, seekparquet.DraftRevision, id)

	write := func(t *testing.T, p, s string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	for _, refreshed := range []bool{true, false} {
		label := "never_refreshed"
		if refreshed {
			label = "refreshed"
		}

		t.Run("Prepare/"+label, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "ds")
			write(t, filepath.Join(out, ManifestName), manifest)
			write(t, filepath.Join(out, "data/part-00000.parquet"), "old-part")
			write(t, filepath.Join(out, ".swath/lock"), "")
			write(t, filepath.Join(out, unrelatedManifest), "keep-manifest-note")
			write(t, filepath.Join(out, unrelatedManifestJSON), "keep-custom-json")
			write(t, filepath.Join(out, unrelatedManifestTmpDir), "keep-manifest-tmp-dir")
			write(t, filepath.Join(out, unrelatedPatch), "keep-patch-note")
			write(t, filepath.Join(out, unrelatedPatchParquet), "keep-custom-parquet")
			write(t, filepath.Join(out, unrelatedPatchTmp), "keep-patch-tmp")
			if refreshed {
				write(t, filepath.Join(out, CurrentName), strings.Repeat("a", 64)+"\n")
				write(t, filepath.Join(out, snapManifest), "snap-manifest")
				write(t, filepath.Join(out, tmpManifest), "tmp-manifest")
				write(t, filepath.Join(out, snapPatch), "snap-patch")
				write(t, filepath.Join(out, tmpPatch), "tmp-patch")
				write(t, filepath.Join(out, tmpSpill), "tmp-spill")
			}

			if err := Prepare(out, t.TempDir(), id, true); err != nil {
				t.Fatalf("Prepare: %v", err)
			}

			for path, want := range map[string]string{
				unrelatedManifest:       "keep-manifest-note",
				unrelatedManifestJSON:   "keep-custom-json",
				unrelatedManifestTmpDir: "keep-manifest-tmp-dir",
				unrelatedPatch:          "keep-patch-note",
				unrelatedPatchParquet:   "keep-custom-parquet",
				unrelatedPatchTmp:       "keep-patch-tmp",
			} {
				if b, err := os.ReadFile(filepath.Join(out, path)); err != nil || string(b) != want {
					t.Errorf("%s = %q, %v; want %q", path, b, err, want)
				}
			}
			for _, gone := range []string{ManifestName, CurrentName, snapManifest, tmpManifest, snapPatch, tmpPatch, filepath.Dir(tmpSpill)} {
				if _, err := os.Lstat(filepath.Join(out, gone)); !os.IsNotExist(err) {
					t.Errorf("%s survived Prepare --overwrite: %v", gone, err)
				}
			}
		})

		t.Run("InstallNext/"+label, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "ds")
			next := NextDir(out)
			write(t, filepath.Join(out, ManifestName), "old")
			write(t, filepath.Join(out, "data/part-00000.parquet"), "old")
			write(t, filepath.Join(out, unrelatedManifest), "keep-manifest-note")
			write(t, filepath.Join(out, unrelatedManifestJSON), "keep-custom-json")
			write(t, filepath.Join(out, unrelatedManifestTmpDir), "keep-manifest-tmp-dir")
			write(t, filepath.Join(out, unrelatedPatch), "keep-patch-note")
			write(t, filepath.Join(out, unrelatedPatchParquet), "keep-custom-parquet")
			write(t, filepath.Join(out, unrelatedPatchTmp), "keep-patch-tmp")
			if refreshed {
				write(t, filepath.Join(out, CurrentName), strings.Repeat("a", 64)+"\n")
				write(t, filepath.Join(out, snapManifest), "snap-manifest")
				write(t, filepath.Join(out, tmpManifest), "tmp-manifest")
				write(t, filepath.Join(out, snapPatch), "snap-patch")
				write(t, filepath.Join(out, tmpPatch), "tmp-patch")
				write(t, filepath.Join(out, tmpSpill), "tmp-spill")
			}
			write(t, filepath.Join(next, ManifestName), "new")
			write(t, filepath.Join(next, "data/part-00000.parquet"), "new")

			if err := InstallNext(out); err != nil {
				t.Fatalf("InstallNext: %v", err)
			}
			if err := RemoveNext(out); err != nil {
				t.Fatalf("RemoveNext: %v", err)
			}

			if b, err := os.ReadFile(filepath.Join(out, ManifestName)); err != nil || string(b) != "new" {
				t.Fatalf("manifest = %q, %v; want \"new\"", b, err)
			}
			for path, want := range map[string]string{
				unrelatedManifest:       "keep-manifest-note",
				unrelatedManifestJSON:   "keep-custom-json",
				unrelatedManifestTmpDir: "keep-manifest-tmp-dir",
				unrelatedPatch:          "keep-patch-note",
				unrelatedPatchParquet:   "keep-custom-parquet",
				unrelatedPatchTmp:       "keep-patch-tmp",
			} {
				if b, err := os.ReadFile(filepath.Join(out, path)); err != nil || string(b) != want {
					t.Errorf("%s = %q, %v; want %q", path, b, err, want)
				}
			}
			for _, gone := range []string{CurrentName, snapManifest, tmpManifest, snapPatch, tmpPatch, filepath.Dir(tmpSpill)} {
				if _, err := os.Lstat(filepath.Join(out, gone)); !os.IsNotExist(err) {
					t.Errorf("%s survived InstallNext: %v", gone, err)
				}
			}
		})
	}
}

// TestInstallNextRollbackDoesNotRestoreManifestWithoutCurrent verifies both
// retirement/rollback failure scenarios for snapshot datasets (Finding #B):
//  1. Retiring manifest.json succeeds, retiring CURRENT fails -> restore puts
//     manifest.json back while CURRENT never left (both intact).
//  2. Retiring manifest.json + CURRENT succeeds, retiring data/ fails, and
//     restoring CURRENT fails (rename refused or post-CURRENT dir sync fails)
//     -> manifest.json is NOT restored so out never silently falls back to a
//     stale manifest without CURRENT.
func TestInstallNextRollbackDoesNotRestoreManifestWithoutCurrent(t *testing.T) {
	snapManifest := ManifestsDir + "/" + strings.Repeat("a", 64) + ".json"
	snapPatch := PatchesDir + "/" + strings.Repeat("b", 64) + ".parquet"

	setup := func(t *testing.T) string {
		t.Helper()
		out := filepath.Join(t.TempDir(), "ds")
		next := NextDir(out)
		write := func(p, s string) {
			t.Helper()
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		for _, f := range []string{
			ManifestName,
			CurrentName,
			"data/part-00000.parquet",
			snapManifest,
			snapPatch,
		} {
			write(filepath.Join(out, f), "old")
		}
		for _, f := range []string{ManifestName, "data/part-00000.parquet"} {
			write(filepath.Join(next, f), "new")
		}
		return out
	}

	t.Run("current_retire_refused", func(t *testing.T) {
		out := setup(t)
		held := errors.New("CURRENT held by reader")
		retires := 0
		unset := faults.Set(func(p string) error {
			if p == "install-retire" {
				retires++
				// 1: manifest.json (succeeds), 2: CURRENT (fail here)
				if retires == 2 {
					return held
				}
			}
			return nil
		})
		err := InstallNext(out)
		unset()

		if !errors.Is(err, held) {
			t.Fatalf("InstallNext error = %v, want %v", err, held)
		}
		if strings.Contains(err.Error(), "the rollback is incomplete") {
			t.Fatalf("unexpected incomplete rollback: %v", err)
		}
		for _, f := range []string{ManifestName, CurrentName, "data/part-00000.parquet", snapManifest, snapPatch} {
			if b, readErr := os.ReadFile(filepath.Join(out, f)); readErr != nil || string(b) != "old" {
				t.Fatalf("after CURRENT retire refusal, %s = %q, %v; want \"old\"", f, b, readErr)
			}
		}
		if !Committed(out) {
			t.Fatal("out should remain Committed after manifest.json rollback")
		}
		if !InstallPending(out) {
			t.Fatal("replacement should remain pending")
		}
	})

	t.Run("current_restore_refused", func(t *testing.T) {
		out := setup(t)
		held := errors.New("held by reader")
		blocked := errors.New("current restore blocked")
		retires, restores := 0, 0
		unset := faults.Set(func(p string) error {
			switch p {
			case "install-retire":
				retires++
				// 1: manifest.json, 2: CURRENT, 3: data/ (fail here)
				if retires == 3 {
					return held
				}
			case "install-restore":
				restores++
				// 1: CURRENT (fail here; data/ never left)
				if restores == 1 {
					return blocked
				}
			}
			return nil
		})
		err := InstallNext(out)
		unset()

		if !errors.Is(err, held) || !errors.Is(err, blocked) {
			t.Fatalf("InstallNext error = %v, want both %v and %v", err, held, blocked)
		}
		if !strings.Contains(err.Error(), "the rollback is incomplete") {
			t.Fatalf("expected incomplete rollback message, got %v", err)
		}
		if restores != 1 {
			t.Fatalf("install-restore called %d times, want 1", restores)
		}
		// data/ never left, and neither CURRENT nor manifest.json may be back.
		exists(t, filepath.Join(out, "data/part-00000.parquet"))
		for _, absent := range []string{CurrentName, ManifestName} {
			if _, statErr := os.Lstat(filepath.Join(out, absent)); !os.IsNotExist(statErr) {
				t.Fatalf("%s must NOT be restored when CURRENT restore fails: stat=%v", absent, statErr)
			}
		}
		if Committed(out) {
			t.Fatal("out reported Committed after CURRENT failed to restore")
		}
		if !InstallPending(out) {
			t.Fatal("replacement should remain pending")
		}

		// Re-running InstallNext finishes forward cleanly.
		if err := InstallNext(out); err != nil {
			t.Fatalf("resume InstallNext: %v", err)
		}
		if b, _ := os.ReadFile(filepath.Join(out, ManifestName)); string(b) != "new" {
			t.Fatalf("manifest after resume = %q, want \"new\"", b)
		}
		if _, statErr := os.Lstat(filepath.Join(out, CurrentName)); !os.IsNotExist(statErr) {
			t.Fatalf("old CURRENT survived resume: %v", statErr)
		}
	})

	t.Run("current_sync_fails", func(t *testing.T) {
		out := setup(t)
		held := errors.New("held by reader")
		syncFail := errors.New("sync after current failed")
		retires, restores := 0, 0
		var currentRestored bool
		unsetAt := faults.Set(func(p string) error {
			switch p {
			case "install-retire":
				retires++
				// 1: manifest.json, 2: CURRENT, 3: data/ (fail here)
				if retires == 3 {
					return held
				}
			case "install-restore":
				restores++
				// 1: CURRENT
				if restores == 1 {
					currentRestored = true
				}
			}
			return nil
		})
		syncFired := false
		unsetIO := faults.SetIO(func(op, name string, _ []byte) (int, error) {
			if op == "sync" && currentRestored && !syncFired && name == out {
				syncFired = true
				return 0, syncFail
			}
			return 0, nil
		})
		err := InstallNext(out)
		unsetIO()
		unsetAt()

		if !syncFired {
			t.Fatal("did not intercept post-CURRENT syncDir(out)")
		}
		if !errors.Is(err, held) || !errors.Is(err, syncFail) {
			t.Fatalf("InstallNext error = %v, want %v and %v", err, held, syncFail)
		}
		if _, statErr := os.Lstat(filepath.Join(out, ManifestName)); !os.IsNotExist(statErr) {
			t.Fatalf("manifest.json must NOT be restored when post-CURRENT sync fails: stat=%v", statErr)
		}
	})

	t.Run("current_restore_succeeds", func(t *testing.T) {
		out := setup(t)
		held := errors.New("held by reader")
		retires := 0
		unset := faults.Set(func(p string) error {
			if p == "install-retire" {
				retires++
				// 1: manifest.json, 2: CURRENT, 3: data/, 4: manifests/<hex>.json, 5: patches/<hex>.parquet (fail here)
				if retires == 5 {
					return held
				}
			}
			return nil
		})
		err := InstallNext(out)
		unset()

		if !errors.Is(err, held) {
			t.Fatalf("InstallNext error = %v, want %v", err, held)
		}
		if strings.Contains(err.Error(), "the rollback is incomplete") {
			t.Fatalf("unexpected incomplete rollback: %v", err)
		}
		for _, f := range []string{CurrentName, ManifestName, "data/part-00000.parquet", snapManifest, snapPatch} {
			if b, readErr := os.ReadFile(filepath.Join(out, f)); readErr != nil || string(b) != "old" {
				t.Fatalf("after clean rollback, %s = %q, %v; want \"old\"", f, b, readErr)
			}
		}
	})
}

// TestInstallNextRefusesManifestsSymlinkSwap verifies that replacing
// manifests/ with a symlink to a sibling dataset during InstallNext
// retirement fails cleanly without moving any file out of the sibling
// dataset.
func TestInstallNextRefusesManifestsSymlinkSwap(t *testing.T) {
	snapName := strings.Repeat("a", 64) + ".json"
	out := filepath.Join(t.TempDir(), "ds")
	sibling := filepath.Join(t.TempDir(), "sibling")
	next := NextDir(out)

	write := func(p, s string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(out, ManifestName), "old")
	write(filepath.Join(out, CurrentName), strings.Repeat("a", 64)+"\n")
	write(filepath.Join(out, "data/part-00000.parquet"), "old")
	write(filepath.Join(out, ManifestsDir, snapName), "old-snap")
	write(filepath.Join(sibling, snapName), "sibling-snap")
	write(filepath.Join(next, ManifestName), "new")
	write(filepath.Join(next, "data/part-00000.parquet"), "new")

	aside := filepath.Join(t.TempDir(), "aside")
	swapped := false
	retires := 0
	unset := faults.Set(func(p string) error {
		if p == "install-retire" {
			retires++
			// 1: manifest.json, 2: CURRENT, 3: data/, 4: manifests/<snap>.json
			if retires == 4 {
				if err := os.Rename(filepath.Join(out, ManifestsDir), aside); err != nil {
					t.Errorf("move manifests aside: %v", err)
					return nil
				}
				if err := os.Symlink(sibling, filepath.Join(out, ManifestsDir)); err != nil {
					_ = os.Rename(aside, filepath.Join(out, ManifestsDir))
					t.Skipf("symlink unavailable: %v", err)
				}
				swapped = true
			}
		}
		return nil
	})
	err := InstallNext(out)
	unset()

	if !swapped {
		t.Fatal("symlink swap did not trigger")
	}
	if err == nil {
		t.Fatal("InstallNext succeeded after manifests/ was replaced with a symlink")
	}
	if b, readErr := os.ReadFile(filepath.Join(sibling, snapName)); readErr != nil || string(b) != "sibling-snap" {
		t.Fatalf("sibling manifest was touched: %q, %v", b, readErr)
	}
}

// TestOverwriteSyncsManifestRemovalBeforeCurrent verifies that both Prepare
// and InstallNext sync out after removing/retiring manifest.json and BEFORE
// touching CURRENT, so a power loss cannot persist CURRENT's removal while
// manifest.json is still on disk.
func TestOverwriteSyncsManifestRemovalBeforeCurrent(t *testing.T) {
	manifest := fmt.Sprintf(`{"format":%q,"format_version":%d,"draft_revision":%d,"schema_id":%q}`,
		seekparquet.Format, seekparquet.FormatVersion, seekparquet.DraftRevision, id)
	write := func(t *testing.T, p, s string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("Prepare", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "ds")
		write(t, filepath.Join(out, ManifestName), manifest)
		write(t, filepath.Join(out, CurrentName), strings.Repeat("a", 64)+"\n")
		write(t, filepath.Join(out, "data/part-00000.parquet"), "old")
		write(t, filepath.Join(out, ".swath/lock"), "")

		barrierSeen := false
		unset := faults.SetIO(func(op, name string, _ []byte) (int, error) {
			if op == "sync" && name == out {
				_, mErr := os.Lstat(filepath.Join(out, ManifestName))
				_, cErr := os.Lstat(filepath.Join(out, CurrentName))
				if os.IsNotExist(mErr) && cErr == nil {
					barrierSeen = true
				}
			}
			return 0, nil
		})
		err := Prepare(out, t.TempDir(), id, true)
		unset()
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		if !barrierSeen {
			t.Fatal("Prepare did not sync out between removing manifest.json and removing CURRENT")
		}
	})

	t.Run("InstallNext", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "ds")
		next := NextDir(out)
		write(t, filepath.Join(out, ManifestName), "old")
		write(t, filepath.Join(out, CurrentName), strings.Repeat("a", 64)+"\n")
		write(t, filepath.Join(out, "data/part-00000.parquet"), "old")
		write(t, filepath.Join(next, ManifestName), "new")
		write(t, filepath.Join(next, "data/part-00000.parquet"), "new")

		barrierSeen := false
		unset := faults.SetIO(func(op, name string, _ []byte) (int, error) {
			if op == "sync" && name == out {
				_, mErr := os.Lstat(filepath.Join(out, ManifestName))
				_, cErr := os.Lstat(filepath.Join(out, CurrentName))
				if os.IsNotExist(mErr) && cErr == nil {
					barrierSeen = true
				}
			}
			return 0, nil
		})
		err := InstallNext(out)
		unset()
		if err != nil {
			t.Fatalf("InstallNext: %v", err)
		}
		if !barrierSeen {
			t.Fatal("InstallNext did not sync out between retiring manifest.json and retiring CURRENT")
		}
	})

	t.Run("InstallNext_retry_after_sync_failure", func(t *testing.T) {
		out := filepath.Join(t.TempDir(), "ds")
		next := NextDir(out)
		retiring := filepath.Join(next, retiringName)
		write(t, filepath.Join(out, ManifestName), "old")
		write(t, filepath.Join(out, CurrentName), strings.Repeat("a", 64)+"\n")
		write(t, filepath.Join(next, ManifestName), "new")

		firstSyncFailed := errors.New("first output sync failed")
		unset := faults.SetIO(func(op, name string, _ []byte) (int, error) {
			if op == "sync" && name == out {
				return 0, firstSyncFailed
			}
			return 0, nil
		})
		err := InstallNext(out)
		unset()
		if !errors.Is(err, firstSyncFailed) {
			t.Fatalf("first InstallNext: %v, want %v", err, firstSyncFailed)
		}
		exists(t, filepath.Join(retiring, ManifestName), filepath.Join(out, CurrentName))

		var outSynced, retiringSynced, sawCurrent bool
		unsetIO := faults.SetIO(func(op, name string, _ []byte) (int, error) {
			if op == "sync" && name == out {
				outSynced = true
			}
			if op == "sync" && name == retiring {
				retiringSynced = true
			}
			return 0, nil
		})
		defer unsetIO()
		stop := errors.New("stop before moving CURRENT")
		unsetAt := faults.Set(func(p string) error {
			if p == "install-retire" && !sawCurrent {
				sawCurrent = true
				if !outSynced || !retiringSynced {
					t.Errorf("retry reached CURRENT before sync barrier (out synced=%v, retiring synced=%v)", outSynced, retiringSynced)
				}
				return stop
			}
			return nil
		})
		defer unsetAt()
		if err := InstallNext(out); !sawCurrent || !errors.Is(err, stop) {
			t.Fatalf("retry InstallNext: err=%v, sawCurrent=%v", err, sawCurrent)
		}
	})
}

// TestPublishedPlacesReopen: places a reader would refuse, the root's own
// key "" among them, are published as unread_truncated, and the dataset
// reopens; places it reads are published as they are.
func TestPublishedPlacesReopen(t *testing.T) {
	for _, tc := range []struct {
		name      string
		unread    []reader.Unread
		truncated bool
	}{
		{"the root's key", []reader.Unread{{Key: []byte(""), Reason: reader.UnreadIOError}}, true},
		{"a place", []reader.Unread{{Key: []byte("a/"), Reason: reader.UnreadIOError}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := t.TempDir()
			touch(t, filepath.Join(out, DataDir, "x"))
			touch(t, TempPath(out, 0))
			cov := Coverage{StopReason: "end_of_scope", Unreadable: 1, Unread: tc.unread}
			part := Part{Path: TempPath(out, 0), PartInfo: PartInfo{Rows: 2, Bytes: 9, MinKey: "a", MaxKey: "b\xff", SHA256: strings.Repeat("0123456789abcdef", 4)}}
			if err := Publish(out, Meta{SchemaID: id, Source: Source{Kind: "s3", URI: "s3://b/", Container: "b"}, Scope: Scope{Kind: "whole"}, Coverage: cov}, []Part{part}, nil); err != nil {
				t.Fatal(err)
			}
			b, err := os.ReadFile(filepath.Join(out, ManifestName))
			if err != nil {
				t.Fatal(err)
			}
			var m Manifest
			if err := m.UnmarshalJSON(b); err != nil {
				t.Fatalf("the published manifest does not reopen: %v", err)
			}
			if m.Coverage.UnreadTruncated != tc.truncated || (len(m.Coverage.Unread) == 0) != tc.truncated {
				t.Fatalf("published unread %v, unread_truncated %v; want truncated %v", m.Coverage.Unread, m.Coverage.UnreadTruncated, tc.truncated)
			}
		})
	}
}

// TestEncodeManifestRefusalBesidePlaces: a manifest the reader refuses for
// another cause than its places is refused, not published without them.
func TestEncodeManifestRefusalBesidePlaces(t *testing.T) {
	m := Manifest{Format: seekparquet.Format, DraftRevision: int(seekparquet.DraftRevision), SchemaID: "x/v1",
		Key: seekparquet.Key{Column: KeyColumn, Unique: true}, Scope: Scope{Kind: "whole"},
		Coverage: Coverage{Exclusions: []string{}, Filters: []reader.Filter{}, StopReason: "end_of_scope", Unreadable: 1,
			ListingStartedAt: jsontime.Of(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)),
			Unread:           []reader.Unread{{Key: []byte("a/"), Reason: reader.UnreadIOError}}}}
	if b, err := EncodeManifest(m); err == nil {
		t.Fatalf("published %d bytes the reader refuses", len(b))
	}
}
