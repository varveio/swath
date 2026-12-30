// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package command

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	pq "github.com/parquet-go/parquet-go"
	"golang.org/x/sys/unix"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/reader"
)

// sentinel names the entries that lie outside the held tree: no row, file
// name or file of a run from the held tree may hold it.
const sentinel = "OUTSIDE-SENTINEL"

// hold opens dir as a caller of HeldRoot does: O_DIRECTORY|O_NOFOLLOW.
func hold(t *testing.T, dir string) *os.File {
	t.Helper()
	f, err := os.OpenFile(dir, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}

// populate creates the files names (a name ending in / a directory) below
// dir.
func populate(t *testing.T, dir string, names ...string) {
	t.Helper()
	for _, n := range names {
		p := filepath.Join(dir, filepath.FromSlash(n))
		if strings.HasSuffix(n, "/") {
			if err := os.MkdirAll(p, 0o755); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(n), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// heldKeys is a committed dataset's keys, part by part in manifest order.
func heldKeys(t *testing.T, dir string) []string {
	t.Helper()
	var ks []string
	for _, p := range heldManifest(t, dir).Parts {
		f, err := os.Open(filepath.Join(dir, p.Path))
		if err != nil {
			t.Fatal(err)
		}
		pf, err := pq.OpenFile(f, p.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		rows := make([]pq.Row, pf.NumRows())
		r := pq.NewReader(pf)
		n, err := r.ReadRows(rows)
		r.Close()
		f.Close()
		if err != nil && !errors.Is(err, io.EOF) || int64(n) != pf.NumRows() {
			t.Fatalf("%s: read %d of %d rows: %v", p.Path, n, pf.NumRows(), err)
		}
		for _, row := range rows {
			ks = append(ks, string(row[0].ByteArray()))
		}
	}
	return ks
}

// heldManifest decodes the manifest of the dataset at dir.
func heldManifest(t *testing.T, dir string) dataset.Manifest {
	t.Helper()
	var m dataset.Manifest
	b, err := os.ReadFile(filepath.Join(dir, dataset.ManifestName))
	if err != nil || json.Unmarshal(b, &m) != nil {
		t.Fatalf("manifest of %s: %v", dir, err)
	}
	return m
}

// noSentinel fails if a key, or a name or the bytes of a file below dirs,
// holds the sentinel.
func noSentinel(t *testing.T, keys []string, dirs ...string) {
	t.Helper()
	for _, k := range keys {
		if strings.Contains(k, sentinel) {
			t.Errorf("row %q is outside the held tree", k)
		}
	}
	for _, d := range dirs {
		err := filepath.WalkDir(d, func(p string, e fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if strings.Contains(e.Name(), sentinel) {
				t.Errorf("%s is named for the outside tree", p)
			}
			if e.Type().IsRegular() {
				b, err := os.ReadFile(p)
				if err != nil {
					return err
				}
				if bytes.Contains(b, []byte(sentinel)) {
					t.Errorf("%s holds the outside tree's name", p)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// TestListHeldRootSwapped: a directory held open is listed as it is held,
// whatever its path names by the time the run starts: its parent renamed
// away and another tree put in its place, the directory itself renamed
// away and replaced, or replaced by a symbolic link to another tree. Each
// swap is made after the open and before List, and undone after it, as
// an attacker would before a check of the path; no row, file name or file
// of the run holds the other tree's sentinel.
func TestListHeldRootSwapped(t *testing.T) {
	for _, c := range []struct {
		name string
		swap func(t *testing.T, base string) (undo func())
	}{
		{"parent renamed", func(t *testing.T, base string) func() {
			rename(t, filepath.Join(base, "parent"), filepath.Join(base, "parent.away"))
			populate(t, base, "parent/held/"+sentinel, "parent/held/sub/"+sentinel+".2")
			return func() {
				must(t, os.RemoveAll(filepath.Join(base, "parent")))
				rename(t, filepath.Join(base, "parent.away"), filepath.Join(base, "parent"))
			}
		}},
		{"directory renamed", func(t *testing.T, base string) func() {
			rename(t, filepath.Join(base, "parent", "held"), filepath.Join(base, "parent", "held.away"))
			populate(t, base, "parent/held/"+sentinel, "parent/held/sub/"+sentinel+".2")
			return func() {
				must(t, os.RemoveAll(filepath.Join(base, "parent", "held")))
				rename(t, filepath.Join(base, "parent", "held.away"), filepath.Join(base, "parent", "held"))
			}
		}},
		{"directory replaced by a link", func(t *testing.T, base string) func() {
			rename(t, filepath.Join(base, "parent", "held"), filepath.Join(base, "parent", "held.away"))
			populate(t, base, "outside/"+sentinel, "outside/sub/"+sentinel+".2")
			must(t, os.Symlink(filepath.Join(base, "outside"), filepath.Join(base, "parent", "held")))
			return func() {
				must(t, os.Remove(filepath.Join(base, "parent", "held")))
				rename(t, filepath.Join(base, "parent", "held.away"), filepath.Join(base, "parent", "held"))
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			base := t.TempDir()
			held := filepath.Join(base, "parent", "held")
			populate(t, base, "parent/held/a", "parent/held/sub/b", "parent/held/sub/deeper/c")
			dir := hold(t, held)
			undo := c.swap(t, base)
			out := filepath.Join(t.TempDir(), "ds")
			r, err := List(context.Background(), ListOptions{Root: &HeldRoot{Dir: dir, URI: "file://" + held, Prefix: "vol/held/"}, Output: out, Report: filepath.Join(out, "..", "report.json")})
			undo()
			if err != nil || !r.Complete {
				t.Fatalf("%+v %v", r, err)
			}
			keys := heldKeys(t, out)
			want := []string{"vol/held/a", "vol/held/sub/", "vol/held/sub/b", "vol/held/sub/deeper/", "vol/held/sub/deeper/c"}
			if !slices.Equal(keys, want) {
				t.Errorf("keys %q, want %q", keys, want)
			}
			noSentinel(t, keys, filepath.Dir(out))
			// The held directory is the caller's: List leaves it open.
			if _, err := dir.Stat(); err != nil {
				t.Errorf("the held directory was closed: %v", err)
			}
		})
	}
}

func rename(t *testing.T, from, to string) {
	t.Helper()
	must(t, os.Rename(from, to))
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// TestListHeldRootManifest: the manifest records the held root's URI as
// source.uri, kind local, and its prefix as the scope (prefix, or whole
// for none), every key is the prefix and the path below the held
// directory, and the run report names the URI. An output inside the held
// tree is left out of it; the held directory itself is refused as the
// output.
func TestListHeldRootManifest(t *testing.T) {
	for _, c := range []struct {
		prefix, kind string
	}{{"tenant/a b/", "prefix"}, {"", "whole"}} {
		t.Run(c.kind, func(t *testing.T) {
			held := t.TempDir()
			populate(t, held, "x", "d/y", "empty/")
			out := filepath.Join(held, "d", "out") // inside the held tree: left out
			report := filepath.Join(t.TempDir(), "report.json")
			const uri = "storage://vol-1/root"
			r, err := List(context.Background(), ListOptions{Root: &HeldRoot{Dir: hold(t, held), URI: uri, Prefix: c.prefix}, Output: out, Report: report})
			if err != nil || !r.Complete || r.Status != ListCompleted {
				t.Fatalf("%+v %v", r, err)
			}
			m := heldManifest(t, out)
			if m.Source.Kind != "local" || m.Source.URI != uri || m.Scope.Kind != c.kind || m.Scope.Prefix != c.prefix {
				t.Errorf("source %+v scope %+v", m.Source, m.Scope)
			}
			if !m.Coverage.Complete || !slices.ContainsFunc(m.Coverage.Filters, func(f reader.Filter) bool { return f.Filter == "one_file_system" }) {
				t.Errorf("coverage %+v", m.Coverage)
			}
			if !slices.Equal(m.Coverage.Exclusions, []string{c.prefix + "d/out/"}) {
				t.Errorf("exclusions %q", m.Coverage.Exclusions)
			}
			var want []string
			for _, k := range []string{"d/", "d/y", "empty/", "x"} {
				want = append(want, c.prefix+k)
			}
			keys := heldKeys(t, out)
			if slices.Contains(keys, c.prefix) {
				t.Errorf("dataset contains a row for the held directory itself at key %q", c.prefix)
			}
			if !slices.Equal(keys, want) {
				t.Errorf("keys %q, want %q", keys, want)
			}
			var rep struct {
				Invocation struct {
					Source string `json:"source"`
				} `json:"invocation"`
			}
			b, err := os.ReadFile(report)
			if err != nil || json.Unmarshal(b, &rep) != nil || rep.Invocation.Source != uri {
				t.Errorf("report: %s %v", b, err)
			}
		})
	}

	// An empty directory is an output a run may take: the held one is not.
	held := t.TempDir()
	r, err := List(context.Background(), ListOptions{Root: &HeldRoot{Dir: hold(t, held), URI: "u"}, Output: held})
	if err == nil || r.Status != ListFailed || !strings.Contains(err.Error(), "the output is the listed directory") {
		t.Errorf("the held directory as the output: %+v %v", r, err)
	}
	if _, err := os.Stat(filepath.Join(held, dataset.ManifestName)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a dataset of the held directory was written into it: %v", err)
	}
}

// A replacement stages a new dataset under the old one. The output
// boundary applies to the destination, including when reached by an alias.
func TestListHeldRootOverwrite(t *testing.T) {
	held := t.TempDir()
	populate(t, held, "entry")
	out := filepath.Join(held, "out")
	opts := ListOptions{Root: &HeldRoot{Dir: hold(t, held), URI: "u"}, Output: out}
	_, err := List(context.Background(), opts)
	must(t, err)
	opts.Overwrite = true
	_, err = List(context.Background(), opts)
	must(t, err)
	if got := heldKeys(t, out); !slices.Equal(got, []string{"entry"}) {
		t.Errorf("replacement listed its own destination: %q", got)
	}
	before, err := os.ReadFile(filepath.Join(out, dataset.ManifestName))
	must(t, err)
	opts.Root.Dir = hold(t, out)
	opts.Output = filepath.Join(t.TempDir(), "alias")
	must(t, os.Symlink(out, opts.Output))
	if _, err := List(context.Background(), opts); err == nil || !strings.Contains(err.Error(), "the output is the listed directory") {
		t.Errorf("overwrite of the held directory: %v", err)
	}
	after, err := os.ReadFile(filepath.Join(out, dataset.ManifestName))
	must(t, err)
	if !bytes.Equal(before, after) {
		t.Error("overwrite changed the held directory's manifest")
	}
}

// TestListHeldRootRefused: a held root is refused as usage without its
// descriptor or URI, with a prefix that is no directory key, with a prefix
// or URI that is not UTF-8, and with a Source besides.
func TestListHeldRootRefused(t *testing.T) {
	dir := hold(t, t.TempDir())
	for name, opts := range map[string]ListOptions{
		"no descriptor":     {Root: &HeldRoot{URI: "u"}},
		"no URI":            {Root: &HeldRoot{Dir: dir}},
		"a Source besides":  {Root: &HeldRoot{Dir: dir, URI: "u"}, Source: t.TempDir()},
		"prefix without /":  {Root: &HeldRoot{Dir: dir, URI: "u", Prefix: "a"}},
		"prefix from the /": {Root: &HeldRoot{Dir: dir, URI: "u", Prefix: "/a/"}},
		"prefix with ..":    {Root: &HeldRoot{Dir: dir, URI: "u", Prefix: "a/../"}},
		"prefix with a NUL": {Root: &HeldRoot{Dir: dir, URI: "u", Prefix: "a\x00/"}},
		"prefix with a //":  {Root: &HeldRoot{Dir: dir, URI: "u", Prefix: "a//"}},
		"prefix /":          {Root: &HeldRoot{Dir: dir, URI: "u", Prefix: "/"}},
		"prefix not UTF-8":  {Root: &HeldRoot{Dir: dir, URI: "u", Prefix: "a\xff/"}},
		"URI not UTF-8":     {Root: &HeldRoot{Dir: dir, URI: "u\xff"}},
		"metadata names":    {Root: &HeldRoot{Dir: dir, URI: "u"}, Metadata: "names"},
	} {
		t.Run(name, func(t *testing.T) {
			opts.Output = filepath.Join(t.TempDir(), "ds")
			r, err := List(context.Background(), opts)
			if !errors.Is(err, ErrUsage) || r.ExitCode != 2 {
				t.Errorf("%+v %v", r, err)
			}
			if _, err := os.Stat(opts.Output); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("a refused run wrote its output: %v", err)
			}
		})
	}
}

// TestListHeldRootNotResumed: a local listing keeps no journal, so a run
// from a held root that failed is not resumable, and swath resume of its
// output refuses it without listing anything: not the path its URI names,
// which here holds a tree with the sentinel.
func TestListHeldRootNotResumed(t *testing.T) {
	held, named := t.TempDir(), t.TempDir()
	populate(t, held, "a", "b/c")
	populate(t, named, sentinel)
	injected := errors.New("injected: the part cannot be created")
	var fired atomic.Bool
	defer faults.Set(func(p string) error {
		if p == "part-create" {
			fired.Store(true)
			return injected
		}
		return nil
	})()
	out := filepath.Join(t.TempDir(), "ds")
	r, err := List(context.Background(), ListOptions{Root: &HeldRoot{Dir: hold(t, held), URI: named, Prefix: "p/"}, Output: out})
	if !fired.Load() || err == nil || !strings.Contains(err.Error(), injected.Error()) || r.Resumable || r.Complete {
		t.Fatalf("the failed run (part-create fault fired: %v): %+v %v", fired.Load(), r, err)
	}
	faults.Set(nil)
	var stdout, stderr bytes.Buffer
	if code := Main(context.Background(), "", []string{"resume", out}, &stdout, &stderr); code == 0 || !strings.Contains(stderr.String(), "nothing to resume") {
		t.Errorf("swath resume of a held run: exit %d: %s", code, stderr.String())
	}
	if _, err := os.Stat(filepath.Join(out, dataset.ManifestName)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the resume published a dataset: %v", err)
	}
	noSentinel(t, nil, filepath.Dir(out))
}

// A journal in a refused destination belongs to an earlier run.
func TestListHeldRootForeignJournal(t *testing.T) {
	out := t.TempDir()
	j, err := journal.Create(out, journal.Identity{Tool: "swath"}, []string{"list", "s3://bucket"})
	must(t, err)
	must(t, j.Close())
	r, err := List(context.Background(), ListOptions{Root: &HeldRoot{Dir: hold(t, t.TempDir()), URI: "u"}, Output: out})
	if err == nil || r.Resumable {
		t.Fatalf("held run against a previous journal: %+v %v", r, err)
	}
}

// TestListHeldRootAsPath: a symbolic link and an unreadable directory
// below a held root are listed as for the same tree given as Source: the
// link as itself, never followed, the unreadable directory's row without
// its subtree and counted unreadable, the coverage incomplete and the
// outcome the same; the keys differ by the prefix only.
func TestListHeldRootAsPath(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a directory without permission")
	}
	base := t.TempDir()
	tree := filepath.Join(base, "tree")
	populate(t, base, "tree/a", "tree/locked/hidden", "tree/z/y", "outside/"+sentinel)
	must(t, os.Symlink(filepath.Join(base, "outside"), filepath.Join(tree, "link")))
	must(t, os.Chmod(filepath.Join(tree, "locked"), 0))
	t.Cleanup(func() { os.Chmod(filepath.Join(tree, "locked"), 0o755) })

	asPath := filepath.Join(t.TempDir(), "path")
	rp, errp := List(context.Background(), ListOptions{Source: tree, Output: asPath})
	asHeld := filepath.Join(t.TempDir(), "held")
	rh, errh := List(context.Background(), ListOptions{Root: &HeldRoot{Dir: hold(t, tree), URI: "u", Prefix: "p/"}, Output: asHeld})
	if rp != rh || (errp == nil) != (errh == nil) {
		t.Errorf("as a path: %+v %v; held: %+v %v", rp, errp, rh, errh)
	}
	if rh.Complete || rh.ExitCode != 3 || !errors.Is(errp, ErrIncomplete) || !errors.Is(errh, ErrIncomplete) {
		t.Errorf("held: %+v %v; as a path: %v; want ErrIncomplete", rh, errh, errp)
	}
	pk, hk := heldKeys(t, asPath), heldKeys(t, asHeld)
	want := []string{"a", "link", "locked/", "z/", "z/y"}
	if !slices.Equal(pk, want) {
		t.Errorf("as a path: keys %q, want %q", pk, want)
	}
	for i := range want {
		want[i] = "p/" + want[i]
	}
	if !slices.Equal(hk, want) {
		t.Errorf("held: keys %q, want %q", hk, want)
	}
	noSentinel(t, hk, asHeld)
	pm, hm := heldManifest(t, asPath), heldManifest(t, asHeld)
	if hm.Coverage.Complete || hm.Coverage.Unreadable != 1 || pm.Coverage.Unreadable != hm.Coverage.Unreadable {
		t.Errorf("coverage as a path %+v, held %+v", pm.Coverage, hm.Coverage)
	}
}

// TestListHeldRootOutputSpelling: the held directory is refused as the
// output however it is spelled, here through a name that does not exist
// followed by "..", and the refusal writes nothing into it.
func TestListHeldRootOutputSpelling(t *testing.T) {
	held := t.TempDir()
	out := filepath.Join(held, "missing") + string(filepath.Separator) + ".."
	r, err := List(context.Background(), ListOptions{Root: &HeldRoot{Dir: hold(t, held), URI: "u"}, Output: out})
	if err == nil || r.Status != ListFailed || !strings.Contains(err.Error(), "the output is the listed directory") {
		t.Errorf("the held directory as the output %q: %+v %v", out, r, err)
	}
	ents, err := os.ReadDir(held)
	must(t, err)
	if len(ents) != 0 {
		var names []string
		for _, e := range ents {
			names = append(names, e.Name())
		}
		t.Errorf("a refused run wrote into the held directory: %q", names)
	}
}

// TestListHeldRootRelativeOutput: an output named relative to a working
// directory below the held directory is left out of the listing, its
// replacement's old parts included.
func TestListHeldRootRelativeOutput(t *testing.T) {
	held := t.TempDir()
	populate(t, held, "x", "sub/y")
	t.Chdir(filepath.Join(held, "sub"))
	opts := ListOptions{Root: &HeldRoot{Dir: hold(t, held), URI: "u", Prefix: "p/"}, Output: "out"}
	want := []string{"p/sub/", "p/sub/y", "p/x"}
	for _, overwrite := range []bool{false, true} {
		opts.Overwrite = overwrite
		_, err := List(context.Background(), opts)
		must(t, err)
		if got := heldKeys(t, "out"); !slices.Equal(got, want) {
			t.Errorf("overwrite %v: keys %q, want %q", overwrite, got, want)
		}
		if ex := heldManifest(t, "out").Coverage.Exclusions; !slices.Equal(ex, []string{"p/sub/out/"}) {
			t.Errorf("overwrite %v: exclusions %q", overwrite, ex)
		}
	}
}

// TestListHeldRootOverwriteCase: on a case-insensitive filesystem, a
// replacement whose output is spelled in another case than the directory
// stores is still left out of the listing.
func TestListHeldRootOverwriteCase(t *testing.T) {
	held := t.TempDir()
	populate(t, held, "entry")
	opts := ListOptions{Root: &HeldRoot{Dir: hold(t, held), URI: "u"}, Output: filepath.Join(held, "out")}
	_, err := List(context.Background(), opts)
	must(t, err)
	lower, err := os.Stat(opts.Output)
	must(t, err)
	opts.Output, opts.Overwrite = filepath.Join(held, "OUT"), true
	if upper, err := os.Stat(opts.Output); err != nil || !os.SameFile(lower, upper) {
		t.Skipf("the filesystem of %s is case-sensitive: OUT does not name out (dataset.TestStoredName covers the name's recovery)", held)
	}
	_, err = List(context.Background(), opts)
	must(t, err)
	if got := heldKeys(t, opts.Output); !slices.Equal(got, []string{"entry"}) {
		t.Errorf("replacement through %s listed its own destination: %q", opts.Output, got)
	}
}

// TestListHeldRootSymlinkedWorkingDir: from a working directory reached
// through a symbolic link ($PWD logical/link, the link to physical/sub),
// the output ../held names logical/held as the writer resolves it, not
// physical/held as the kernel does: the run refuses it as the held
// directory and writes nothing into it.
func TestListHeldRootSymlinkedWorkingDir(t *testing.T) {
	base := t.TempDir()
	populate(t, base, "physical/sub/", "logical/held/")
	held := filepath.Join(base, "logical", "held")
	link := filepath.Join(base, "logical", "link")
	must(t, os.Symlink(filepath.Join(base, "physical", "sub"), link))
	t.Chdir(link) // and $PWD
	if wd, err := os.Getwd(); err != nil || wd != link {
		t.Fatalf("the working directory is %q, not %q: %v", wd, link, err)
	}
	r, err := List(context.Background(), ListOptions{Root: &HeldRoot{Dir: hold(t, held), URI: "u"}, Output: "../held"})
	if err == nil || r.Status != ListFailed || !strings.Contains(err.Error(), "the output is the listed directory") {
		t.Errorf("../held from %s: %+v %v", link, r, err)
	}
	for _, d := range []string{held, filepath.Join(base, "physical")} {
		ents, err := os.ReadDir(d)
		must(t, err)
		var names []string
		for _, e := range ents {
			names = append(names, e.Name())
		}
		if d == held && len(names) != 0 || d != held && !slices.Equal(names, []string{"sub"}) {
			t.Errorf("the refused run wrote into %s: %q", d, names)
		}
	}
}

// TestListHeldRootSymlinkedWorkingDirText: the held text output
// ../held/rows.jsonl, from the same symbolically linked working directory,
// is the file logical/held/rows.jsonl, made absolute once from $PWD: it is
// written there, inside the held directory, which leaves it out of its own
// rows, and nothing is written into physical/held, the parent the kernel
// resolves.
func TestListHeldRootSymlinkedWorkingDirText(t *testing.T) {
	base := t.TempDir()
	populate(t, base, "physical/sub/", "physical/held/", "logical/held/a")
	held := filepath.Join(base, "logical", "held")
	link := filepath.Join(base, "logical", "link")
	must(t, os.Symlink(filepath.Join(base, "physical", "sub"), link))
	t.Chdir(link) // and $PWD
	if wd, err := os.Getwd(); err != nil || wd != link {
		t.Fatalf("the working directory is %q, not %q: %v", wd, link, err)
	}

	r, err := List(context.Background(), ListOptions{Root: &HeldRoot{Dir: hold(t, held), URI: "u"}, Output: "../held/rows.jsonl", Format: "jsonl"})
	if err != nil || r.Status != ListCompleted {
		t.Fatalf("../held/rows.jsonl from %s: %+v %v", link, r, err)
	}
	rows, err := os.ReadFile(filepath.Join(held, "rows.jsonl"))
	if err != nil {
		t.Fatalf("no rows at the documented destination: %v", err)
	}
	var keys []string
	for l := range strings.Lines(string(rows)) {
		var row struct{ Key string }
		must(t, json.Unmarshal([]byte(l), &row))
		keys = append(keys, row.Key)
	}
	if !slices.Equal(keys, []string{"a"}) {
		t.Errorf("rows.jsonl lists %q, want [a]", keys)
	}
	for d, want := range map[string][]string{held: {"a", "rows.jsonl"}, filepath.Join(base, "physical", "held"): nil} {
		ents, err := os.ReadDir(d)
		must(t, err)
		var names []string
		for _, e := range ents {
			names = append(names, e.Name())
		}
		if !slices.Equal(names, want) {
			t.Errorf("%s holds %q, want %q", d, names, want)
		}
	}
}

// TestListHeldRootRefusedWritesNothing: a held directory without the
// identity the dataset records is refused before anything is written, the
// requested report included, and the refusal never quotes the URI, which
// is the caller's opaque label and may hold a secret.
func TestListHeldRootRefusedWritesNothing(t *testing.T) {
	const secret = "SECRET"
	dir := hold(t, t.TempDir())
	for name, root := range map[string]HeldRoot{
		"no descriptor":    {URI: "s3://bucket/path?token=" + secret},
		"no URI":           {Dir: dir},
		"URI not UTF-8":    {Dir: dir, URI: "s3://bucket/path?token=" + secret + "\xff"},
		"prefix not UTF-8": {Dir: dir, URI: "s3://bucket/path?token=" + secret, Prefix: "a\xff/"},
		"prefix with ..":   {Dir: dir, URI: "s3://bucket/path?token=" + secret, Prefix: "a/../"},
	} {
		t.Run(name, func(t *testing.T) {
			side := t.TempDir()
			var stdout, stderr bytes.Buffer
			opts := ListOptions{Root: &root, Output: filepath.Join(side, "ds"), Report: filepath.Join(side, "report.json"), Stdout: &stdout, Stderr: &stderr}
			r, err := List(context.Background(), opts)
			if !errors.Is(err, ErrUsage) || r.ExitCode != 2 {
				t.Errorf("%+v %v", r, err)
			}
			if err != nil && strings.Contains(err.Error(), secret) || strings.Contains(stdout.String()+stderr.String(), secret) {
				t.Errorf("the refusal quotes the URI: %v; stdout %q; stderr %q", err, stdout.String(), stderr.String())
			}
			if ents, err := os.ReadDir(side); err != nil || len(ents) != 0 {
				t.Errorf("the refused run wrote %v: %v", ents, err)
			}
		})
	}
}

// The held directory is protected by identity even after its original name
// is replaced. The caller's opaque URI is not a path used by this check.
func TestListHeldRootSideFiles(t *testing.T) {
	for _, tc := range []struct {
		name, side string
		rename     bool
	}{
		{"existing report", "item", false},
		{"directory itself", ".", false},
		{"renamed directory", "item", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			src := filepath.Join(base, "src")
			if err := os.Mkdir(src, 0o755); err != nil {
				t.Fatal(err)
			}
			populate(t, src, "item")
			dir := hold(t, src)
			if tc.rename {
				moved := filepath.Join(base, "moved")
				if err := os.Rename(src, moved); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(src, 0o755); err != nil {
					t.Fatal(err)
				}
				src = moved
			}
			out := filepath.Join(base, "out")
			r, err := List(context.Background(), ListOptions{Root: &HeldRoot{Dir: dir, URI: "opaque-label"}, Output: out, Report: filepath.Join(src, tc.side), Stdout: io.Discard, Stderr: io.Discard})
			if !errors.Is(err, ErrUsage) || r.ExitCode != 2 || !strings.Contains(err.Error(), "local source") {
				t.Errorf("exit %d (%v), want local source usage refusal", r.ExitCode, err)
			}
			if b, err := os.ReadFile(filepath.Join(src, "item")); err != nil || string(b) != "item" {
				t.Errorf("source bytes changed: %q (%v)", b, err)
			}
			if _, err := os.Stat(out); !os.IsNotExist(err) {
				t.Errorf("refused run created output: %v", err)
			}
		})
	}
}
