// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const emptyMD5 = "d41d8cd98f00b204e9800998ecf8427e" // of no bytes

// manifestFile is a file of the lines.
func manifestFile(t *testing.T, lines ...string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "manifest.jsonl")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// What plan -keys prints is a manifest of the corpus, every hostile key
// included, whatever the order of its lines. With a row less, or without one
// MD5, it is a manifest of something else.
func TestManifestOfTheCorpus(t *testing.T) {
	for _, tc := range []struct{ kind, where, digest string }{
		{"aws", "s3://bkt/r1", awsDigest},
		{"gcs", "gs://bkt/r1", coreDigest},
	} {
		var out, errs bytes.Buffer
		if code := command(context.Background(), []string{"plan", tc.where, "-store", tc.kind, "-keys"}, &out, &errs); code != 0 {
			t.Fatalf("%s: exit %d\n%s", tc.kind, code, errs.String())
		}
		k, err := lookup(tc.kind)
		if err != nil {
			t.Fatal(err)
		}
		st, err := siteAt(tc.where, k)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
		slices.Reverse(lines)
		got, err := st.manifest(manifestFile(t, lines...))
		if err != nil {
			t.Fatalf("%s: %v", tc.kind, err)
		}
		n := len(lines)
		if named := fmt.Sprintf("a manifest of corpus c1: %d objects, sha256 %s", n, tc.digest); got.String() != named {
			t.Errorf("%s: the check would print %q, want %q", tc.kind, got, named)
		}
		if got.From != fromManifest || got.Corpus != "c1" || got.Digest != tc.digest || got.Objects != n || got.WithMD5 != n || got.WithoutMD5 != 0 {
			t.Errorf("%s: from %s, %d rows with an MD5 and %d without; want a manifest whose every row has one", tc.kind, got.From, got.WithMD5, got.WithoutMD5)
		}
		if !slices.Equal(got.rows, st.expectation().rows) {
			t.Errorf("%s: the manifest's rows are not the generator's", tc.kind)
		}
		if less, err := st.manifest(manifestFile(t, lines[1:]...)); err != nil || less.Corpus != "" || less.Objects != n-1 {
			t.Errorf("%s: a row less: %s, %v; want no corpus named", tc.kind, less, err)
		}
		cut := strings.Index(lines[0], `,"md5"`)
		lines[0] = lines[0][:cut] + "}"
		if less, err := st.manifest(manifestFile(t, lines...)); err != nil || less.Corpus != "" || less.WithMD5 != n-1 || less.WithoutMD5 != 1 {
			t.Errorf("%s: an MD5 less: %s, %v; want no corpus named, and one row without", tc.kind, less, err)
		}
	}
}

// A manifest is read whole and as it is written, or refused at the line that
// is wrong.
func TestParseManifest(t *testing.T) {
	const a = `{"key":"p/a","size":1}` + "\n"
	for _, tc := range []struct{ name, in, want string }{
		{"blank line", a + "\n", "line 2: not one JSON object"},
		{"torn line", a + `{"key":"p/b","si`, "line 2: not one JSON object"},
		{"two objects on a line", `{"key":"p/a","size":1}{"key":"p/b","size":1}`, "line 1: not one JSON object"},
		{"not an object", a + `["p/b",1]`, "line 2: not one JSON object"},
		{"unknown field", a + `{"key":"p/b","size":1,"etag":"x"}`, `line 2: unknown field "etag"`},
		{"a field in another case", `{"Key":"p/a","size":1}`, `line 1: unknown field "Key"`},
		{"repeated field", `{"key":"p/a","key":"p/b","size":1}`, `line 1: the field "key" is repeated`},
		{"no key", `{"size":1}`, "line 1: a row needs a key and a size"},
		{"no size", `{"key":"p/a"}`, "line 1: a row needs a key and a size"},
		{"empty key", `{"key":"","size":1}`, "line 1: key is not a string, or is empty"},
		{"negative size", a + `{"key":"p/b","size":-1}`, "line 2: size is not a whole number"},
		{"fractional size", `{"key":"p/a","size":1.5}`, "line 1: size is not a whole number"},
		{"size as a string", `{"key":"p/a","size":"1"}`, "line 1: size is not a whole number"},
		{"null MD5", `{"key":"p/a","size":1,"md5":null}`, "line 1: md5 is not 32 lowercase hex digits"},
		{"empty MD5", `{"key":"p/a","size":1,"md5":""}`, "line 1: md5 is not 32 lowercase hex digits"},
		{"MD5 in upper case", `{"key":"p/a","size":1,"md5":"` + strings.ToUpper(emptyMD5) + `"}`, "line 1: md5 is not 32 lowercase hex digits"},
		{"invalid UTF-8", a + "{\"key\":\"p/\xff\",\"size\":1}", "line 2: not valid UTF-8"},
		{"a high surrogate alone", `{"key":"p/\ud83d","size":1}`, `line 1: a \u escape is half of a surrogate pair`},
		{"a low surrogate alone", `{"key":"p/\\\uDE00","size":1}`, `line 1: a \u escape is half of a surrogate pair`},
		{"repeated key", a + `{"key":"p/b","size":1}` + "\n" + `{"key":"p/\u0061","size":2}`, `line 3: "p/a" is on line 1 too`},
		{"key outside the prefix", a + `{"key":"pp/a","size":1}`, `line 2: "pp/a" is not under the source's prefix "p/"`},
		{"sizes past an int64", `{"key":"p/a","size":9223372036854775807}` + "\n" + `{"key":"p/b","size":0}` + "\n" + `{"key":"p/c","size":1}`, "line 3: the sizes up to here add up to more than 9223372036854775807 bytes"},
		{"no rows", "", "the manifest has no rows"},
	} {
		if rows, err := parseManifest([]byte(tc.in), "p/"); err == nil || !strings.HasPrefix(err.Error(), tc.want) {
			t.Errorf("%s: %v, %v; want %s", tc.name, rows, err, tc.want)
		}
	}

	// The largest total is still one.
	if rows, err := parseManifest([]byte(`{"key":"p/a","size":9223372036854775806}`+"\n"+`{"key":"p/b","size":1}`), "p/"); err != nil || totals("p/", rows)[0].Size != math.MaxInt64 {
		t.Errorf("%v, %v; want a total of %d", rows, err, int64(math.MaxInt64))
	}

	// Keys keep their bytes, and are sorted by them: U+FFFD, the backslash
	// before a "ud83d" that is text, both spellings of one accent, spaces.
	keys := []string{"p/", "p/ x ", "p/%41", "p/../x", "p//", "p/\\ud83d", "p/e\u0301", "p/\u00e9", "p/\ufffd", "p/\U0001F600"}
	in := `{"key":"p/\ud83d\ude00","size":0}
{"size":0,"key":"p/\ufffd"}
{"key":"p/é","size":0}
` + "{\"key\":\"p/e\u0301\",\"size\":0}\r" + `
{"key":"p/\\ud83d","size":0}
{"key":"p//","size":0}
{"key":"p/../x","size":0}
{"key":"p/%41","size":0}
{"key":"p/ x ","size":0}
{"key":"p/","size":0}`
	rows, err := parseManifest([]byte(in), "p/")
	var got []string
	for _, r := range rows {
		got = append(got, r.key)
	}
	if err != nil || !slices.Equal(got, keys) {
		t.Errorf("the keys are %q (%v), want %q", got, err, keys)
	}
}

// A row that tells no MD5 is held to everything else; its neighbors are still
// held to theirs.
func TestCompareWithoutMD5(t *testing.T) {
	want := []row{{key: "a", size: 1, md5: notCompared}, {key: "b", size: 2, md5: "mb"}}
	listed := []row{{key: "a", size: 1, md5: "any"}, {key: "b", size: 2, md5: "mb"}}
	if d := compare(want, listed, window{}); d.Count != 0 {
		t.Errorf("%q, want no difference", d.Sample)
	}
	listed[0].size, listed[1].md5 = 9, "other"
	if d := compare(want, listed, window{}); !slices.Equal(d.Sample, []string{`"a" has size 9, want 1`, `"b" has MD5 "other", want "mb"`}) {
		t.Errorf("%q, want a's size and b's MD5", d.Sample)
	}
}

// A bucket that something else filled is checked against its manifest: at the
// bucket's root, and under a prefix that no fill takes. The check is as exact
// as for the corpus, and a manifest it refuses costs no request.
func TestCheckAgainstAManifest(t *testing.T) {
	bin := swathFor(t)
	s, st := serve(t, "aws")
	long := strings.Repeat("long ", 195) + "%/" // the corpus does not fit under it
	for key, body := range map[string]string{"top.txt": "one", "notes/a b.txt": "two", "notes/": "", long + "x": "three", long + "x\ny": ""} {
		s.add(t, key, body)
	}
	line := func(key, body string, hashed bool) string {
		o := map[string]any{"key": key, "size": len(body)}
		if hashed {
			o["md5"] = expectedMD5(body)
		}
		b, err := json.Marshal(o)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	under := []string{line(long+"x\ny", "", true), line(long+"x", "three", true)}
	whole := append([]string{line("top.txt", "one", true), line("notes/a b.txt", "two", false), line("notes/", "", true)}, under...)
	replaced := func(i int, by string) []string {
		out := slices.Clone(whole)
		out[i] = by
		return out
	}
	public := func(_ int, _ http.ResponseWriter, r *http.Request) bool {
		r.Header.Set("Authorization", "any")
		return false
	}
	huge := manifestFile(t)
	if err := os.Truncate(huge, maxManifest+1); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, where string
		lines       []string
		more        []string // arguments
		public      bool
		code        int
		want        string
		with        int // rows with an MD5, for a check that begins
	}{
		{name: "the bucket", where: "s3://bkt", lines: whole, want: "; 4 with an MD5 to compare, 1 without\n", with: 4},
		{name: "a prefix no fill takes", where: "s3://bkt/" + long, lines: under, want: "; 2 with an MD5 to compare, 0 without\n", with: 2},
		{name: "another MD5", where: "s3://bkt", lines: replaced(0, line("top.txt", "two", true)), code: 1, want: `"top.txt" has MD5 "` + expectedMD5("one"), with: 4},
		{name: "another size", where: "s3://bkt", lines: replaced(1, line("notes/a b.txt", "longer", false)), code: 1, want: `"notes/a b.txt" has size 3, want 6`, with: 4},
		{name: "an object more", where: "s3://bkt", lines: whole[1:], code: 1, want: `"top.txt" is extra`, with: 3},
		{name: "an object less", where: "s3://bkt", lines: append(slices.Clone(whole), line("gone", "", true)), code: 1, want: `"gone" is missing`, with: 5},
		{name: "public", where: "s3://bkt", lines: whole, public: true, code: 1, want: "anonymous   fail ", with: 4},
		{name: "public, not asked", where: "s3://bkt", lines: whole, public: true, more: []string{"-anonymous=false"}, want: "anonymous   skipped ", with: 4},
		{name: "public, told last", where: "s3://bkt", lines: whole, public: true, more: []string{"-anonymous=false"}, want: "s3://bkt/: pass without the anonymous case, ", with: 4},
		{name: "a key elsewhere", where: "s3://bkt/notes", lines: whole, code: 2, want: `line 1: "top.txt" is not under the source's prefix "notes/"`},
		{name: "no such file", where: "s3://bkt", more: []string{"-manifest", "absent"}, code: 2, want: "absent"},
		{name: "a device", where: "s3://bkt", more: []string{"-manifest", os.DevNull}, code: 2, want: "the manifest is not a regular file"},
		{name: "a file too large", where: "s3://bkt", more: []string{"-manifest", huge}, code: 2, want: "the manifest is 1073741825 bytes, over the 1073741824 that are read"},
		{name: "no file named", where: "s3://bkt/r1", more: []string{"-manifest", ""}, code: 2, want: "no file is named"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s.hook(nil)
			if tc.public {
				s.hook(public)
			}
			before, dir := s.seen(), t.TempDir()
			args := []string{"check", tc.where, "-store", "aws", "-endpoint-url", st.endpoint, "-s3-region", st.region, "-swath", bin, "-out", dir}
			if tc.lines != nil {
				args = append(args, "-manifest", manifestFile(t, tc.lines...))
			}
			var out bytes.Buffer
			if code := command(context.Background(), append(args, tc.more...), &out, &out); code != tc.code || !strings.Contains(out.String(), tc.want) {
				t.Fatalf("exit %d\n%s\nwant exit %d and %q", code, out.String(), tc.code, tc.want)
			}
			if tc.code == 2 {
				if n := s.seen() - before; n != 0 {
					t.Errorf("the store saw %d requests, want none", n)
				}
				return
			}
			b, err := os.ReadFile(filepath.Join(dir, "report.json"))
			if err != nil {
				t.Fatal(err)
			}
			var r struct {
				Expected map[string]any
				Runs     []struct {
					Case, Verdict string
					Requests      int
				}
			}
			if err := json.Unmarshal(b, &r); err != nil {
				t.Fatal(err)
			}
			want := map[string]any{"from": "manifest", "objects": len(tc.lines), "with_md5": tc.with, "without_md5": len(tc.lines) - tc.with, "sha256": digestOfLines(t, tc.lines)}
			if fmt.Sprint(r.Expected) != fmt.Sprint(want) {
				t.Errorf("the report expects %v, want %v", r.Expected, want)
			}
			// Every case is in the report, and only the one left out is not asked.
			skips := slices.Contains(tc.more, "-anonymous=false")
			last := r.Runs[len(r.Runs)-1]
			if len(r.Runs) != 4 || last.Case != anonymousCase || (last.Verdict == skipped) != skips || (last.Requests == 0) != skips {
				t.Errorf("the runs are %+v; want four, the last skipped: %t", r.Runs, skips)
			}
		})
	}
}

// digestOfLines is the digest of a manifest's lines, made here without the
// tool's own: of each row, by the bytes of its key, the key's length, a colon,
// the key, the size and the MD5, if any, with a space between and a line break
// after.
func digestOfLines(t *testing.T, lines []string) string {
	t.Helper()
	byKey := map[string]string{}
	for _, line := range lines {
		var o struct {
			Key  string
			Size int64
			MD5  string
		}
		if err := json.Unmarshal([]byte(line), &o); err != nil {
			t.Fatal(err)
		}
		byKey[o.Key] = fmt.Sprintf("%d:%s %d %s\n", len(o.Key), o.Key, o.Size, o.MD5)
	}
	h := sha256.New()
	for _, key := range slices.Sorted(maps.Keys(byKey)) {
		h.Write([]byte(byKey[key]))
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func expectedMD5(body string) string { return hexOf(base64MD5([]byte(body))) }
