// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package filter

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/shellword"
)

type obj struct {
	size, mtime int64
	class       string
}

var sch = &schema.Schema[obj]{Info: schema.Info{ID: "t", Key: schema.String, StorageClass: "storage_class"}, Columns: []schema.Column[obj]{
	{Spec: schema.Spec{Name: "size"}, Int: func(o *obj) (int64, bool) { return o.size, true }},
	{Spec: schema.Spec{Name: "last_modified"}, Int: func(o *obj) (int64, bool) { return o.mtime, o.mtime != 0 }},
	{Spec: schema.Spec{Name: "storage_class"}, Str: func(o *obj) (string, bool) { return o.class, o.class != "" }},
}}

func us(t *testing.T, s string) int64 {
	v, err := (&Spec{}).bound(s, first)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// kept is the keys of rows s keeps.
func kept(t *testing.T, s Spec, rows []schema.Row[obj]) []string {
	t.Helper()
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	keep, err := Compile(&s, sch)
	if err != nil {
		t.Fatal(err)
	}
	got := []string{}
	for i := range rows {
		if keep(&rows[i]) {
			got = append(got, rows[i].Key)
		}
	}
	return got
}

func keyRows(keys ...string) []schema.Row[obj] {
	rows := make([]schema.Row[obj], len(keys))
	for i, k := range keys {
		rows[i] = schema.Row[obj]{Key: k}
	}
	return rows
}

// TestEachFilter: each filter alone and combined.
func TestEachFilter(t *testing.T) {
	jan, feb := us(t, "2026-01-01"), us(t, "2026-02-01T00:00:00Z")
	rows := []schema.Row[obj]{
		{Key: "logs/a.parquet", Data: obj{100, jan, "STANDARD"}},
		{Key: "logs/b.tmp", Data: obj{2048, feb, "GLACIER"}},
		{Key: "data/c.parquet", Data: obj{1 << 20, feb, "standard"}},
		{Key: "data/d", Data: obj{0, 0, ""}},
	}
	for _, tc := range []struct {
		spec Spec
		want []string
	}{
		{Spec{IncludeRegex: []string{`\.parquet$`}}, []string{"logs/a.parquet", "data/c.parquet"}},
		{Spec{IncludeRegex: []string{`parquet`}}, []string{"logs/a.parquet", "data/c.parquet"}}, // found anywhere
		{Spec{ExcludeRegex: []string{`\.tmp$`}}, []string{"logs/a.parquet", "data/c.parquet", "data/d"}},
		{Spec{Include: []string{"*.parquet"}}, []string{"logs/a.parquet", "data/c.parquet"}},
		{Spec{Exclude: []string{"data/*"}}, []string{"logs/a.parquet", "logs/b.tmp"}},
		{Spec{MinSize: "2K"}, []string{"logs/b.tmp", "data/c.parquet"}},
		{Spec{MaxSize: "2048"}, []string{"logs/a.parquet", "logs/b.tmp", "data/d"}},     // inclusive
		{Spec{Since: "2026-02-01"}, []string{"logs/b.tmp", "data/c.parquet", "data/d"}}, // no time: kept
		{Spec{Until: "2026-01-01T00:00:00Z"}, []string{"logs/a.parquet", "data/d"}},
		{Spec{Until: "2026-01-31"}, []string{"logs/a.parquet", "data/d"}},
		{Spec{Until: "2026-02-01"}, []string{"logs/a.parquet", "logs/b.tmp", "data/c.parquet", "data/d"}}, // the whole day
		{Spec{StorageClasses: []string{"standard"}}, []string{"logs/a.parquet", "data/c.parquet"}},
		{Spec{IncludeRegex: []string{`^data/`}, MinSize: "1", StorageClasses: []string{"STANDARD", "GLACIER"}}, []string{"data/c.parquet"}},
	} {
		if got := kept(t, tc.spec, rows); !slices.Equal(got, tc.want) {
			t.Errorf("%v: %q, want %q", tc.spec.Descriptions(), got, tc.want)
		}
	}
}

// TestGlob: the glob grammar, matched against the key below Base.
func TestGlob(t *testing.T) {
	for _, tc := range []struct {
		pattern, base string
		match, miss   []string
	}{
		// No '/': the last segment at any depth, the whole of it.
		{"*.gz", "", []string{"a.gz", "x/y/a.gz", "dir.gz/", "line1\nline2.gz", "日本.gz"}, []string{"a.gzx", "a.gz/b", "gz", "x/a.gz.tmp"}},
		{"a", "", []string{"a", "x/a", "x/a/"}, []string{"ab", "ba", "a/x", ""}},
		{"a?c", "", []string{"abc", "aéc", "a\nc", "x/abc"}, []string{"ac", "a/c", "abbc"}},
		// A '/' anchors at the root; a leading one only anchors.
		{"logs/*.gz", "", []string{"logs/a.gz", "logs/.gz"}, []string{"x/logs/a.gz", "logs/x/a.gz", "logsa.gz"}},
		{"/a.txt", "", []string{"a.txt"}, []string{"d/a.txt", "/a.txt"}},
		{"logs/", "", []string{"logs/"}, []string{"logs", "logs/a", "x/logs/"}},
		// A directory's row is matched as its name: logs/* is what is
		// directly in logs/, not the logs/ row, whose name is logs.
		{"logs/*", "", []string{"logs/a", "logs/a/", "logs/.x"}, []string{"logs/", "logs", "logs/a/b"}},
		{"logs/**/*", "", []string{"logs/a", "logs/a/b/"}, []string{"logs/", "logs"}},
		// Each alternative is a glob of its own: one that ends in '/'
		// matches a directory's key, the others the name.
		{"x/{,y}", "", []string{"x/", "x/y", "x/y/"}, []string{"x"}},
		{"{a/,b/}", "", []string{"a/", "b/"}, []string{"a", "b", "a/x", "c/", "x/a/"}},
		{"dir/{a/,b}", "", []string{"dir/a/", "dir/b", "dir/b/"}, []string{"dir/a", "dir/", "dir/a/x", "dir/c/"}},
		{"logs/{raw/,*.tmp}", "", []string{"logs/raw/", "logs/a.tmp", "logs/a.tmp/"}, []string{"logs/raw", "logs/raw/x", "x.tmp", "logs/"}},
		{"*.{d/,gz}", "", []string{"x.d/", "x.gz", "x.gz/"}, []string{"x.d", "y/x.d/", "x.gz/a", "x.dgz"}},
		{"{a/,b}{,c}", "", []string{"a/", "a/c", "a/c/", "b", "b/", "bc"}, []string{"a", "a/b", "bc/x"}},
		// ** is whole segments, newlines included.
		{"logs/**", "", []string{"logs/a", "logs/a/b", "logs/a/", "logs/a\n/b\n", "logs//"}, []string{"logs/", "logs", "logsx/a", "x/logs/a"}},
		{"**/x", "", []string{"x", "a/x", "a/b\n/x", "a/x/"}, []string{"ax", "x/a", "a/bx"}},
		{"a/**/b", "", []string{"a/b", "a/x/b", "a/x/y/b"}, []string{"ab", "a/xb", "x/a/b"}},
		{"**", "", []string{"", "a", "a/b\nc/d"}, nil},
		{"/**/*.d", "", []string{"x.d", "a/b/x.d"}, []string{"x.dd"}},
		// Classes never match '/'.
		{"[abc].txt", "", []string{"a.txt", "x/c.txt"}, []string{"d.txt", "ab.txt"}},
		{"[a-c]x", "", []string{"bx"}, []string{"dx"}},
		{"[!a-c]x", "", []string{"dx", "éx", "\nx"}, []string{"ax", "x"}},
		{"/x[+-0]y", "", []string{"x.y", "x0y", "x+y"}, []string{"x/y", "x1y"}},
		{"[]a]", "", []string{"]", "a"}, []string{"b"}},
		{"[a-]", "", []string{"a", "-"}, []string{"b"}},
		{"[!/]", "", []string{"a"}, []string{"/"}},
		{`[\]]`, "", []string{"]"}, []string{`\`}},
		// Alternatives.
		{"*.{gz,zst}", "", []string{"a.gz", "b/a.zst"}, []string{"a.txt", "a.gzst"}},
		{"{a,b/c}", "", []string{"a", "b/c"}, []string{"x/a", "x/b/c"}}, // a '/' in it anchors
		{"x{,.bak}", "", []string{"x", "x.bak"}, []string{"x.b"}},
		// Escapes and regex metacharacters are literal.
		{`\*.txt`, "", []string{"*.txt"}, []string{"a.txt"}},
		{`a\?`, "", []string{"a?"}, []string{"ab"}},
		{`*\.parquet`, "", []string{"a.parquet", "x/.parquet"}, []string{"aparquet", "a.parquet.tmp"}},
		{"a.b(c)+$^|", "", []string{"a.b(c)+$^|"}, []string{"axb(c)+$^|", "a.b(cc)$^|"}},
		{"日本/*", "", []string{"日本/a"}, []string{"日本/a/b", "x/日本/a"}},
		// The target is below Base, the source's prefix to its last '/'.
		{"2026/*", "logs/", []string{"logs/2026/a"}, []string{"logs/logs/2026/a", "logs/x/2026/a"}},
		{"*.gz", "logs/", []string{"logs/a.gz", "logs/x/a.gz"}, []string{"logs/a.txt"}},
	} {
		s := Spec{Include: []string{tc.pattern}, Base: tc.base}
		got := kept(t, s, keyRows(append(slices.Clone(tc.match), tc.miss...)...))
		if !slices.Equal(got, tc.match) {
			t.Errorf("%q (base %q) kept %q, want %q", tc.pattern, tc.base, got, tc.match)
		}
	}
	// --exclude dir/** drops what is below dir/ and keeps its row; dir/
	// drops the row.
	for pattern, want := range map[string][]string{"2025/**": {"2025/", "x"}, "2025/": {"2025/a", "2025/b/", "2025/b/c", "x"}, "2025/*": {"2025/", "2025/b/c", "x"}} {
		if got := kept(t, Spec{Exclude: []string{pattern}}, keyRows("2025/", "2025/a", "2025/b/", "2025/b/c", "x")); !slices.Equal(got, want) {
			t.Errorf("--exclude %s kept %q, want %q", pattern, got, want)
		}
	}
	for pattern, want := range map[string][]string{"{a/,b/}": {"a", "b", "a/x", "dir/a/", "dir/b/", "dir/a", "dir/b"}, "dir/{a/,b}": {"a/", "b/", "a", "b", "a/x", "dir/a"}} {
		if got := kept(t, Spec{Exclude: []string{pattern}}, keyRows("a/", "b/", "a", "b", "a/x", "dir/a/", "dir/b/", "dir/a", "dir/b")); !slices.Equal(got, want) {
			t.Errorf("--exclude %s kept %q, want %q", pattern, got, want)
		}
	}
}

// TestGlobBraceTailLinear: the expressions of a glob ending in {} groups
// grow with the groups, each a bounded part of them, not with an
// alternative for each prefix; at the bound they compile.
func TestGlobBraceTailLinear(t *testing.T) {
	size := func(n int) int {
		p := "x/" + strings.Repeat("{,a/,b}", n)
		g, err := globRegexp(p)
		if err != nil {
			t.Fatalf("%d groups: %v", n, err)
		}
		if _, err := globsOf("include", []string{p}); err != nil {
			t.Fatalf("%d groups: %v", n, err)
		}
		return len(g.names) + len(g.dirs)
	}
	small, large := size(50), size(100)
	if r := float64(large) / float64(small); r > 2.1 {
		t.Errorf("50 groups: %d bytes, 100 groups: %d bytes (%.2fx), want about 2x", small, large, r)
	}
}

// TestGlobBraceSpellings: a glob with {} groups matches as the globs its
// groups expand to, each by whether it ends in '/'.
func TestGlobBraceSpellings(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	// No lone *: two side by side would expand to **, another glob.
	pieces := []string{"a", "/", "?"}
	alts := []string{"", "a", "a/", "/", "*b", "b*/", "?"}
	keys := []string{"", "a", "a/", "a//", "aa", "aa/", "a/a", "a/a/", "/", "//", "/a", "/a/", "b/", "ba/", "a/b/", "ab", "ab/", "a/ab/", "x/", "x/a", "x/a/", "x//", "x/b/a/"}
	for range 3000 {
		var p strings.Builder
		var groups [][]string
		for range 1 + rng.IntN(5) {
			if rng.IntN(2) == 0 {
				p.WriteString(pieces[rng.IntN(len(pieces))])
				groups = append(groups, nil)
				continue
			}
			var g []string
			for range 1 + rng.IntN(3) {
				g = append(g, alts[rng.IntN(len(alts))])
			}
			p.WriteString("{" + strings.Join(g, ",") + "}")
			groups = append(groups, g)
		}
		pattern := "x/" + p.String()
		got, err := globsOf("include", []string{pattern})
		if err != nil {
			t.Fatalf("%q: %v", pattern, err)
		}
		// The spellings, built piece by piece from the pattern's text.
		spellings := []string{"x/"}
		rest := p.String()
		for _, g := range groups {
			if g == nil {
				for i := range spellings {
					spellings[i] += rest[:1]
				}
				rest = rest[1:]
				continue
			}
			rest = rest[len("{"+strings.Join(g, ",")+"}"):]
			var next []string
			for _, s := range spellings {
				for _, a := range g {
					next = append(next, s+a)
				}
			}
			spellings = next
		}
		var each []globSet
		for _, s := range spellings {
			one, err := globsOf("include", []string{s})
			if err != nil {
				t.Fatalf("%q: %v", s, err)
			}
			each = append(each, one)
		}
		for _, k := range append(keys, "x/a/a", "x/a/a/", "x/aa/", "x/a/b/", "x/ab/") {
			want := slices.ContainsFunc(each, func(g globSet) bool { return g.match(k) })
			if got.match(k) != want {
				t.Fatalf("%q on %q: %v, want %v (spellings %q)", pattern, k, got.match(k), want, spellings)
			}
		}
	}
}

// TestGlobMalformed: a malformed or empty pattern is refused (a usage
// error), naming the flag.
func TestGlobMalformed(t *testing.T) {
	for _, p := range []string{"", "/", "a**b", "***", "**a", "a**", "a/**b", "b**/x", "{a,{b}}", "{a", "a}", "[abc", "[", "[z-a]",
		`a\`, "[/]", "[a-z/]", "[[:alpha:]]", "{**,a}", "x/{a,**}", "x/" + strings.Repeat("{,a}", maxBraceTail+1)} {
		err := (&Spec{Include: []string{p}}).Validate()
		if err == nil || !strings.HasPrefix(err.Error(), "--include") {
			t.Errorf("%q: %v", p, err)
		}
		if err := (&Spec{Exclude: []string{p}}).Validate(); err == nil {
			t.Errorf("%q accepted as --exclude", p)
		}
	}
	for _, s := range []Spec{{IncludeRegex: []string{""}}, {ExcludeRegex: []string{"("}}, {IncludeRegex: []string{"a", `(a)\1`}}} {
		if err := s.Validate(); err == nil {
			t.Errorf("%+v accepted", s)
		}
	}
}

// TestGlobLinear: a glob runs in RE2's linear time on a long key that does
// not match (a backtracking matcher takes exponential time here).
func TestGlobLinear(t *testing.T) {
	key := strings.Repeat("a", 100000)
	start := time.Now()
	if got := kept(t, Spec{Include: []string{strings.Repeat("*a", 20) + "b"}}, keyRows(key)); len(got) != 0 {
		t.Fatal("matched")
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("took %v", d)
	}
}

// TestAlgebra: a row is kept when no include is given or any include,
// glob or regex, matches, and no exclude matches; the order rules are
// given in does not matter.
func TestAlgebra(t *testing.T) {
	keys := []string{"a.gz", "a.txt", "b/c.gz", "b/d.txt", "tmp/e.gz", "f.log"}
	for _, tc := range []struct {
		spec Spec
		want []string
	}{
		{Spec{Include: []string{"*.gz"}}, []string{"a.gz", "b/c.gz", "tmp/e.gz"}},
		{Spec{Include: []string{"*.gz", "*.txt"}}, []string{"a.gz", "a.txt", "b/c.gz", "b/d.txt", "tmp/e.gz"}},
		{Spec{Exclude: []string{"*.gz"}}, []string{"a.txt", "b/d.txt", "f.log"}},
		{Spec{Exclude: []string{"*.gz", "tmp/**"}}, []string{"a.txt", "b/d.txt", "f.log"}},
		{Spec{Include: []string{"*.gz"}, Exclude: []string{"tmp/**"}}, []string{"a.gz", "b/c.gz"}},
		{Spec{Include: []string{"*.gz"}, IncludeRegex: []string{`log$`}}, []string{"a.gz", "b/c.gz", "tmp/e.gz", "f.log"}},
		{Spec{Include: []string{"b/*"}, ExcludeRegex: []string{`txt`}}, []string{"b/c.gz"}},
		{Spec{IncludeRegex: []string{"^b/"}, Exclude: []string{"*.gz"}}, []string{"b/d.txt"}},
		{Spec{Include: []string{"*.gz"}, Exclude: []string{"*.gz"}}, []string{}}, // an exclude always wins
	} {
		want := kept(t, tc.spec, keyRows(keys...))
		if !slices.Equal(want, tc.want) {
			t.Errorf("%v: %q, want %q", tc.spec.Descriptions(), want, tc.want)
		}
		r := tc.spec
		r.Include, r.Exclude, r.IncludeRegex, r.ExcludeRegex = reversed(r.Include), reversed(r.Exclude), reversed(r.IncludeRegex), reversed(r.ExcludeRegex)
		if got := kept(t, r, keyRows(keys...)); !slices.Equal(got, want) || fmt.Sprint(r.Descriptions()) != fmt.Sprint(tc.spec.Descriptions()) {
			t.Errorf("%v reversed: %q, %v", tc.spec.Descriptions(), got, r.Descriptions())
		}
	}
}

func reversed(s []string) []string {
	r := slices.Clone(s)
	slices.Reverse(r)
	return r
}

// TestDescriptions: coverage.filters and the identity hold each rule once,
// in a canonical order: the same rules given in another order, or twice,
// are the same identity; other rules are not.
func TestDescriptions(t *testing.T) {
	s := Spec{Include: []string{"b", "a"}, IncludeRegex: []string{"r"}, Exclude: []string{"x"}, ExcludeRegex: []string{"y"}, MinSize: "1K", MaxSize: "2K",
		Since: "2026-01-01", Until: "2026-02-01", StorageClasses: []string{"STANDARD", "GLACIER"}}
	want := "[include=a include=b include_regex=r exclude=x exclude_regex=y min_size=1K max_size=2K modified_since=2026-01-01T00:00:00.000000Z " +
		"modified_until=2026-02-01T23:59:59.999999Z storage_class=GLACIER storage_class=STANDARD]"
	if got := fmt.Sprint(s.Descriptions()); got != want {
		t.Errorf("descriptions %q", got)
	}
	b, err := json.Marshal((&Spec{Since: "2026-11-08T12:46:10Z", MaxSize: "1K"}).Descriptions())
	if err != nil || string(b) != `[{"filter":"max_size","value":"1K"},{"filter":"modified_since","value":"2026-11-08T12:46:10.000000Z"}]` {
		t.Errorf("coverage.filters %s, %v", b, err)
	}
	id := func(s Spec) journal.Identity { return journal.Identity{Filters: Texts(s.Descriptions())} }
	same := Spec{Include: []string{"a", "b", "a"}, IncludeRegex: []string{"r"}, Exclude: []string{"x"}}
	other := Spec{Include: []string{"b", "a"}, IncludeRegex: []string{"r"}, Exclude: []string{"x"}}
	if err := journal.Check(id(other), id(same)); err != nil {
		t.Errorf("reordered rules refused: %v", err)
	}
	for _, d := range []Spec{{Include: []string{"a"}, IncludeRegex: []string{"r"}, Exclude: []string{"x"}}, {Include: []string{"a", "b"}, Exclude: []string{"r", "x"}},
		{Include: []string{"a", "b"}, IncludeRegex: []string{"r"}, ExcludeRegex: []string{"x"}}} {
		if err := journal.Check(id(other), id(d)); err == nil {
			t.Errorf("%v accepted for %v", d.Descriptions(), other.Descriptions())
		}
	}
	if !(&Spec{}).Empty() || (&Spec{Since: "x"}).Empty() || (&Spec{ExcludeRegex: []string{"x"}}).Empty() {
		t.Error("Empty")
	}
}

// TestNarrowPrefix: the includes' common literal prefix narrows the listed
// prefix when it extends scope; each disabling case says why.
func TestNarrowPrefix(t *testing.T) {
	for _, tc := range []struct {
		spec      Spec
		scope     string
		want, why string
	}{
		{Spec{IncludeRegex: []string{`^logs/2026/`}}, "", "logs/2026/", Narrowed},
		{Spec{IncludeRegex: []string{`^logs/2026/.*\.gz$`}}, "logs/", "logs/2026/", Narrowed},
		{Spec{IncludeRegex: []string{`^logs/`}}, "logs/2026/", "logs/2026/", NarrowNoLonger},
		{Spec{IncludeRegex: []string{`^data/`}}, "logs/", "logs/", NarrowNoLonger},
		{Spec{IncludeRegex: []string{`logs/`}}, "", "", NarrowUnanchored},
		{Spec{IncludeRegex: []string{`^(?i)logs/`}}, "", "", NarrowUnanchored},
		{Spec{IncludeRegex: []string{`^a|^b`}}, "", "", NarrowUnanchored},
		{Spec{IncludeRegex: []string{`^l+`}}, "", "", NarrowUnanchored},
		{Spec{IncludeRegex: []string{`^ab+`}}, "", "a", Narrowed},
		{Spec{IncludeRegex: []string{`^2026/`}, Base: "logs/"}, "logs/", "logs/2026/", Narrowed}, // below SOURCE, as a glob
		{Spec{IncludeRegex: []string{`^logs/`}, Base: "logs/"}, "logs/", "logs/logs/", Narrowed},
		{Spec{Include: []string{"logs/2026/*.gz"}}, "", "logs/2026/", Narrowed},
		{Spec{Include: []string{"/2026/**"}, Base: "logs/"}, "logs/20", "logs/2026/", Narrowed},
		{Spec{Include: []string{"/19/**"}, Base: "logs/"}, "logs/20", "logs/20", NarrowNoLonger},
		{Spec{Include: []string{`a\*b/*`}}, "", "a*b/", Narrowed},
		{Spec{Include: []string{"logs/{2025,2026}/*"}}, "", "logs/", Narrowed},
		{Spec{Include: []string{"logs/2026/*", "logs/2025/*"}}, "", "logs/202", Narrowed},
		{Spec{Include: []string{"logs/2026/*"}, IncludeRegex: []string{"^logs/x"}}, "", "logs/", Narrowed},
		{Spec{Include: []string{"logs/2026/*", "data/*"}}, "", "", NarrowNoLonger},
		{Spec{Include: []string{"logs/2026/*", "*.gz"}}, "", "", NarrowUnanchored}, // a basename glob
		{Spec{Include: []string{"logs/2026/*"}, IncludeRegex: []string{"x"}}, "", "", NarrowUnanchored},
		{Spec{Include: []string{"**/x"}}, "", "", NarrowNoLonger},
		{Spec{Include: []string{"d/é/*", "d/è/*"}}, "", "d/", Narrowed}, // never inside a character
		{Spec{Include: []string{"logs/*"}, Exclude: []string{"logs/x/*"}, ExcludeRegex: []string{"y"}}, "", "logs/", Narrowed},
		{Spec{Exclude: []string{"logs/*"}}, "", "", ""},
		{Spec{}, "x", "x", ""},
	} {
		if err := tc.spec.Validate(); err != nil {
			t.Fatal(err)
		}
		if got, why := tc.spec.NarrowPrefix(tc.scope); got != tc.want || why != tc.why {
			t.Errorf("%v in %q: %q %s, want %q %s", tc.spec.Descriptions(), tc.scope, got, why, tc.want, tc.why)
		}
	}
}

// TestNarrowCoversKept: for random keys (including invalid UTF-8 bytes)
// and include rules (including U+FFFD), every key the filters keep lies
// under the legacy narrowed prefix and under one of DisjointPrefixes (when
// present), and every prefix lies under the source's.
func TestNarrowCoversKept(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	keyAlphabet := []string{"a", "b", "/", "é", "è", "*", "\n", "\xff", "\xef\xbf\xbd"}
	patAlphabet := []string{"a", "b", "/", "é", "è", "*", "\n", "\xef\xbf\xbd"}
	word := func(alpha []string, n int) string {
		var b strings.Builder
		for range rng.IntN(n) {
			b.WriteString(alpha[rng.IntN(len(alpha))])
		}
		return b.String()
	}
	var keys []string
	for range 450 {
		keys = append(keys, word(keyAlphabet, 8))
	}
	slices.Sort(keys)
	keys = slices.Compact(keys)
	globTail := []string{"", "*", "**", "/**", "?", "{a,b}", "[ab]", "/*", "*b"}
	narrowed, disjoint := 0, 0
	for range 3000 {
		scope := word(patAlphabet, 4)
		base := scope[:strings.LastIndexByte(scope, '/')+1]
		var s Spec
		s.Base = base
		for range 1 + rng.IntN(3) {
			lit := strings.NewReplacer("*", `\*`).Replace(word(patAlphabet, 5))
			switch rng.IntN(3) {
			case 0:
				s.IncludeRegex = append(s.IncludeRegex, "^"+regexp.QuoteMeta(lit)+[]string{"", ".*", "b", "(a|b)"}[rng.IntN(4)])
			default:
				p := "/" + lit + globTail[rng.IntN(len(globTail))]
				if _, err := globRegexp(p); err != nil {
					continue
				}
				s.Include = append(s.Include, p)
			}
		}
		if rng.IntN(4) == 0 {
			s.Exclude = []string{"*b"}
		}
		if err := s.Validate(); err != nil {
			t.Fatalf("%v: %v", s.Descriptions(), err)
		}
		prefix, why := s.NarrowPrefix(scope)
		if !strings.HasPrefix(prefix, scope) || (why == Narrowed) != (prefix != scope) {
			t.Fatalf("%v in %q: %q %s", s.Descriptions(), scope, prefix, why)
		}
		if why == Narrowed {
			narrowed++
		}
		prefs := s.DisjointPrefixes(prefix)
		if len(prefs) > 0 {
			disjoint++
			for i, p := range prefs {
				if !strings.HasPrefix(p, prefix) || len(p) <= len(prefix) {
					t.Fatalf("%v in %q (effective %q): bad disjoint prefix %q", s.Descriptions(), scope, prefix, p)
				}
				if i > 0 && (p <= prefs[i-1] || strings.HasPrefix(p, prefs[i-1])) {
					t.Fatalf("%v in %q: disjoint prefixes not sorted/disjoint: %q", s.Descriptions(), scope, prefs)
				}
			}
		}
		keep, err := Compile(&s, sch)
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range keys {
			r := schema.Row[obj]{Key: k}
			if strings.HasPrefix(k, scope) && (keep == nil || keep(&r)) {
				if !strings.HasPrefix(k, prefix) {
					t.Fatalf("%v in %q: %q is kept but outside the narrowed prefix %q", s.Descriptions(), scope, k, prefix)
				}
				if len(prefs) > 0 {
					covered := false
					for _, p := range prefs {
						if strings.HasPrefix(k, p) {
							covered = true
							break
						}
					}
					if !covered {
						t.Fatalf("%v in %q: %q is kept but outside DisjointPrefixes %q", s.Descriptions(), scope, k, prefs)
					}
				}
			}
		}
	}
	if narrowed < 300 || disjoint < 300 {
		t.Fatalf("narrowed %d, disjoint %d: too few rule sets exercised", narrowed, disjoint)
	}
}

// TestSizeBounds: the size filters read units.ParseSize's sizes. A bound
// that comes to a fraction of a byte keeps what is really within it: at least
// 1.1K, 1126.4 bytes, is 1127 and more, at most 1.1K is 1126 and less.
func TestSizeBounds(t *testing.T) {
	for in, want := range map[string][2]int64{"64MB": {64e6, 64e6}, "1.5K": {1536, 1536}, "1.1K": {1127, 1126}, "1.5": {2, 1}} {
		if s := (&Spec{MinSize: in, MaxSize: "7E"}); s.Validate() != nil || s.minSize != want[0] {
			t.Errorf("--min-size %s: %d, want %d", in, s.minSize, want[0])
		}
		if s := (&Spec{MaxSize: in}); s.Validate() != nil || s.maxSize != want[1] {
			t.Errorf("--max-size %s: %d, want %d", in, s.maxSize, want[1])
		}
	}
	// The refusal is the value's: --flag "VALUE": want ..., naming the units.
	for in, want := range map[string]string{"1e3": `--min-size "1e3": want a size such as 1K, 1.5GiB or 256MB`,
		"8EiB": `--min-size "8EiB": too large: want a size below 8EiB`} {
		if err := (&Spec{MinSize: in}).Validate(); err == nil || !strings.HasPrefix(err.Error(), want) {
			t.Errorf("%q: %v, want %q", in, err, want)
		}
	}
}

// TestSharedComparisons: --min-size and --max-size, and --modified-since and
// --modified-until, alone and together, are the bounds >=, <= and LOW..HIGH of
// the grammar's shared table. Swath has no flag for its others.
func TestSharedComparisons(t *testing.T) {
	text, err := os.ReadFile("../units/testdata/quantities.golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var table struct {
		Comparisons []struct {
			Size, Time, GTE, LT string
			None                bool
		}
	}
	if err := json.Unmarshal(text, &table); err != nil {
		t.Fatal(err)
	}
	last := func(row, lt string, size bool) int64 { // the last whole byte or microsecond below lt
		if size {
			n, err := strconv.ParseInt(lt, 10, 64)
			if err != nil {
				t.Fatalf("%q: %v", row, err)
			}
			return n - 1
		}
		at, err := time.Parse(time.RFC3339Nano, lt)
		if err != nil {
			t.Fatalf("%q: %v", row, err)
		}
		return at.Add(-time.Nanosecond).UnixMicro()
	}
	checked := 0
	for _, c := range table.Comparisons {
		row, size := c.Size+c.Time, c.Size != ""
		low, high, both := strings.Cut(row, "..")
		switch {
		case both:
		case strings.HasPrefix(row, ">="):
			low, high = row[2:], ""
		case strings.HasPrefix(row, "<="):
			low, high = "", row[2:]
		default:
			continue
		}
		checked++
		s := Spec{Since: low, Until: high}
		if size {
			s = Spec{MinSize: low, MaxSize: high}
		}
		s.Resolve(time.Time{})
		if err := s.Validate(); err != nil || c.None {
			if !c.None || !strings.Contains(err.Error(), "must be <=") {
				t.Errorf("%q: %v, want none %v", row, err, c.None)
			}
			continue
		}
		from, to := s.since, s.until
		wantFrom, wantTo := int64(math.MinInt64), int64(math.MaxInt64)
		if size {
			from, to, wantFrom = s.minSize, s.maxSize, 0
		}
		if c.GTE != "" {
			wantFrom = last(row, c.GTE, size)
			if size {
				wantFrom++
			} else {
				at, _ := time.Parse(time.RFC3339Nano, c.GTE)
				wantFrom = at.UnixMicro()
			}
		}
		if c.LT != "" {
			wantTo = last(row, c.LT, size)
		} else if !size && high != "" {
			wantTo = time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC).UnixMicro() // the last a row can hold
		}
		if from != wantFrom || to != wantTo {
			t.Errorf("%q: %d to %d, want %d to %d", row, from, to, wantFrom, wantTo)
		}
	}
	if checked == 0 {
		t.Fatal("no bound checked")
	}
}

// TestModifiedUntilNow: a file made in the second the run starts in, before
// it, is modified until now.
func TestModifiedUntilNow(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 900_000_000, time.UTC)
	rows := []schema.Row[obj]{
		{Key: "before", Data: obj{mtime: now.Add(-time.Millisecond).UnixMicro()}},
		{Key: "after", Data: obj{mtime: now.Add(time.Millisecond).UnixMicro()}},
	}
	s := Spec{Until: "now"}
	s.Resolve(now)
	if got := kept(t, s, rows); !slices.Equal(got, []string{"before"}) {
		t.Errorf("--modified-until now kept %q", got)
	}
	s = Spec{Since: "now-1ms"}
	if s.Resolve(now); s.Validate() == nil {
		t.Error("now-1ms accepted")
	}
}

// TestRegexBelowSource: a regex, as a glob, matches the key below SOURCE
// (Base), on every source: ^b/ is SOURCE's b/, whatever prefix SOURCE
// names.
func TestRegexBelowSource(t *testing.T) {
	keys := keyRows("a/b/x", "a/c/b/y") // every key is below SOURCE's prefix
	if got := kept(t, Spec{IncludeRegex: []string{"^b/"}, Base: "a/"}, keys); !slices.Equal(got, []string{"a/b/x"}) {
		t.Errorf("--include-regex ^b/ below a/ kept %q", got)
	}
	if got := kept(t, Spec{ExcludeRegex: []string{"^b/"}, Base: "a/"}, keys); !slices.Equal(got, []string{"a/c/b/y"}) {
		t.Errorf("--exclude-regex ^b/ below a/ kept %q", got)
	}
	if got := kept(t, Spec{IncludeRegex: []string{"^a/"}, Base: "a/"}, keys); len(got) != 0 {
		t.Errorf("--include-regex ^a/ below a/ matched the source's own prefix: %q", got)
	}
}

// TestTimes: Resolve records each bound as the instant it means: a date the
// first of its day in UTC, for since, and the last, for until, and a time that
// counts back from now, both whatever the local zone; a time with its zone
// stays as given.
func TestTimes(t *testing.T) {
	was := time.Local
	time.Local = time.FixedZone("EST", -5*3600) // as TZ=America/New_York in winter
	t.Cleanup(func() { time.Local = was })
	now := time.Date(2026, 11, 10, 12, 30, 15, 500, time.UTC).In(time.Local)
	for in, want := range map[string][2]string{
		"2026-01-01":                {"2026-01-01T00:00:00Z", "2026-01-01T23:59:59.999999Z"},
		"2026-01-01 09:30 UTC":      {"2026-01-01T09:30:00Z", "2026-01-01T09:30:59.999999Z"},
		"2026-01-01T10:00:00Z":      {"2026-01-01T10:00:00Z", "2026-01-01T10:00:00Z"},
		"2026-01-01T10:00:00+02:00": {"2026-01-01T10:00:00+02:00", "2026-01-01T10:00:00+02:00"},
		"now-7d":                    {"2026-11-03T12:30:15.0000005Z", "2026-11-03T12:30:15.0000005Z"},
		"1d12h":                     {"2026-11-09T00:30:15.0000005Z", "2026-11-09T00:30:15.0000005Z"},
		"now":                       {"2026-11-10T12:30:15.0000005Z", "2026-11-10T12:30:15.0000005Z"},
	} {
		s := Spec{Since: in, Until: in}
		s.Resolve(now)
		if s.Since != want[0] || s.Until != want[1] {
			t.Errorf("%q: since %q until %q, want %q", in, s.Since, s.Until, want)
		}
		if err := s.Validate(); err != nil {
			t.Errorf("%q resolved to %q: %v", in, s.Since, err)
		}
		// Reading what is recorded, as a resume does, changes nothing.
		again := s
		again.Resolve(now.Add(48 * time.Hour))
		if again.Since != s.Since || again.Until != s.Until {
			t.Errorf("%q: recorded %q and %q, then read as %q and %q", in, s.Since, s.Until, again.Since, again.Until)
		}
	}
	if err := (&Spec{Since: "yesterday"}).Validate(); err == nil || !strings.HasPrefix(err.Error(), `--modified-since "yesterday": want a time such as 2026-01-01`) {
		t.Errorf("yesterday: %v", err)
	}
	if err := (&Spec{Until: "2026-01-01 10:00"}).Validate(); err == nil || !strings.HasPrefix(err.Error(), `--modified-until "2026-01-01 10:00": a time of day needs its zone: 2026-01-01T10:00:00Z for UTC`) {
		t.Errorf("no zone: %v", err)
	}
	if err := (&Spec{Since: "now-7d"}).Validate(); err == nil {
		t.Error("a time that counts back from now accepted unresolved")
	}
	for _, s := range []Spec{{MinSize: "2k", MaxSize: "1k"}, {Since: "2026-02-01", Until: "2026-01-01"}, {Since: "yesterday"}, {Since: "-7d"}, {Since: "7"},
		{Until: "7x"}, {StorageClasses: []string{" "}}} {
		s.Resolve(now)
		if err := s.Validate(); err == nil {
			t.Errorf("%+v accepted", s)
		}
	}
}

func TestMissingColumn(t *testing.T) {
	s := &Spec{MinSize: "1"}
	if _, err := Compile(s, &schema.Schema[obj]{Info: schema.Info{ID: "bare"}}); err == nil {
		t.Fatal("size filter without a size column")
	}
	if size, mtime, class := (&Spec{MaxSize: "1", StorageClasses: []string{"X"}}).Reads(); !size || mtime || !class {
		t.Errorf("Reads %v %v %v", size, mtime, class)
	}
}

// TestGlobRefusesRegexSigns: a glob that carries a sign of a regular
// expression is refused naming the regex flag, and offered to it only as a
// regular expression RE2 takes; the neighbors that are valid globs (a
// quoted dot and a name with .++ among them), and each spelling the
// message offers, are accepted.
func TestGlobRefusesRegexSigns(t *testing.T) {
	for _, p := range []string{`\.parquet$`, `*\.tmp$`, `^logs/*`, `*.parquet$`, `\d*.csv`, `a\wb`, `x\s`, `(a|b).txt`, `logs/(2025|2026)/*`,
		`.*\.parquet`, `logs/.*\.gz`, `\.tmp.*`, `notes.+`, `logs/.+/x`} {
		for _, flag := range []string{"include", "exclude"} {
			s := Spec{}
			if flag == "include" {
				s.Include = []string{p}
			} else {
				s.Exclude = []string{p}
			}
			err := s.Validate()
			if err == nil || !strings.Contains(err.Error(), "--"+flag+"-regex") || !strings.HasPrefix(err.Error(), "--"+flag+" ") {
				t.Errorf("--%s %q: %v", flag, p, err)
			} else if _, re := regexp.Compile(p); re != nil && strings.Contains(err.Error(), "give it as --"+flag+"-regex") {
				t.Errorf("--%s %q: %v, which RE2 refuses: %v", flag, p, err, re)
			}
		}
	}
	// The refusal shows the pattern as it is typed in the shell and gives
	// the regex flag to type instead.
	for _, c := range []struct{ flag, p, want string }{
		{"include", `\.parquet$`, "--include %[1]s looks like a regular expression (a trailing $): give it as --include-regex %[1]s, or write \\$ to keep it a glob"},
		{"exclude", `notes.+`, "--exclude %[1]s looks like a regular expression (.+): give it as --exclude-regex %[1]s, or write ?* for .+ (\\.+ for a literal .+) to keep it a glob"},
		// A pattern RE2 refuses is not offered to the regex option.
		{"include", `*.parquet$`, "--include %[1]s looks like a regular expression (a trailing $), but --include-regex refuses it (missing argument to repetition operator: `*`): write \\$ to keep it a glob"},
	} {
		s := Spec{Include: []string{c.p}}
		if c.flag == "exclude" {
			s = Spec{Exclude: []string{c.p}}
		}
		if err, want := s.Validate(), fmt.Sprintf(c.want, shellword.Quote(c.p)); err == nil || err.Error() != want {
			t.Errorf("--%s %s: %v, want %s", c.flag, c.p, err, want)
		}
	}
	for _, p := range []string{`*.parquet`, `*\.parquet`, `\.parquet`, `a\.b*`, `.*.gz`, `.*`, `**/.*`, `\^a`, `a\$`, `a[$]`, `[^]a`, `a$b`, `a^b`, `photo (1).jpg`, `a(b)`, `a|b`, `a+b`, `a\\.b`,
		`[(|)]*`, `[\\.]x`, `a\|b(c)`, `{a,b}.gz`, `(a)|(b)`, `[!(]|)`, `dir/.*`, `*.?`, `*.c++`, `notes\.+`, `notes?*`, `[.]+`, `c.++`, `g.++.txt`, `src/{c.++,h.++}`} {
		if err := (&Spec{Include: []string{p}}).Validate(); err != nil {
			t.Errorf("%q refused: %v", p, err)
		}
	}
}

// TestDisjointPrefixes covers legacy logical scope preservation (NarrowPrefix)
// and separate physical fallback prefix extraction (DisjointPrefixes):
// duplicates, nesting, SOURCE prefix clipping (including partial SOURCE with
// an out-of-scope include leaving one or several roots), UTF-8 characters
// sharing leading bytes, and unanchored includes.
func TestDisjointPrefixes(t *testing.T) {
	for _, tc := range []struct {
		name         string
		spec         Spec
		scope        string
		wantCommon   string
		wantWhy      string
		wantDisjoint []string
	}{
		{
			name:       "no includes",
			spec:       Spec{Exclude: []string{"tmp/**"}},
			scope:      "raw/",
			wantCommon: "raw/",
			wantWhy:    "",
		},
		{
			name:         "two disjoint folders sharing parent prefix",
			spec:         Spec{Include: []string{"raw/2026/**", "raw/2025/**"}},
			scope:        "",
			wantCommon:   "raw/202",
			wantWhy:      Narrowed,
			wantDisjoint: []string{"raw/2025/", "raw/2026/"},
		},
		{
			name:         "disjoint folders with no shared prefix",
			spec:         Spec{Include: []string{"z/*", "a/**", "m/sub/*"}},
			scope:        "",
			wantCommon:   "",
			wantWhy:      NarrowNoLonger,
			wantDisjoint: []string{"a/", "m/sub/", "z/"},
		},
		{
			name:         "duplicates collapse to single prefix already equal to effective scope",
			spec:         Spec{Include: []string{"raw/2025/**", "raw/2025/*"}, IncludeRegex: []string{"^raw/2025/"}},
			scope:        "",
			wantCommon:   "raw/2025/",
			wantWhy:      Narrowed,
			wantDisjoint: nil,
		},
		{
			name:         "nested prefixes removed when covered by broader one",
			spec:         Spec{Include: []string{"raw/2025/01/**", "raw/2025/**", "raw/2026/02/*", "raw/2026/**", "raw/2025/01/02/*"}},
			scope:        "",
			wantCommon:   "raw/202",
			wantWhy:      Narrowed,
			wantDisjoint: []string{"raw/2025/", "raw/2026/"},
		},
		{
			name:         "exact key prefix covers folder under it",
			spec:         Spec{Include: []string{"/raw/2025", "raw/2025/**"}},
			scope:        "",
			wantCommon:   "raw/2025",
			wantWhy:      Narrowed,
			wantDisjoint: nil,
		},
		{
			name:         "exact keys without trailing slash",
			spec:         Spec{Include: []string{"/raw/a", "/raw/b"}},
			scope:        "",
			wantCommon:   "raw/",
			wantWhy:      Narrowed,
			wantDisjoint: []string{"raw/a", "raw/b"},
		},
		{
			name:         "respects SOURCE folder prefix",
			spec:         Spec{Include: []string{"2025/**", "2026/**"}, Base: "raw/"},
			scope:        "raw/",
			wantCommon:   "raw/202",
			wantWhy:      Narrowed,
			wantDisjoint: []string{"raw/2025/", "raw/2026/"},
		},
		{
			name:         "partial SOURCE keeps legacy logical scope and extracts surviving physical roots",
			spec:         Spec{Include: []string{"/19/**", "/2025/**", "/2026/**"}, Base: "logs/"},
			scope:        "logs/20",
			wantCommon:   "logs/20",
			wantWhy:      NarrowNoLonger,
			wantDisjoint: []string{"logs/2025/", "logs/2026/"},
		},
		{
			name:         "partial SOURCE with one surviving include keeps legacy scope and returns one physical root",
			spec:         Spec{Include: []string{"/19/**", "/2025/**"}, Base: "logs/"},
			scope:        "logs/20",
			wantCommon:   "logs/20",
			wantWhy:      NarrowNoLonger,
			wantDisjoint: []string{"logs/2025/"},
		},
		{
			name:       "all includes disjoint from SOURCE prefix",
			spec:       Spec{Include: []string{"/19/**"}, Base: "logs/"},
			scope:      "logs/20",
			wantCommon: "logs/20",
			wantWhy:    NarrowNoLonger,
		},
		{
			name:       "include covering whole SOURCE prefix disables disjoint prefixes",
			spec:       Spec{Include: []string{"2025/**", "**/x"}, Base: "raw/"},
			scope:      "raw/",
			wantCommon: "raw/",
			wantWhy:    NarrowNoLonger,
		},
		{
			name:       "include literal shorter than partial SOURCE prefix covers scope",
			spec:       Spec{Include: []string{"/20*/**", "/2025/**"}, Base: "logs/"},
			scope:      "logs/20",
			wantCommon: "logs/20",
			wantWhy:    NarrowNoLonger,
		},
		{
			name:         "UTF-8 characters sharing leading bytes stay valid and sorted by bytes",
			spec:         Spec{Include: []string{"d/é/*", "d/è/*"}},
			scope:        "",
			wantCommon:   "d/",
			wantWhy:      Narrowed,
			wantDisjoint: []string{"d/è/", "d/é/"},
		},
		{
			name:       "unanchored glob disables narrowing and disjoint prefixes",
			spec:       Spec{Include: []string{"raw/2025/**", "*.parquet"}},
			scope:      "",
			wantCommon: "",
			wantWhy:    NarrowUnanchored,
		},
		{
			name:       "unanchored regex disables narrowing and disjoint prefixes",
			spec:       Spec{Include: []string{"raw/2025/**"}, IncludeRegex: []string{"raw/2026/"}},
			scope:      "",
			wantCommon: "",
			wantWhy:    NarrowUnanchored,
		},
		{
			name:         "mixed glob and anchored regex",
			spec:         Spec{Include: []string{"raw/2025/**"}, IncludeRegex: []string{"^raw/2026/"}, Exclude: []string{"*/tmp/*"}},
			scope:        "",
			wantCommon:   "raw/202",
			wantWhy:      Narrowed,
			wantDisjoint: []string{"raw/2025/", "raw/2026/"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.spec.Validate(); err != nil {
				t.Fatalf("Validate: %v", err)
			}
			gotCommon, gotWhy := tc.spec.NarrowPrefix(tc.scope)
			if gotCommon != tc.wantCommon || gotWhy != tc.wantWhy {
				t.Fatalf("NarrowPrefix(%q) = (%q, %q), want (%q, %q)",
					tc.scope, gotCommon, gotWhy, tc.wantCommon, tc.wantWhy)
			}
			gotDisjoint := tc.spec.DisjointPrefixes(gotCommon)
			if !slices.Equal(gotDisjoint, tc.wantDisjoint) {
				t.Fatalf("DisjointPrefixes(%q) = %q, want %q", gotCommon, gotDisjoint, tc.wantDisjoint)
			}
		})
	}
}

// TestNarrowInvalidUTF8Differential verifies that literal prefix extraction
// stops before U+FFFD (and raw invalid UTF-8 bytes) in both glob and regex
// paths: Go's regexp matches invalid UTF-8 bytes as U+FFFD, so a prefix
// carrying \xef\xbf\xbd would drop a matching key such as "a/\xff/x".
func TestNarrowInvalidUTF8Differential(t *testing.T) {
	keys := []string{
		"a/\xff/x",
		"a/\x80/y",
		"a/\xef\xbf\xbd/z",
		"b/1",
		"c/2",
	}
	for _, tc := range []struct {
		name         string
		spec         Spec
		wantCommon   string
		wantDisjoint []string
		mustKeep     string
	}{
		{
			name:         "glob with U+FFFD and sibling prefix",
			spec:         Spec{Include: []string{"a/\xef\xbf\xbd/**", "b/**"}},
			wantCommon:   "",
			wantDisjoint: []string{"a/", "b/"},
			mustKeep:     "a/\xff/x",
		},
		{
			name:         "single glob with U+FFFD narrows only to bytes before U+FFFD",
			spec:         Spec{Include: []string{"a/\xef\xbf\xbd/**"}},
			wantCommon:   "a/",
			wantDisjoint: nil,
			mustKeep:     "a/\xff/x",
		},
		{
			name:         "glob with backslash-escaped U+FFFD",
			spec:         Spec{Include: []string{"a/\\\xef\xbf\xbd/**", "b/**"}},
			wantCommon:   "",
			wantDisjoint: []string{"a/", "b/"},
			mustKeep:     "a/\xff/x",
		},
		{
			name:         "regex with U+FFFD",
			spec:         Spec{IncludeRegex: []string{"^a/\xef\xbf\xbd/", "^b/"}},
			wantCommon:   "",
			wantDisjoint: []string{"a/", "b/"},
			mustKeep:     "a/\xff/x",
		},
		{
			name:         "single regex with U+FFFD narrows only to bytes before U+FFFD",
			spec:         Spec{IncludeRegex: []string{"^a/\xef\xbf\xbd/"}},
			wantCommon:   "a/",
			wantDisjoint: nil,
			mustKeep:     "a/\xff/x",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.spec.Validate(); err != nil {
				t.Fatalf("Validate: %v", err)
			}
			keep, err := Compile(&tc.spec, sch)
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			// Confirm the compiled predicate actually matches the invalid-UTF-8 key.
			if r := (schema.Row[obj]{Key: tc.mustKeep}); !keep(&r) {
				t.Fatalf("compiled predicate did not match %q", tc.mustKeep)
			}
			common, _ := tc.spec.NarrowPrefix("")
			if common != tc.wantCommon {
				t.Fatalf("NarrowPrefix = %q, want %q", common, tc.wantCommon)
			}
			disjoint := tc.spec.DisjointPrefixes(common)
			if !slices.Equal(disjoint, tc.wantDisjoint) {
				t.Fatalf("DisjointPrefixes(%q) = %q, want %q", common, disjoint, tc.wantDisjoint)
			}
			for _, k := range keys {
				r := schema.Row[obj]{Key: k}
				if !keep(&r) {
					continue
				}
				if !strings.HasPrefix(k, common) {
					t.Fatalf("kept key %q dropped by NarrowPrefix %q", k, common)
				}
				if len(disjoint) > 0 {
					covered := false
					for _, p := range disjoint {
						if strings.HasPrefix(k, p) {
							covered = true
							break
						}
					}
					if !covered {
						t.Fatalf("kept key %q dropped by DisjointPrefixes %q", k, disjoint)
					}
				}
			}
		})
	}
}
