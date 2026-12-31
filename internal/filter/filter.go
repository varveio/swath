// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package filter is the row filters: --include and --exclude (globs,
// glob.go), --include-regex and --exclude-regex (a regular expression
// found anywhere in the key; both kinds match the key below SOURCE, Base),
// --min-size and --max-size (inclusive), --modified-since and
// --modified-until (inclusive; a date is its day in UTC, and now-7d counts
// back from the run's start) and --storage-class (any of a list). A row is
// kept when there is no include rule or one of them
// (glob or regex) matches, no exclude matches, and the other filters pass;
// the order rules are given in does not matter. Filters reduce the rows
// emitted. Includes sharing a literal prefix narrow the listed prefix
// (NarrowPrefix); recursive excludes can prune local directory traversal
// (PruneDirectories). A filtered dataset says so in its manifest
// (coverage.filters), and a reader that needs a whole source refuses it.
//
// Regular expressions are Go's (RE2), not Java's: the syntax is largely
// shared, but backreferences, lookaround, possessive quantifiers and
// atomic groups do not exist (a pattern with them is refused), and \Z,
// \z and character-class details differ; RE2 matches in linear time.
package filter

import (
	"errors"
	"fmt"
	"regexp"
	"regexp/syntax"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/shellword"
	"github.com/varveio/swath/internal/units"
	"github.com/varveio/swath/reader"
)

// Spec is a run's filters as given (their text is what the manifest and
// the identity record).
type Spec struct {
	Include, Exclude           []string // globs
	IncludeRegex, ExcludeRegex []string
	MinSize, MaxSize           string // SIZE text (units.ParseSize): 1K, 256MB, 1.5GiB
	// Since and Until are TIME text (units.ParseBound): 2026-01-01,
	// 2026-01-01T12:00:00Z, now-7d or 7d. Resolve replaces a date and a time
	// that counts back from the run's start by the instant they mean.
	Since, Until   string
	StorageClasses []string
	// Recorded says that the sizes and times are those an interrupted run
	// recorded, by this version or an earlier one with a wider grammar
	// (units.RecordedSize, units.RecordedTime). Their text is kept: it is of
	// the run's identity.
	Recorded bool
	// Base is the patterns' root: the key prefix the source names, up to
	// its last '/' ("" for a local tree, whose keys are relative to its
	// root).
	Base string
	// incGlob, excGlob, incRe and excRe match the key relative to Base:
	// each the alternation of its rules, nil (or empty) for none.
	incGlob, excGlob  globSet
	incRe, excRe      *regexp.Regexp
	minSize, maxSize  int64
	since, until      int64 // epoch microseconds
	classes           map[string]bool
	hasSize, hasMtime bool
	compiled          bool
}

// Empty reports whether s filters nothing.
func (s *Spec) Empty() bool {
	return s == nil || len(s.Include)+len(s.Exclude)+len(s.IncludeRegex)+len(s.ExcludeRegex) == 0 && s.MinSize == "" && s.MaxSize == "" && s.Since == "" && s.Until == "" &&
		len(s.StorageClasses) == 0
}

// Validate parses the filters; an error names the flag.
func (s *Spec) Validate() error {
	if s.Empty() {
		return nil
	}
	var err error
	if s.incGlob, err = globsOf("include", s.Include); err != nil {
		return err
	}
	if s.excGlob, err = globsOf("exclude", s.Exclude); err != nil {
		return err
	}
	if s.incRe, err = regexpsOf("include-regex", s.IncludeRegex); err != nil {
		return err
	}
	if s.excRe, err = regexpsOf("exclude-regex", s.ExcludeRegex); err != nil {
		return err
	}
	s.minSize, s.maxSize = 0, 1<<63-1
	if s.MinSize != "" {
		var fraction bool
		if s.minSize, fraction, err = s.size(s.MinSize); err != nil {
			return fmt.Errorf("--min-size %q: %w", s.MinSize, err)
		}
		if fraction && s.minSize < s.maxSize {
			s.minSize++ // a file of 1126 bytes is below 1.1K, 1126.4
		}
	}
	if s.MaxSize != "" {
		if s.maxSize, _, err = s.size(s.MaxSize); err != nil {
			return fmt.Errorf("--max-size %q: %w", s.MaxSize, err)
		}
	}
	if s.minSize > s.maxSize {
		return fmt.Errorf("--min-size must be <= --max-size (got %s > %s)", s.MinSize, s.MaxSize)
	}
	s.hasSize = s.MinSize != "" || s.MaxSize != ""
	s.since, s.until = -1<<63, 1<<63-1
	if s.Since != "" {
		if s.since, err = s.bound(s.Since, first); err != nil {
			return fmt.Errorf("--modified-since %q: %w", s.Since, err)
		}
	}
	if s.Until != "" {
		if s.until, err = s.bound(s.Until, units.Time.Last); err != nil {
			return fmt.Errorf("--modified-until %q: %w", s.Until, err)
		}
	}
	if s.since > s.until {
		return fmt.Errorf("--modified-since must be <= --modified-until (got %s > %s)", s.Since, s.Until)
	}
	s.hasMtime = s.Since != "" || s.Until != ""
	if len(s.StorageClasses) > 0 {
		s.classes = map[string]bool{}
		for _, c := range s.StorageClasses {
			if c = strings.ToUpper(strings.TrimSpace(c)); c != "" {
				s.classes[c] = true
			}
		}
		if len(s.classes) == 0 {
			return errors.New("--storage-class: no class given")
		}
	}
	s.compiled = true
	return nil
}

// Reads reports which of the columns beyond the key the filters read: a
// source that cannot fill one refuses them before it lists
// (registry.Factory.CheckFilter).
func (s *Spec) Reads() (size, mtime, class bool) {
	if s == nil {
		return false, false, false
	}
	return s.MinSize != "" || s.MaxSize != "", s.Since != "" || s.Until != "", len(s.StorageClasses) > 0
}

// CheckNames refuses the size and time filters on a listing of names alone
// (schema.Info.NamesTier), a live one or a saved one's rows.
func (s *Spec) CheckNames() error {
	if size, mtime, _ := s.Reads(); size || mtime {
		return errors.New("--min-size, --max-size, --modified-since and --modified-until read each entry's stat: not with --metadata names")
	}
	return nil
}

// globSet is an option's globs: names, the alternation of their spellings
// (one per {} alternative) that do not end in '/', matched against a key
// without its trailing '/' (a directory's row as its name), and dirs, of
// those that do, matched against a directory's key; each nil for none.
type globSet struct{ names, dirs *regexp.Regexp }

func (g globSet) empty() bool { return g.names == nil && g.dirs == nil }

// match reports whether a glob of g matches rel, a key below Base.
func (g globSet) match(rel string) bool {
	name, dir := strings.CutSuffix(rel, "/")
	return g.names != nil && g.names.MatchString(name) || dir && g.dirs != nil && g.dirs.MatchString(rel)
}

// globsOf compiles flag's globs.
func globsOf(flag string, pats []string) (globSet, error) {
	var names, dirs []string
	for _, p := range pats {
		if err := patternGiven(flag, p); err != nil {
			return globSet{}, err
		}
		if sign, fix := regexSign(p); sign != "" {
			if why := re2Refusal(p); why != "" {
				return globSet{}, fmt.Errorf("--%[1]s %[2]s looks like a regular expression (%[3]s), but --%[1]s-regex refuses it (%[5]s): write %[4]s to keep it a glob",
					flag, shellword.Quote(p), sign, fix, why)
			}
			return globSet{}, fmt.Errorf("--%[1]s %[2]s looks like a regular expression (%[3]s): give it as --%[1]s-regex %[2]s, or write %[4]s to keep it a glob",
				flag, shellword.Quote(p), sign, fix)
		}
		re, err := globRegexp(p)
		if err != nil {
			return globSet{}, fmt.Errorf("--%s %s: %w", flag, shellword.Quote(p), err)
		}
		if re.names != "" {
			names = append(names, re.names)
		}
		if re.dirs != "" {
			dirs = append(dirs, re.dirs)
		}
	}
	var g globSet
	var err error
	if g.names, err = alternation(names); err == nil {
		g.dirs, err = alternation(dirs)
	}
	return g, err
}

// regexpsOf compiles flag's regular expressions to one matching where any
// of them does; nil for none.
func regexpsOf(flag string, pats []string) (*regexp.Regexp, error) {
	for _, p := range pats {
		if err := patternGiven(flag, p); err != nil {
			return nil, err
		}
		if why := re2Refusal(p); why != "" {
			return nil, fmt.Errorf("--%s %s: want a regular expression in Go's RE2 syntax: %s", flag, shellword.Quote(p), why)
		}
	}
	return alternation(pats)
}

// re2Refusal is why RE2 refuses regular expression p, "" when it takes it.
func re2Refusal(p string) string {
	if _, err := regexp.Compile(p); err != nil {
		return strings.TrimPrefix(err.Error(), "error parsing regexp: ")
	}
	return ""
}

// patternGiven refuses an empty pattern.
func patternGiven(flag, p string) error {
	if p == "" {
		return fmt.Errorf("--%s %s: want a pattern", flag, shellword.Quote(p))
	}
	return nil
}

// alternation is one expression matching where any of res does; nil for
// none.
func alternation(res []string) (*regexp.Regexp, error) {
	if len(res) == 0 {
		return nil, nil
	}
	return regexp.Compile("(?:" + strings.Join(res, ")|(?:") + ")")
}

// Descriptions are the filters as the manifest's coverage.filters records
// them, and part of the run's identity: each named for its option in snake
// case, with its value as given, a time as RFC 3339 in UTC with six
// fraction digits. Each pattern and storage class is one, sorted and once
// each within its option, so the same rules in another order are the same
// filters.
func (s *Spec) Descriptions() []reader.Filter {
	if s.Empty() {
		return nil
	}
	var d []reader.Filter
	add := func(k, v string) {
		if v != "" {
			d = append(d, reader.Filter{Filter: k, Value: &v})
		}
	}
	for _, r := range []struct {
		k    string
		vals []string
	}{{"include", s.Include}, {"include_regex", s.IncludeRegex}, {"exclude", s.Exclude}, {"exclude_regex", s.ExcludeRegex}} {
		vals := slices.Clone(r.vals)
		slices.Sort(vals)
		for _, v := range slices.Compact(vals) {
			add(r.k, v)
		}
	}
	add("min_size", s.MinSize)
	add("max_size", s.MaxSize)
	add("modified_since", s.timeText(s.Since, first))
	add("modified_until", s.timeText(s.Until, units.Time.Last))
	classes := slices.Clone(s.StorageClasses)
	slices.Sort(classes)
	for _, c := range slices.Compact(classes) {
		add("storage_class", c)
	}
	return d
}

// timeText is a --modified-since or --modified-until value (resolved) as
// jsontime.Format (the rows' form, as every JSON time); text that is
// not a time stays as given.
func (s *Spec) timeText(text string, instant func(units.Time) time.Time) string {
	us, err := s.bound(text, instant)
	if text == "" || err != nil {
		return text
	}
	return jsontime.Format(time.UnixMicro(us))
}

// KeyExcluded returns a predicate on keys: true when the include and exclude
// rules leave out a row with that key, whatever its size, time or storage
// class (which can only leave out more); nil without such rules. Compile's
// predicate applies it first.
func (s *Spec) KeyExcluded() (func(string) bool, error) {
	if s.Empty() {
		return nil, nil
	}
	if !s.compiled {
		if err := s.Validate(); err != nil {
			return nil, err
		}
	}
	incGlob, excGlob, incRe, excRe, base := s.incGlob, s.excGlob, s.incRe, s.excRe, s.Base
	if incGlob.empty() && excGlob.empty() && incRe == nil && excRe == nil {
		return nil, nil
	}
	return func(key string) bool {
		rel, _ := strings.CutPrefix(key, base)
		if (!incGlob.empty() || incRe != nil) && !(incGlob.match(rel) || incRe != nil && incRe.MatchString(rel)) {
			return true
		}
		return excGlob.match(rel) || excRe != nil && excRe.MatchString(rel)
	}, nil
}

// Compile binds the filters to a schema's columns (size and last_modified
// by name, the storage class as the schema declares it). The predicate is called on the listing workers
// for every row: it allocates nothing.
func Compile[P any](s *Spec, sc *schema.Schema[P]) (func(*schema.Row[P]) bool, error) {
	if s.Empty() {
		return nil, nil
	}
	if !s.compiled {
		if err := s.Validate(); err != nil {
			return nil, err
		}
	}
	var size, mtime func(*P) (int64, bool)
	var class func(*P) (string, bool)
	for _, c := range sc.Columns {
		switch c.Name {
		case "size":
			size = c.Int
		case "last_modified":
			mtime = c.Int
		}
		if c.Name == sc.StorageClass && sc.StorageClass != "" {
			class = c.Str
		}
	}
	switch {
	case s.hasSize && size == nil:
		return nil, fmt.Errorf("--min-size and --max-size need a size column; schema %s has none", sc.ID)
	case s.hasMtime && mtime == nil:
		return nil, fmt.Errorf("--modified-since and --modified-until need a last_modified column; schema %s has none", sc.ID)
	case s.classes != nil && class == nil:
		return nil, fmt.Errorf("--storage-class needs a storage class column; schema %s has none", sc.ID)
	}
	keyOut, _ := s.KeyExcluded() // s is valid
	object := schema.ObjectSize(sc)
	minS, maxS, since, until, classes := s.minSize, s.maxSize, s.since, s.until, s.classes
	hasSize, hasMtime := s.hasSize, s.hasMtime
	return func(r *schema.Row[P]) bool {
		if keyOut != nil && keyOut(r.Key) {
			return false
		}
		if hasSize {
			// An object of unknown size is kept, as one without a time is:
			// the totals count it in size_missing. What is no object (a
			// delete marker, a directory) has no size to match a bound.
			if v, ok := size(&r.Data); ok && (v < minS || v > maxS) {
				return false
			} else if !ok {
				if _, other := object(&r.Data); other {
					return false
				}
			}
		}
		if hasMtime {
			// Java's: a row without a modification time is kept.
			if v, ok := mtime(&r.Data); ok && v != 0 && (v < since || v > until) {
				return false
			}
		}
		if classes != nil {
			v, _ := class(&r.Data)
			if !classes[v] && !classes[strings.ToUpper(v)] {
				return false
			}
		}
		return true
	}, nil
}

// The engagement of NarrowPrefix / NarrowPrefixes, for the run report: why
// the listed prefix was or was not narrowed by the includes.
const (
	// Narrowed: the includes share a literal prefix longer than the
	// source's, which is listed in its place.
	Narrowed = "narrowed"
	// NarrowPrefixes: the includes imply several disjoint literal prefixes
	// inside the source's scope, each listed as its own root range.
	NarrowPrefixes = "narrowed_prefixes"
	// NarrowUnanchored: an include has no literal prefix (a glob without
	// a '/', which matches at any depth, or a regex not starting ^literal).
	NarrowUnanchored = "include_without_prefix"
	// NarrowNoLonger: the includes' literal prefixes do not narrow the
	// source's scope (an include covers the scope itself, or none can match
	// keys under it).
	NarrowNoLonger = "no_longer_prefix"
	// NarrowUnsupported: the provider lists only the prefix its root names
	// (registry.Factory.WithPrefix).
	NarrowUnsupported = "provider_lists_root"
	// NarrowDeclined: the provider cannot name the prefix in its root with
	// the same meaning (registry.Factory.WithPrefix declined: an Azure
	// root's SAS beside a '?' in the prefix, or a prefix that would read
	// as a SAS), and lists the root's.
	NarrowDeclined = "provider_declined_prefix"
)

// includeLiterals extracts each include's literal prefix (after Base), or
// returns the reason narrowing cannot use literal prefixes ("" with no
// includes, NarrowUnanchored when any include has no literal prefix).
func (s *Spec) includeLiterals() ([]string, string) {
	if s == nil || len(s.Include)+len(s.IncludeRegex) == 0 {
		return nil, ""
	}
	lits := make([]string, 0, len(s.Include)+len(s.IncludeRegex))
	for _, p := range s.Include {
		lit, ok := globLiteral(p)
		if !ok {
			return nil, NarrowUnanchored
		}
		lits = append(lits, s.Base+lit)
	}
	for _, p := range s.IncludeRegex {
		lit := regexLiteral(p)
		if lit == "" {
			return nil, NarrowUnanchored
		}
		lits = append(lits, s.Base+lit)
	}
	return lits, ""
}

// NarrowPrefix is the logical listed prefix the includes imply inside scope
// (the prefix the source names), and its engagement (Narrowed, or why not;
// "" without includes): the longest UTF-8 literal prefix common to every
// include, glob (after Base) and regex (^literal) alike, when it extends
// scope. Every key an include matches starts with it, so the rows are the
// same and the requests fewer. Excludes never change it. s is valid
// (Validate).
func (s *Spec) NarrowPrefix(scope string) (string, string) {
	lits, why := s.includeLiterals()
	if len(lits) == 0 {
		return scope, why
	}
	common := commonUTF8Prefix(lits)
	if len(common) <= len(scope) || !strings.HasPrefix(common, scope) {
		return scope, NarrowNoLonger
	}
	return common, Narrowed
}

// DisjointPrefixes works out the minimal byte-sorted set of disjoint
// literal prefixes strictly inside scope (the logical scope from
// NarrowPrefix) that the includes imply. Returns nil when there are no
// includes, any include has no literal prefix, any include covers all of
// scope, or no include narrows below scope. Used as fallback listing roots
// when the store refuses the shared logical scope with AccessDenied.
func (s *Spec) DisjointPrefixes(scope string) []string {
	lits, why := s.includeLiterals()
	if why != "" || len(lits) == 0 {
		return nil
	}
	kept := make([]string, 0, len(lits))
	for _, l := range lits {
		if strings.HasPrefix(scope, l) {
			// l == scope or l is a prefix of scope: this include covers
			// every key in scope, so physical sub-prefixes cannot cover it.
			return nil
		}
		if strings.HasPrefix(l, scope) {
			kept = append(kept, l)
		}
		// Otherwise l and scope diverge before either ends: no key under
		// scope can start with l.
	}
	if len(kept) == 0 {
		return nil
	}
	slices.Sort(kept)
	out := kept[:0]
	for _, l := range kept {
		if len(out) == 0 || !strings.HasPrefix(l, out[len(out)-1]) {
			out = append(out, l)
		}
	}
	return out
}

// commonUTF8Prefix is the longest prefix common to all strings in ss
// (non-empty), trimmed back to a UTF-8 rune start so it stays valid text.
func commonUTF8Prefix(ss []string) string {
	common := ss[0]
	for _, l := range ss[1:] {
		n := 0
		for n < len(common) && n < len(l) && common[n] == l[n] {
			n++
		}
		common = common[:n]
	}
	// A cut inside a character (é and è share a byte) is taken back to its
	// start: the listed prefix stays text.
	for len(common) > 0 && len(common) < len(ss[0]) && !utf8.RuneStart(ss[0][len(common)]) {
		common = common[:len(common)-1]
	}
	return common
}

// regexLiteral is the literal a regex anchored at the key's start begins
// with (^logs/2026), "" for none. Stops before U+FFFD because Go's regexp
// decodes invalid UTF-8 bytes in a key as U+FFFD.
func regexLiteral(p string) string {
	re, err := syntax.Parse(p, syntax.Perl)
	if err != nil {
		return ""
	}
	if re.Op == syntax.OpConcat && len(re.Sub) >= 2 && re.Sub[0].Op == syntax.OpBeginText &&
		re.Sub[1].Op == syntax.OpLiteral && re.Sub[1].Flags&syntax.FoldCase == 0 {
		rs := re.Sub[1].Rune
		for i, r := range rs {
			if r == utf8.RuneError {
				return string(rs[:i])
			}
		}
		return string(rs)
	}
	return ""
}

// Resolve replaces a --modified-since or --modified-until that counts back
// from now (now-7d, 7d), the run's start to the nanosecond, or that is a date
// or a minute by the instant it means, in UTC, so that the journal,
// coverage.filters and the report record the time and a resume keeps the same
// bound. A date is its day in UTC, whatever the local zone: since its first
// instant, until its last. An instant
// is kept as given, and so is text that is no time, which Validate refuses.
func (s *Spec) Resolve(now time.Time) {
	for _, b := range []struct {
		text    *string
		instant func(units.Time) time.Time
	}{{&s.Since, first}, {&s.Until, units.Time.Last}} {
		if t, err := units.ParseBound(*b.text, now); err == nil && (t.Relative || !t.Instant()) {
			*b.text = b.instant(t).Format(time.RFC3339Nano)
		}
	}
}

func first(t units.Time) time.Time { return t.Start }

// bound is the epoch microseconds of a resolved time bound: of a date, the
// instant of its day that instant takes.
func (s *Spec) bound(text string, instant func(units.Time) time.Time) (int64, error) {
	t, err := units.ParseBound(text, time.Time{})
	if s.Recorded {
		t, err = units.RecordedTime(text)
	}
	if err == nil && t.Relative {
		err = errors.New("counts back from now, which is not known here")
	}
	if err != nil {
		return 0, err
	}
	return instant(t).UnixMicro(), nil
}

// size is a --min-size or --max-size.
func (s *Spec) size(text string) (bytes int64, fraction bool, err error) {
	if s.Recorded {
		return units.RecordedSize(text)
	}
	return units.ParseSize(text)
}

// Texts are filters as the run's identity records them, name=value each
// (reader.Filter.String).
func Texts(filters []reader.Filter) []string {
	out := make([]string, len(filters))
	for i, f := range filters {
		out[i] = f.String()
	}
	return out
}
