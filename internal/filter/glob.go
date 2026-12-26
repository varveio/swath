// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package filter

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

// A glob (--include, --exclude) matches the whole of its target: the key
// relative to the source's prefix up to its last '/' (Spec.Base). A
// pattern with a '/' is anchored at that root (a leading '/' only
// anchors); one without matches the last segment at any depth. A key
// ending in '/' (a directory's row) matches as the key without it, its
// name, except for a pattern that ends in '/', which matches directories'
// keys only. *
// is any run of characters but '/', ? one character but '/', ** any number
// of whole segments (only as a segment of its own; a trailing one, a/**,
// at least one: below a/, not a/ itself), [a-z] one character of
// a class ([!a-z]: one not in it; never '/'), {a,b} one of the
// alternatives (not nested), each a pattern of its own: dir/{a/,b} is
// dir/a/, which ends in '/', or dir/b, which does not (at most
// maxBraceTail groups end a glob), \c the character c.
type globRe struct {
	// names and dirs are RE2 expressions matching the whole of their
	// target in time linear in the key, newlines included: names, for
	// the pattern's spellings that do not end in '/', a key without its
	// trailing '/'; dirs, for those that do, a directory's key; each ""
	// for none (globSet).
	names, dirs string
	// descendants matches the directory keys whose descendants a terminal
	// recursive segment covers, "" without one (PruneDirectories).
	descendants string
}

// globRegexp translates glob p, deciding per {} alternative whether a
// spelling ends in '/'. Only the groups after the last piece outside
// braces can decide it, so only they are split.
func globRegexp(p string) (globRe, error) {
	var g globRe
	if p == "" {
		return g, errors.New("empty pattern")
	}
	anchored := strings.Contains(p, "/")
	body := strings.TrimPrefix(p, "/")
	if body == "" {
		return g, errors.New("nothing after the leading /")
	}
	var b strings.Builder
	b.WriteString(`\A`)
	if !anchored {
		b.WriteString(anySegments)
	}
	// head is b's length at the end of the last piece outside braces
	// (headSet: there is one), headSlash whether that piece is a '/' (a
	// ** before one included), tail the groups since; in a group, group
	// and alt are where b's group and its current alternative start,
	// altSlash whether that alternative's last piece is a '/'.
	head, headSet, headSlash := b.Len(), false, false
	var tail []globGroup
	inBrace, group, alt, altSlash := false, 0, 0, false
	piece := func(slash bool) {
		if inBrace {
			altSlash = slash
		} else {
			head, headSet, headSlash, tail = b.Len(), true, slash, nil
		}
	}
	endAlt := func() {
		g := &tail[len(tail)-1]
		g.alts = append(g.alts, globAlt{b.String()[alt:], alt == b.Len(), altSlash})
	}
	for i := 0; i < len(body); {
		switch c := body[i]; {
		case c == '*' && i+1 < len(body) && body[i+1] == '*':
			end := i+2 == len(body)
			if inBrace || i > 0 && body[i-1] != '/' || !end && body[i+2] != '/' {
				return g, errors.New("** must be a whole segment (a/**/b, **/x, a/**)")
			}
			switch {
			case end:
				// a/** is what lies below a/, not the a/ row itself
				// (as gitignore's): --exclude a or a/ drops that row.
				// Every key below a/ starts a/, and the a/ row is
				// matched as its name, a.
				if i > 0 {
					g.descendants = b.String() + `\z`
				}
				b.WriteString(`(?s:.*)`)
				i += 2
				piece(false)
			default:
				b.WriteString(anySegments)
				i += 3
				piece(true)
			}
		case c == '*':
			b.WriteString(`[^/]*`)
			i++
			piece(false)
		case c == '?':
			b.WriteString(`[^/]`)
			i++
			piece(false)
		case c == '[':
			n, err := globClass(&b, body[i:])
			if err != nil {
				return g, err
			}
			i += n
			piece(false)
		case c == '{':
			if inBrace {
				return g, errors.New("nested { is not supported")
			}
			inBrace, group = true, b.Len()
			b.WriteString(`(?:`)
			tail = append(tail, globGroup{})
			alt, altSlash = b.Len(), false
			i++
		case c == ',' && inBrace:
			endAlt()
			b.WriteByte('|')
			alt, altSlash = b.Len(), false
			i++
		case c == '}':
			if !inBrace {
				return g, errors.New("} without {")
			}
			endAlt()
			inBrace = false
			b.WriteByte(')')
			tail[len(tail)-1].re = b.String()[group:]
			i++
		default:
			if c == '\\' {
				if i++; i == len(body) {
					return g, errors.New(`trailing \`)
				}
			}
			r, n := utf8.DecodeRuneInString(body[i:])
			b.WriteString(regexp.QuoteMeta(body[i : i+n]))
			i += n
			piece(r == '/')
		}
	}
	if inBrace {
		return g, errors.New("{ without }")
	}
	if len(tail) > maxBraceTail {
		return g, fmt.Errorf("ends in more than %d {} groups", maxBraceTail)
	}
	h, dir := b.String()[:head], headSet && headSlash
	g.names, g.dirs = splitTail(h, dir, tail, false), splitTail(h, dir, tail, true)
	return g, nil
}

// maxBraceTail bounds the {} groups that end a glob: splitTail nests one
// level for each, and RE2 refuses an expression nested too deeply (past
// about 450 such levels).
const maxBraceTail = 100

// globGroup is a {} group: its expression and its alternatives; globAlt
// one of them: its expression, whether it is empty, and whether it ends in
// '/'.
type globGroup struct {
	re   string
	alts []globAlt
}

type globAlt struct {
	re           string
	empty, slash bool
}

// splitTail is the expression of a glob's spellings that end in '/' (slash)
// or of the others, "" for none. head is the expression up to the last
// piece outside braces, headSlash whether that piece is a '/' (false
// without one), tail the groups after it. A spelling's last non-empty
// alternative decides, or head when every alternative it takes is empty:
// with S(G) a group's non-empty alternatives of the kind,
//
//	K(j) = S(G[j]) | G[j] K(j+1)	(the first only when G[j+1:] can all be empty)
//
// written from the first group on, one nested level per group, so the
// expression grows with the pattern, each group in it once or twice.
func splitTail(head string, headSlash bool, tail []globGroup, slash bool) string {
	// nullable[j]: the groups from j on can all be empty; later[j]: a
	// spelling of the kind can end in a group from j on.
	nullable := make([]bool, len(tail)+1)
	later := make([]bool, len(tail)+1)
	nullable[len(tail)] = true
	last := make([][]string, len(tail)) // each group's alternatives of the kind
	for j := len(tail) - 1; j >= 0; j-- {
		for _, a := range tail[j].alts {
			if a.empty {
				nullable[j] = true
			} else if a.slash == slash {
				last[j] = append(last[j], a.re)
			}
		}
		nullable[j] = nullable[j] && nullable[j+1]
		later[j] = later[j+1] || nullable[j+1] && len(last[j]) > 0
	}
	ends := headSlash == slash && nullable[0] // head itself, its groups empty
	if !ends && !later[0] {
		return ""
	}
	var b strings.Builder
	b.WriteString(head)
	optional := ends && later[0]
	if optional {
		b.WriteString(`(?:`)
	}
	open := 0
	for j := 0; j < len(tail) && later[j]; j++ {
		end := nullable[j+1] && len(last[j]) > 0
		if !later[j+1] { // a spelling of the kind ends here
			b.WriteString(`(?:` + strings.Join(last[j], "|") + `)`)
			break
		}
		if end {
			b.WriteString(`(?:(?:` + strings.Join(last[j], "|") + `)|`)
			open++
		}
		b.WriteString(tail[j].re)
	}
	b.WriteString(strings.Repeat(")", open))
	if optional {
		b.WriteString(`)?`)
	}
	b.WriteString(`\z`)
	return b.String()
}

// anySegments is ** followed by '/': zero or more whole segments.
const anySegments = `(?:[^/]*/)*`

// globClass writes the class at the start of s ([...]) and returns its
// length. A class never matches '/': a range across it leaves it out, and
// a '/' of its own is refused (it could never match).
func globClass(b *strings.Builder, s string) (int, error) {
	i, neg := 1, false
	if i < len(s) && s[i] == '!' {
		neg, i = true, i+1
	}
	type span struct{ lo, hi rune }
	var spans []span
	one := func() (rune, error) {
		if i < len(s) && s[i] == '\\' {
			i++
		}
		if i >= len(s) {
			return 0, errors.New("[ without ]")
		}
		r, n := utf8.DecodeRuneInString(s[i:])
		i += n
		return r, nil
	}
	for first := true; ; first = false {
		if i >= len(s) {
			return 0, errors.New("[ without ]")
		}
		if s[i] == ']' && !first {
			break
		}
		if strings.HasPrefix(s[i:], "[:") {
			return 0, errors.New("[:class:] is not supported")
		}
		lo, err := one()
		if err != nil {
			return 0, err
		}
		hi := lo
		if i+1 < len(s) && s[i] == '-' && s[i+1] != ']' {
			i++
			if hi, err = one(); err != nil {
				return 0, err
			}
			if hi < lo {
				return 0, fmt.Errorf("range %c-%c is out of order", lo, hi)
			}
		}
		if !neg && lo == '/' && hi == '/' {
			return 0, errors.New("[/] never matches: '/' separates segments")
		}
		if !neg && lo <= '/' && '/' <= hi {
			spans = append(spans, span{lo, '/' - 1}, span{'/' + 1, hi})
		} else {
			spans = append(spans, span{lo, hi})
		}
	}
	b.WriteByte('[')
	if neg {
		b.WriteString(`^/`)
	}
	for _, sp := range spans {
		if sp.lo <= sp.hi {
			fmt.Fprintf(b, `\x{%x}-\x{%x}`, sp.lo, sp.hi)
		}
	}
	b.WriteByte(']')
	return i + 1, nil
}

// globLiteral is the literal every key a glob matches starts with,
// relative to Spec.Base, and whether the glob is anchored (has a '/'):
// one that is not has none. Stops before U+FFFD (or invalid UTF-8) because
// Go's regexp decodes invalid UTF-8 bytes in a key as U+FFFD. p is valid
// (globRegexp).
func globLiteral(p string) (string, bool) {
	if !strings.Contains(p, "/") {
		return "", false
	}
	p = strings.TrimPrefix(p, "/")
	var b strings.Builder
	for i := 0; i < len(p); {
		switch p[i] {
		case '*', '?', '[', '{':
			return b.String(), true
		case '\\':
			i++
			if i >= len(p) {
				return b.String(), true
			}
		}
		r, w := utf8.DecodeRuneInString(p[i:])
		if r == utf8.RuneError {
			return b.String(), true
		}
		b.WriteString(p[i : i+w])
		i += w
	}
	return b.String(), true
}

// regexSign is what in glob p marks it as a regular expression carried over
// from a tool whose --include and --exclude took regular expressions, or ""
// for a glob. Only what a key glob would not contain is a sign, and each
// has a spelling that stays a glob, which the refusal gives:
//
//   - a leading ^: a glob matches its whole key, so it never needs an anchor
//     (a key starting with ^ is written \^);
//   - a final $: likewise (a key ending in $ is written \$ or [$]);
//   - \d \D \w \W \s \S: in a glob a backslash only quotes, and these
//     characters need no quoting, so the author meant a class (a literal one
//     is written without the backslash);
//   - .* with \.: a regex's any name and literal dot (.*\.gz), as no glob
//     writes it (the glob is *.gz);
//   - .+: a regex's one or more of any character (notes.+), which names
//     rarely hold (the glob is ?*; a literal .+ is written \.+), but not
//     .++, which RE2 refuses (it has no possessive +) and a name such as
//     c.++ holds;
//   - a | between ( and ): an alternation group (a glob's is {a,b}; a literal
//     | is written \| or [|]).
//
// Not signs: \. alone (a quoted dot, *\.gz), .* alone (a glob for names
// starting with a dot: dir/.* is the dot files in dir), .? (a dot and one
// character: *.? is a one-letter extension), + ? and a bare ( ) | or $
// elsewhere, which are valid in keys.
func regexSign(p string) (sign, glob string) {
	if strings.HasPrefix(p, "^") {
		return "a leading ^", `\^`
	}
	open, bar, dotStar, dot := false, false, false, false
	for i := 0; i < len(p); i++ {
		switch c := p[i]; c {
		case '\\':
			if i+1 < len(p) && strings.IndexByte("dDwWsS", p[i+1]) >= 0 {
				return `\` + p[i+1:i+2], p[i+1 : i+2]
			}
			dot = dot || i+1 < len(p) && p[i+1] == '.'
			i++
		case '.':
			switch rest := p[i+1:]; {
			case strings.HasPrefix(rest, "++"):
				i += 2
			case strings.HasPrefix(rest, "+"):
				return ".+", `?* for .+ (\.+ for a literal .+)`
			}
			dotStar = dotStar || i+1 < len(p) && p[i+1] == '*'
		case '[':
			j := i + 1
			if j < len(p) && p[j] == '!' {
				j++
			}
			if j < len(p) && p[j] == ']' {
				j++
			}
			if k := strings.IndexByte(p[min(j, len(p)):], ']'); k >= 0 {
				i = j + k
			}
		case '(':
			open, bar = true, false
		case '|':
			bar = open
		case ')':
			if open && bar {
				return "an alternation (a|b)", `{a,b}`
			}
			open, bar = false, false
		case '$':
			if i == len(p)-1 {
				return "a trailing $", `\$`
			}
		}
	}
	if dotStar && dot {
		return `.* with \.`, `* for .*`
	}
	return "", ""
}
