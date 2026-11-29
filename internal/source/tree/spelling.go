// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package tree

import (
	"sync"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

// SpelledOnce reports that name has no other canonically equivalent
// spelling: no string of other bytes has its NFD form. A store that
// matches names by a normalized form can then answer for no other name
// under it.
//
// It holds when name is valid UTF-8 and each of its runes
//
//   - is its own canonical decomposition, so nothing in name decomposes;
//   - is a starter (canonical combining class 0), so nothing reorders;
//   - begins no other rune's canonical decomposition that is all starters
//     (aliasStarts), so nothing in name composes.
//
// Proof. Let s differ from name with NFD(s) = NFD(name) = name. s is not
// in NFD form (it would equal name), and reordering does not apply (name
// is all starters, and so is s's full decomposition, which only reorders
// non-starters), so s holds a rune r that is not its own decomposition.
// NFD(r) is a run of name's runes, so all starters, and its first rune
// begins it: name holds a rune of aliasStarts.
//
// The test is conservative (a name with a rune of aliasStarts may still be
// spelled once: 'K' begins the Kelvin sign's decomposition and is its
// whole decomposition, but a Hangul leading consonant aliases only before
// a vowel), and it is as current as the Unicode tables this build links: a
// store on a later Unicode version may merge a spelling they do not know.
func SpelledOnce(name string) bool {
	starts := aliasStarts()
	for i := 0; i < len(name); {
		r, size := utf8.DecodeRuneInString(name[i:])
		if r == utf8.RuneError && size <= 1 {
			return false
		}
		p := norm.NFD.PropertiesString(name[i:])
		if p.CCC() != 0 || p.Decomposition() != nil || isHangulSyllable(r) {
			return false
		}
		if _, alias := starts[r]; alias {
			return false
		}
		i += size
	}
	return true
}

func isHangulSyllable(r rune) bool { return 0xAC00 <= r && r <= 0xD7A3 }

// aliasStarts are the runes that begin the canonical decomposition of
// another rune where that decomposition is all starters: 'K' (the Kelvin
// sign), ';' (the Greek question mark), a Hangul leading consonant (every
// syllable that starts with it). Not 'e': a precomposed e decomposes to e
// and a mark, which is no starter, and a name with a mark is not spelled
// once anyway. Built once from the normalization tables.
var aliasStarts = sync.OnceValue(func() map[rune]struct{} {
	starts := make(map[rune]struct{})
	var in [utf8.UTFMax]byte
	var out []byte
	for r := rune(0); r <= utf8.MaxRune; r++ {
		if 0xD800 <= r && r <= 0xDFFF {
			continue
		}
		n := utf8.EncodeRune(in[:], r)
		out = norm.NFD.Append(out[:0], in[:n]...)
		if string(out) == string(in[:n]) {
			continue
		}
		starters := true
		for i := 0; i < len(out) && starters; {
			p := norm.NFD.Properties(out[i:])
			starters = p.CCC() == 0
			i += max(p.Size(), 1)
		}
		if starters {
			first, _ := utf8.DecodeRune(out)
			starts[first] = struct{}{}
		}
	}
	return starts
})
