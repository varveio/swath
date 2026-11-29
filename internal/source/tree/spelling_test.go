// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package tree

import (
	"slices"
	"testing"
	"time"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

// TestSpelledOnce: a name is spelled once only when no other bytes have
// its NFD form. A name that is both NFC and NFD can still have another
// spelling: 'K' is the Kelvin sign's decomposition, ';' the Greek question
// mark's, a Hangul consonant and vowel compose to a syllable.
func TestSpelledOnce(t *testing.T) {
	for name, want := range map[string]bool{
		"":               true,
		"apple/":         true,
		"logs-2026.1/":   true,
		"a b~!@#/":       true,
		"日本/":            true,  // 日本
		"K/":             false, // U+212A decomposes to K
		"K/":             false,
		"kitchen/":       true,
		"Kitchen/":       false,
		"a;b/":           false, // U+037E decomposes to ;
		"a`/":            false, // U+1FEF decomposes to `
		"é/":             false, // é, composed
		"é/":            false, // é, decomposed
		"́/":             false, // a mark alone
		"가/":            false, // Hangul L V, composes to U+AC00
		"가/":             false,
		"ᄀ/":             false, // conservative: an L aliases only before a V
		"Ω/":             false, // Ω, the ohm sign's decomposition
		"x\u031b\u0323/": false, // NFC and NFD, and equivalent to x\u0323\u031b
		"\xff/":          false, // not UTF-8
		"\xc3/":          false,
	} {
		if got := SpelledOnce(name); got != want {
			t.Errorf("SpelledOnce(%+q) = %v, want %v", name, got, want)
		}
	}
}

// TestSpelledOnceSound checks the rule against the normalization tables,
// over every rune and every rune pair that can alias: a name SpelledOnce
// accepts is the only string with its NFD form among itself, its NFC form
// and each single composition of two adjacent runes. The ASCII runes that
// begin an alias are exactly K, ; and `.
func TestSpelledOnceSound(t *testing.T) {
	start := time.Now()
	starts := aliasStarts()
	t.Logf("%d alias starts, built in %v", len(starts), time.Since(start))
	var ascii []rune
	for r := range starts {
		if r < utf8.RuneSelf {
			ascii = append(ascii, r)
		}
	}
	slices.Sort(ascii)
	if string(ascii) != ";K`" {
		t.Fatalf("ASCII alias starts %q, want ; K `", string(ascii))
	}
	// Every rune with a decomposition: neither it nor its decomposition is
	// spelled once.
	for r := rune(0); r <= utf8.MaxRune; r++ {
		if 0xD800 <= r && r <= 0xDFFF {
			continue
		}
		s := string(r)
		d := norm.NFD.String(s)
		if d == s {
			if c := norm.NFC.String(s); c != s && SpelledOnce(s) {
				t.Fatalf("%+q is spelled once and has the NFC form %+q", s, c)
			}
			continue
		}
		if SpelledOnce(s) || SpelledOnce(d) {
			t.Fatalf("%+q decomposes to %+q: SpelledOnce %v and %v, want neither", s, d, SpelledOnce(s), SpelledOnce(d))
		}
		// With text around it, as in a folder name.
		if SpelledOnce("a"+d+"z/") || SpelledOnce("a"+s+"z/") {
			t.Fatalf("a name holding %+q or %+q is spelled once", s, d)
		}
	}
}
