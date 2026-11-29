// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"
)

// tokenNames put keys XML cannot carry (C0 controls, U+FFFF) at every page
// end, each with siblings that sort between the key and its U+FFFD form,
// as keys and as common prefixes: a token that is the key written as text
// resumes past them, or before the key.
var tokenNames = []string{
	"a0", "a1",
	"file\x1b[0m", "file\x1b[1m", "file-", "file.", "files/x", "fz",
	"k\x01", "k\x01a", "k-", "k.",
	"q\uffff", "q\U0001F600", "q~",
	"c\x01/x", "c\x01/y", "c-/x", "c./x",
	"z",
}

func checkTokenResume(t *checkRun) error {
	// A store may refuse control characters in keys (B2); then U+FFFF and
	// the ASCII siblings are still checked.
	c0 := func(name string) bool {
		return strings.ContainsFunc(name, func(r rune) bool { return r < 0x20 || r == 0x7f })
	}
	keys, err := t.plantSome(c0, tokenNames...)
	if err != nil {
		return err
	}
	for _, c := range []struct {
		delim string
		max   int
	}{{"", 1}, {"", 2}, {"/", 1}, {"/", 2}} {
		got, _, err := t.walk(listQuery{Prefix: t.prefix, Delimiter: c.delim, MaxKeys: c.max})
		if errors.Is(err, errStopped) {
			continue // recorded; the other listings still count
		}
		if err != nil {
			return err
		}
		want := keys
		what := fmt.Sprintf("tokens at max-keys %d", c.max)
		if c.delim != "" {
			want = rollup(keys, t.prefix, c.delim, "")
			what += " with delimiter /"
		}
		t.expect(what, got, want)
	}
	return nil
}

func checkPageShape(t *checkRun) error {
	var names []string
	for i := range 10 {
		names = append(names, fmt.Sprintf("k%02d", i))
	}
	keys, err := t.plantKeys(append(names, "f/a", "f/b")...)
	if err != nil {
		return err
	}
	for _, c := range []struct {
		delim string
		max   int
	}{{"", 3}, {"/", 2}, {"", 1500}} {
		got, pages, err := t.walk(listQuery{Prefix: t.prefix, Delimiter: c.delim, MaxKeys: c.max})
		if errors.Is(err, errStopped) {
			continue // recorded; the other listings still count
		}
		if err != nil {
			return err
		}
		want := keys
		if c.delim != "" {
			want = rollup(keys, t.prefix, c.delim, "")
		}
		t.expect(fmt.Sprintf("max-keys %d", c.max), got, want)
		for i, p := range pages {
			n := len(p.Keys) + len(p.Prefixes)
			switch {
			case n > c.max:
				t.deviate(stop, "max-keys %d: page %d holds %d entries", c.max, i+1, n)
			case p.KeyCount == nil:
				t.deviate(minor, "max-keys %d: page %d has no KeyCount", c.max, i+1)
			case *p.KeyCount != n:
				t.deviate(minor, "max-keys %d: page %d KeyCount %d for %d entries", c.max, i+1, *p.KeyCount, n)
			}
		}
	}
	return nil
}

// skew is how far a store's LastModified may be from this machine's clock
// before it is reported: swath's end check trusts timestamps to a minute.
const skew = 60 * time.Second

func checkMetadata(t *checkRun) error {
	bodies := map[string]string{"s0": "", "s1": "x", "s5": "hello", "s4k": strings.Repeat("z", 4096)}
	before := time.Now()
	keys, err := t.plant(bodies, nil)
	if err != nil {
		return err
	}
	after := time.Now()
	p, err := t.listAll(listQuery{Prefix: t.prefix})
	switch {
	case errors.Is(err, errStopped):
		return nil // recorded
	case err != nil:
		return err
	}
	t.expect("listing", p.Keys, keys)
	for _, o := range p.Objects {
		name := t.rel(o.Key)
		want := int64(len(bodies[name]))
		switch {
		case o.Size == nil:
			t.deviate(silent, "%s: no Size", quote(name))
		case *o.Size != want:
			t.deviate(silent, "%s: Size %d for %d bytes", quote(name), *o.Size, want)
		}
		if o.ETag == "" {
			t.deviate(minor, "%s: no ETag", quote(name))
		}
		m, err := time.Parse(time.RFC3339Nano, o.LastModified)
		switch {
		case o.LastModified == "":
			t.deviate(stop, "%s: no LastModified", quote(name))
		case err != nil:
			t.deviate(stop, "%s: LastModified %q: %v", quote(name), o.LastModified, err)
		case m.Before(before.Add(-skew)) || m.After(after.Add(skew)):
			t.differ("%s: LastModified %s, this machine's clock said %s\u2013%s (the store's clock, or this one, is off)",
				quote(name), o.LastModified, before.UTC().Format(time.RFC3339), after.UTC().Format(time.RFC3339))
		}
	}
	return nil
}

func checkMaxKeysCap(t *checkRun) error {
	var names []string
	for i := range 1001 {
		names = append(names, fmt.Sprintf("k%04d", i))
	}
	keys, err := t.plantKeys(names...)
	if err != nil {
		return err
	}
	// One walk: the cap is judged on every page of the listing whose
	// entries are then compared.
	got, pages, err := t.walk(listQuery{Prefix: t.prefix, MaxKeys: 1500})
	for i, p := range pages {
		if n := len(p.Keys) + len(p.Prefixes); n > 1000 {
			t.deviate(minor, "max-keys 1500: page %d holds %d keys (AWS documents at most 1,000)", i+1, n)
		}
	}
	switch {
	case errors.Is(err, errStopped):
		return nil // recorded
	case err != nil:
		return err
	}
	t.expect("max-keys 1500 by tokens", got, keys)
	return nil
}

// randomNames is a corpus like the one that found R2's order rule: short
// stems from an alphabet of order-sensitive characters, each with a few
// suffixes, so keys that are prefixes of others and NFC look-alikes abound.
func randomNames(seed uint64, n int) []string {
	alpha := []string{"a", "b", "k", "z", "0", "1", "9", ":", ";", "A", "Z", "_", "-", ".", "/", " ", "~", "!",
		"\x01", "\x7f", "\u00e9", "e\u0301", "\u00c5", "\u212b", "A\u030a", "K", "\u212a", "\ufb01", "fi", "\uac00",
		"\u1100\u1161", "\U0001f600", "\uffff", "\u0080"}
	suffixes := []string{"", "0", "9", ":", ";", "/", ".", "-", " ", "~", "!", "\x01", "\x7f", "00", "9z", ":a", "/x",
		"\u00e9", "e\u0301", "\U0001f600", "\uffff", "\u212a"}
	r := rand.New(rand.NewPCG(seed, seed))
	seen := map[string]bool{}
	var out []string
	for len(out) < n {
		var stem strings.Builder
		for range 1 + r.IntN(4) {
			stem.WriteString(alpha[r.IntN(len(alpha))])
		}
		for range 2 + r.IntN(5) {
			k := stem.String() + suffixes[r.IntN(len(suffixes))]
			if !seen[k] && len(out) < n {
				seen[k] = true
				out = append(out, k)
			}
		}
	}
	return out
}

func checkOrderRandom(seed uint64) func(t *checkRun) error {
	return func(t *checkRun) error {
		names := randomNames(seed, 500)
		keys, err := t.plantSome(func(string) bool { return true }, names...) // a store may refuse some (key-charset)
		if err != nil {
			return err
		}
		if len(keys) < len(names)/2 {
			return &fixtureRefused{[]string{fmt.Sprintf("%d of the corpus's %d keys", len(names)-len(keys), len(names))}}
		}
		if err := t.walkExpect(fmt.Sprintf("a random corpus (seed %d)", seed), listQuery{Prefix: t.prefix}, keys); err != nil {
			return err
		}
		return nil
	}
}
