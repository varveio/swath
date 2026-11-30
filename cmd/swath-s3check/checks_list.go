// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"
)

// expect compares the entries a listing returned, read from the exchanges
// ev, with the ones S3 would: one missing or extra is silent; one twice,
// or out of order, a client can see and stop on.
func (t *checkRun) expect(what string, got, want []string, ev []int) {
	missing, extra, twice := compare(got, want)
	found := func(sev severity, format string, args ...any) {
		t.find(finding{Severity: sev, Text: fmt.Sprintf(format, args...), Exchanges: ev, Expected: t.rels(want), Actual: t.rels(got)}, &ruleListed)
	}
	if len(missing) > 0 {
		found(silent, "%s: %d missing (%s)", what, len(missing), clip(t.rels(missing)))
	}
	if len(extra) > 0 {
		found(silent, "%s: %d extra (%s)", what, len(extra), clip(t.rels(extra)))
	}
	if len(twice) > 0 {
		found(stop, "%s: %d sent twice (%s)", what, len(twice), clip(t.rels(twice)))
	}
	if i := unordered(got); i >= 0 {
		found(stop, "%s: not in byte order: %s after %s", what, quote(t.rel(got[i])), quote(t.rel(got[i-1])))
	}
}

// compare is how got differs from want as a set: the entries of want it
// lacks, those it has beyond want, and those it holds more than once,
// each in the order of the list it is in.
func compare(got, want []string) (missing, extra, twice []string) {
	gs, ws := set(got), set(want)
	for _, w := range want {
		if !gs[w] {
			missing = append(missing, w)
		}
	}
	seen := map[string]int{}
	for _, g := range got {
		if !ws[g] {
			extra = append(extra, g)
		}
		if seen[g]++; seen[g] == 2 {
			twice = append(twice, g)
		}
	}
	return missing, extra, twice
}

func set(ss []string) map[string]bool {
	m := make(map[string]bool, len(ss))
	for _, s := range ss {
		m[s] = true
	}
	return m
}

// unordered is the index of the first entry not above the one before, or -1.
func unordered(ss []string) int {
	for i := 1; i < len(ss); i++ {
		if ss[i] <= ss[i-1] {
			return i
		}
	}
	return -1
}

func (t *checkRun) rels(keys []string) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = t.rel(k)
	}
	return out
}

// clip quotes up to four keys, or says there are none.
func clip(keys []string) string {
	if len(keys) == 0 {
		return "nothing"
	}
	if len(keys) > 4 {
		return quote(keys[:4]...) + ", \u2026"
	}
	return quote(keys...)
}

// keysAfter is the keys above bound, in byte order: what S3 lists from
// start-after bound.
func keysAfter(keys []string, bound string) []string {
	var out []string
	for _, k := range slices.Sorted(slices.Values(keys)) {
		if k > bound {
			out = append(out, k)
		}
	}
	return out
}

// rollup is what a delimited listing of keys under prefix returns: each
// key, or its common prefix once, in byte order, keeping only entries above
// bound (S3 returns no common prefix at or below start-after).
func rollup(keys []string, prefix, delim, bound string) []string {
	var out []string
	for _, k := range slices.Sorted(slices.Values(keys)) {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		e := k
		if i := strings.Index(k[len(prefix):], delim); i >= 0 {
			e = k[:len(prefix)+i+len(delim)]
		}
		if e > bound && (len(out) == 0 || out[len(out)-1] != e) {
			out = append(out, e)
		}
	}
	return out
}

// expectDelimited compares a delimited listing with the entries S3 would
// send (rollup's): its keys in full, order included; its common prefixes
// as a set, then their order, which AWS documents as byte order ("Amazon S3
// sorts object keys, including prefixes, lexicographically by their UTF-8
// encoded byte values").
func (t *checkRun) expectDelimited(what, delim string, p *listPage, want []string) {
	var keys, prefixes []string
	for _, w := range want {
		if strings.HasSuffix(w, delim) {
			prefixes = append(prefixes, w)
		} else {
			keys = append(keys, w)
		}
	}
	t.expect(what+", keys", p.Keys, keys, p.exchanges)
	t.expect(what+", common prefixes", slices.Sorted(slices.Values(p.Prefixes)), prefixes, p.exchanges)
	if !slices.IsSorted(p.Prefixes) {
		t.find(finding{Severity: stop, Text: fmt.Sprintf("%s: common prefixes in the order %s, not byte order of the decoded names", what, clip(t.rels(p.Prefixes))),
			Exchanges: p.exchanges, Expected: t.rels(prefixes), Actual: t.rels(p.Prefixes)}, &ruleListed)
	}
}

func checkOrderPrefixKey(t *checkRun) error {
	keys, err := t.plantKeys("a.jpg", "a.jpg (1)", "a.jpg.orig", "a.jpg_", "d/", "d/0", "k", "k0", "k9", "k:")
	if err != nil {
		return err
	}
	_, err = t.walkExpect("listing", listQuery{Prefix: t.prefix}, keys)
	return err
}

func checkOrderUnnormalized(t *checkRun) error {
	keys, err := t.plantKeys("e\u0301x", "\u00e9y", "f", "~", "\u212b", "A\u030a", "\u00c5")
	if err != nil {
		return err
	}
	_, err = t.walkExpect("listing", listQuery{Prefix: t.prefix}, keys)
	return err
}

func checkPrefixRawBytes(t *checkRun) error {
	keys, err := t.plantKeys("e\u0301x", "\u00e9y", "f")
	if err != nil {
		return err
	}
	for _, p := range []string{"e", "\u00e9", "e\u0301"} {
		want := slices.DeleteFunc(slices.Clone(keys), func(k string) bool { return !strings.HasPrefix(k, t.key(p)) })
		if _, err := t.walkExpect(fmt.Sprintf("prefix %s", quote(p)), listQuery{Prefix: t.key(p)}, want); err != nil {
			return err
		}
	}
	return nil
}

func checkPrefixInvalidUTF8(t *checkRun) error {
	keys, err := t.plantKeys("\ufffdy", "\u00e9y", "f")
	if err != nil {
		return err
	}
	// Each page is asked with the patience a write gets: one server error
	// or throttled answer is asked again before it is judged.
	mark := t.mark()
	got, _, err := t.walkWith(listQuery{Prefix: t.key("\xc3")}, t.listPatiently)
	var se *statusError
	switch {
	case errors.As(err, &se) && operational(se.Status, se.Code) && !deniedCode(se.Status, se.Code):
		return fmt.Errorf("the prefix could not be judged: %w", err)
	case errors.As(err, &se) && se.Status/100 == 5:
		// SeaweedFS 4.55 answers this prefix 500 and a valid one 200: the
		// 500 is the prefix's, and says nothing of how the store reads it.
		if _, cerr := t.list(listQuery{Prefix: t.key("f")}); cerr != nil {
			return err
		}
		return &notJudged{"the store answers the listing with a server error: " + se.Error()}
	case errors.As(err, &se) && se.Status/100 == 4 && !deniedCode(se.Status, se.Code):
		return nil // as AWS: it signs the U+FFFD form, so a signed request carrying the byte is refused (403)
	case errors.As(err, &se) && deniedCode(se.Status, se.Code):
		// A refusal that names the caller (Garage: 403 AccessDenied, "Invalid
		// signature") is the prefix's only if the same credentials list a
		// valid prefix: then it is a refusal, as on AWS.
		if _, cerr := t.list(listQuery{Prefix: t.key("f")}); cerr != nil {
			return err
		}
		return nil
	case err != nil:
		return err
	}
	// Unsigned, AWS reads the byte as U+FFFD (it echoes the prefix so) and lists the keys beginning with that.
	want := slices.DeleteFunc(slices.Clone(keys), func(k string) bool { return k != t.key("\ufffdy") })
	if !slices.Equal(got, want) {
		t.find(finding{Severity: difference, Text: fmt.Sprintf(`prefix "\xc3" lists %s, where AWS, reading it as U+FFFD, lists %s`, clip(t.rels(got)), clip(t.rels(want))),
			Exchanges: t.since(mark), Expected: t.rels(want), Actual: t.rels(got)}, nil)
	}
	return nil
}

func checkNFDNFCDistinct(t *checkRun) error {
	nfd, nfc := "pair-cafe\u0301", "pair-caf\u00e9"
	keys, err := t.plant(map[string]string{nfd: "nfd", nfc: "nfc"}, nil) // NFD sorts first, so NFC is written last
	if err != nil {
		return err
	}
	// AWS keeps both spellings but does not promise to (established): a
	// store that folds them into one key differs. A listing wrong in any
	// other way breaks what AWS documents of every listing.
	mark := t.mark()
	got, pages, err := t.walk(listQuery{Prefix: t.prefix})
	stopped := errors.Is(err, errStopped) // recorded
	if err != nil && !stopped {
		return err
	}
	read := map[string]string{} // each spelling's key whose GET answers 200, and its body
	for name, body := range map[string]string{nfd: "nfd", nfc: "nfc"} {
		resp, err := t.get(t.bucket, t.key(name))
		switch {
		case err != nil:
			return err
		case resp.Status >= 500 || throttled(resp) || denied(resp):
			return fmt.Errorf("GET %s: %d %s", quote(name), resp.Status, errorCode(resp.Body))
		}
		if resp.Status != 200 || string(resp.Body) != body {
			t.differ("GET %s: %d %q, want 200 %q (one object for both spellings)", quote(name), resp.Status, resp.Body, body)
		}
		if resp.Status == 200 {
			read[t.key(name)] = string(resp.Body)
		}
	}
	// One key listed for both spellings is the fold when the store keeps
	// one object for them, read back either way: both spellings answer
	// the body put last (R2, which folds on write and on read), or the
	// listed one answers and the other is not found (a store that folds on
	// write only). Where each spelling answers its own body, the store
	// keeps two objects and the listing leaves one out: a silent deviation.
	two := read[t.key(nfd)] == "nfd" && read[t.key(nfc)] == "nfc"
	readable := func(k string) bool { _, ok := read[k]; return ok }
	switch {
	case stopped:
	case len(got) == 1 && slices.Contains(keys, got[0]) && readable(got[0]) && !two:
		t.find(finding{Severity: difference, Text: fmt.Sprintf("the listing holds one key, %s, for both spellings", quote(t.rel(got[0]))),
			Exchanges: t.since(mark), Expected: t.rels(keys), Actual: t.rels(got)}, nil)
	default:
		t.expect("listing", got, keys, exchangesOf(pages))
	}
	return nil
}

func checkStartAfterExclusive(t *checkRun) error {
	keys, err := t.plantKeys("a", "b", "d", "e")
	if err != nil {
		return err
	}
	for _, b := range []string{t.key("b"), t.key("c"), t.prefix, strings.TrimSuffix(t.prefix, "/"), t.key("z"), t.key("e")} {
		if _, err := t.walkExpect("start-after "+quote(t.rel(b)), listQuery{Prefix: t.prefix, StartAfter: b}, keysAfter(keys, b)); err != nil {
			return err
		}
	}
	return nil
}

func checkStartAfterByteOrder(t *checkRun) error {
	keys, err := t.plantKeys("q", "q0", "q:7", "q:8", "q~", "r")
	if err != nil {
		return err
	}
	for _, b := range []string{"q:7", "q", "q9"} {
		if _, err := t.walkExpect("start-after "+quote(b), listQuery{Prefix: t.prefix, StartAfter: t.key(b)}, keysAfter(keys, t.key(b))); err != nil {
			return err
		}
	}
	return nil
}

func checkStartAfterInFolder(t *checkRun) error {
	var names []string
	for i := 1; i <= 10; i++ {
		names = append(names, fmt.Sprintf("a-x/%02d", i))
	}
	keys, err := t.plantKeys(append(names, "a/1", "a/2", "a/3")...)
	if err != nil {
		return err
	}
	for _, c := range []struct {
		bound string
		max   int
	}{{"a/", 5}, {"a/", 10}, {"a/1", 5}} {
		if _, err := t.walkExpect(fmt.Sprintf("start-after %s at max-keys %d", quote(c.bound), c.max), listQuery{Prefix: t.prefix, StartAfter: t.key(c.bound), MaxKeys: c.max}, keysAfter(keys, t.key(c.bound))); err != nil {
			return err
		}
	}
	return nil
}

func checkStartAfterTokens(t *checkRun) error {
	names := []string{"d/", "e"}
	for i := range 10 {
		names = append(names, fmt.Sprintf("d/%d", i))
	}
	keys, err := t.plantKeys(names...)
	if err != nil {
		return err
	}
	for _, c := range []struct {
		bound string
		max   int
	}{{"d/", 3}, {"d/4", 2}, {"d/", 1}} {
		if _, err := t.walkExpect(fmt.Sprintf("start-after %s by tokens at max-keys %d", quote(c.bound), c.max), listQuery{Prefix: t.prefix, StartAfter: t.key(c.bound), MaxKeys: c.max}, keysAfter(keys, t.key(c.bound))); err != nil {
			return err
		}
	}
	return nil
}

func checkBoundsSpecial(t *checkRun) error {
	names := []string{"a b", "a+b", "a%20b", "a%2Bb", "a%", "a%%", "a", "b"}
	keys, err := t.plantKeys(names...)
	if err != nil {
		return err
	}
	for _, n := range append([]string{""}, names...) {
		q := listQuery{Prefix: t.prefix}
		if n != "" {
			q.StartAfter = t.key(n)
		}
		if _, err := t.walkExpect("start-after "+quote(n), q, keysAfter(keys, q.StartAfter)); err != nil {
			return err
		}
	}
	return nil
}

func checkDelimiterSpellings(t *checkRun) error {
	keys, err := t.plantKeys("\u00e9/x", "e\u0301/y", "e", "e.txt", "f/x")
	if err != nil {
		return err
	}
	p, ok, err := t.listAll(listQuery{Prefix: t.prefix, Delimiter: "/"})
	if !ok {
		return err
	}
	t.expectDelimited("delimiter /", "/", p, rollup(keys, t.prefix, "/", ""))
	for _, f := range []string{"e\u0301/", "\u00e9/"} {
		if _, err := t.walkExpect("folder "+quote(f), listQuery{Prefix: t.key(f), Delimiter: "/"}, rollup(keys, t.key(f), "/", "")); err != nil {
			return err
		}
	}
	return nil
}

func checkPrefixesEncodedOrder(t *checkRun) error {
	keys, err := t.plantKeys("-/x", ":/x", ";/x", "a/x", "+/x", " /x", "e\u0301/x", "\u00e9/x")
	if err != nil {
		return err
	}
	p, ok, err := t.listAll(listQuery{Prefix: t.prefix, Delimiter: "/"})
	if !ok {
		return err
	}
	t.expectDelimited("delimiter /", "/", p, rollup(keys, t.prefix, "/", ""))
	return nil
}

func checkDelimiterPaginated(t *checkRun) error {
	keys, err := t.plantKeys("d/", "d/0", "d/1", "e/x", "e/y", "f", "g/a/b", "h", "i/", "j")
	if err != nil {
		return err
	}
	for _, max := range []int{1, 2, 3} {
		pages, err := t.walkExpect(fmt.Sprintf("delimiter / at max-keys %d", max), listQuery{Prefix: t.prefix, Delimiter: "/", MaxKeys: max}, rollup(keys, t.prefix, "/", ""))
		if err != nil {
			return err
		}
		for i, p := range pages {
			if n := len(p.Keys) + len(p.Prefixes); p.KeyCount != nil && *p.KeyCount != n {
				t.findOn(p.exchanges, minor, "max-keys %d page %d: KeyCount %d for %d keys and common prefixes", max, i+1, *p.KeyCount, n)
			}
		}
	}
	for _, f := range []string{"d/", "i/"} {
		if _, err := t.walkExpect("folder "+quote(f)+" with its marker", listQuery{Prefix: t.key(f), Delimiter: "/", MaxKeys: 1}, rollup(keys, t.key(f), "/", "")); err != nil {
			return err
		}
	}
	return nil
}

func checkDelimiterStartAfter(t *checkRun) error {
	keys, err := t.plantKeys("g/1", "g/2", "g/3", "h", "i/1")
	if err != nil {
		return err
	}
	// AWS documents it: a common prefix not after start-after is left out
	// (walk reports one returned). What remains must be what follows.
	for _, b := range []string{"g/1", "g/", "g", "h"} {
		if _, err := t.walkExpect("delimiter / start-after "+quote(b), listQuery{Prefix: t.prefix, Delimiter: "/", StartAfter: t.key(b)}, rollup(keys, t.prefix, "/", t.key(b))); err != nil {
			return err
		}
	}
	return nil
}

// padded is name grown to a key of n bytes under the check's prefix.
func (t *checkRun) padded(name string, n int) string {
	return name + strings.Repeat("x", n-len(t.prefix)-len(name))
}

func checkLongKeyBounds(t *checkRun) error {
	names := []string{t.padded("a", 1024), t.padded("b", 1024), t.padded("c", 1024)}
	keys, err := t.plantKeys(names...)
	if err != nil {
		return err
	}
	for _, w := range []struct {
		what string
		q    listQuery
		want []string
	}{
		{"start-after a stored 1,024-byte key", listQuery{Prefix: t.prefix, StartAfter: keys[0]}, keys[1:]},
		{"the continuation token after a 1,024-byte key", listQuery{Prefix: t.prefix, MaxKeys: 1}, keys},
	} {
		var se *statusError
		got, pages, err := t.walk(w.q)
		switch {
		case errors.As(err, &se) && operational(se.Status, se.Code):
			return fmt.Errorf("%s: %w", w.what, err)
		case errors.As(err, &se) && se.Status/100 == 4:
			t.deviate(stop, "%s: %s", w.what, se)
		case errors.Is(err, errStopped): // its finding is recorded; the next listing is still checked
		case err != nil:
			return err
		default:
			t.expect(w.what, got, w.want, exchangesOf(pages))
		}
	}
	return nil
}

func checkKeyCharset(t *checkRun) error {
	names := map[string]string{} // name -> label
	for c := 1; c < 0x20; c++ {
		names[fmt.Sprintf("c%02x%c", c, c)] = fmt.Sprintf("0x%02x", c)
	}
	names["c7f\x7f"] = "0x7f"
	names["d/e/./x"], names["d/e/x/."], names["d/e/../x"], names["d/e/x/.."] = "a . segment", "a trailing .", "a .. segment", "a trailing .."
	names["d//x"] = "an empty segment"
	names[t.padded("l", 1024)] = "1,024 bytes"
	var all []string
	for n := range names {
		all = append(all, n)
	}
	t.probing = true // refusals are what it measures; a probe that fails is named, not the end of the check
	keys, err := t.plantSome(func(string) bool { return true }, all...)
	if err != nil {
		return err
	}
	label := map[string]string{}
	for n, l := range names {
		label[t.key(n)] = l
	}
	stored := set(keys)
	var refused []string
	for _, n := range slices.Sorted(slices.Values(all)) {
		if _, ok := t.unjudged[t.key(n)]; !stored[t.key(n)] && !ok {
			refused = append(refused, names[n])
		}
	}
	// What AWS refuses (measured 2026-11-29): a key over 1,024 bytes, and NUL.
	for _, c := range []struct{ key, what string }{{t.key(t.padded("m", 1025)), "a 1,025-byte key"}, {t.key("c00\x00"), "a key holding NUL"}} {
		label[c.key] = c.what
		resp, err := t.putPatiently(t.bucket, c.key, nil)
		switch {
		case err != nil && t.ctx.Err() != nil:
			return err
		case err != nil:
			t.unjudge(c.key, err, nil)
		case acked(resp):
			t.differ("%s is stored (AWS refuses it)", c.what)
			keys = append(keys, c.key)
			slices.Sort(keys)
		case resp.Status/100 == 4 && !denied(resp) && !throttled(resp): // refused, as on AWS
		default:
			t.unjudge(c.key, nil, resp)
		}
	}
	if len(refused) > 0 {
		t.findOn(t.refusals, difference, "refuses keys AWS stores: %s", strings.Join(refused, ", "))
	}
	got, pages, err := t.walk(listQuery{Prefix: t.prefix})
	switch {
	case errors.Is(err, errStopped):
	case err != nil:
		return err
	default:
		// A probe whose write got no usable answer may or may not be stored.
		got = slices.DeleteFunc(got, func(k string) bool { _, ok := t.unjudged[k]; return ok })
		t.expect("the stored keys listed", got, keys, exchangesOf(pages))
	}
	// A probe the store answers with a server error says the store cannot
	// take that key, here, now: it is named, not judged, and the check
	// stands. Any other failure (a lost answer, throttling or refused
	// credentials that do not end) is the run's.
	var server, other []string
	var answered []int
	for _, k := range slices.Sorted(maps.Keys(t.unjudged)) {
		u := t.unjudged[k]
		why := fmt.Sprintf("%s (%s)", label[k], u.why)
		if u.server {
			server = append(server, why)
			answered = append(answered, u.exchanges...)
		} else {
			other = append(other, why)
		}
	}
	if len(server) > 0 {
		t.findOn(answered, remark, "not judged, the store answers the write with a server error: %s", strings.Join(server, ", "))
	}
	if len(other) > 0 {
		return fmt.Errorf("not judged, the write got no usable answer: %s", strings.Join(other, ", "))
	}
	return nil
}

func checkEncodingRoundtrip(t *checkRun) error {
	keys, err := t.plantSome(holdsControl, // B2 refuses control characters
		"a b", "a+b", "a%41", "a%", "a&<>\"'", "a\x01", "a\u00e9", "a\t")
	if err != nil {
		return err
	}
	p, ok, err := t.listAll(listQuery{Prefix: t.prefix})
	if !ok {
		return err
	}
	if p.EncodingType != "url" {
		t.findOn(p.exchanges, silent, "encoding-type=url was asked but the answer does not say EncodingType url, so a client cannot tell encoded keys from raw ones")
	}
	t.expect("keys decoded", p.Keys, keys, p.exchanges)
	return nil
}

// holdsControl reports whether name holds a C0 control character or DEL,
// which some stores refuse in a key (B2): a fixture can do without such
// keys.
func holdsControl(name string) bool {
	return strings.ContainsFunc(name, func(r rune) bool { return r < 0x20 || r == 0x7f })
}

// safeBound is the bound rule swath sends start-after with
// (keyrange.SafeKey): valid UTF-8 with no C0, DEL, C1, surrogate or
// non-character. A store may refuse other bounds; no check sends one.
func safeBound(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		switch {
		case r < 0x20, r == 0x7F, r >= 0x80 && r <= 0x9F, r >= 0xFDD0 && r <= 0xFDEF, r&0xFFFE == 0xFFFE:
			return false
		}
	}
	return true
}
