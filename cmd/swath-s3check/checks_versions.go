// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// history is the version history the versions checks write: a step puts
// (or, with del, deletes) a name, in this order. A key with a C0 control
// and its siblings put the Tigris-style marker case at page ends.
var history = []struct {
	name string
	del  bool
}{
	{"a", false}, {"a", false},
	{"b", false}, {"b", true},
	{"d", false}, {"d", true}, {"d", false},
	{"m", false}, {"m", false}, {"m", false}, {"m", false}, {"m", false}, {"m", false},
	{"x\x01", false}, {"x\x01", false}, {"x\x01a", false}, {"x-", false},
}

// writeHistory writes history on the versioned bucket and returns the
// entries ListObjectVersions must send, in S3's order: keys in byte order,
// each key's newest first, as the version ids of the writes' own answers
// say (LastModified can tie, and dates a multipart upload from its start).
func (t *T) writeHistory() ([]version, error) {
	byKey := map[string][]version{}
	for _, h := range history {
		k := t.key(h.name)
		var resp *response
		var err error
		if h.del {
			resp, err = t.patiently(func() (*response, error) { return t.del(t.vers, k) })
		} else {
			resp, err = t.putPatiently(t.vers, k, []byte(h.name))
		}
		if err != nil {
			return nil, err
		}
		id := resp.Header.Get("X-Amz-Version-Id")
		if resp.Status/100 == 4 && !h.del && !denied(resp) && !throttled(resp) {
			why := fmt.Sprintf("%s: %d %s", quoteKey(h.name), resp.Status, errorCode(resp.Body))
			t.res.Refused = append(t.res.Refused, why)
			if !strings.ContainsRune(h.name, 1) { // only the control-character keys are optional
				return nil, &fixtureRefused{[]string{why}}
			}
			continue
		}
		if !acked(resp) {
			return nil, fmt.Errorf("writing %q: %d %s", h.name, resp.Status, errorCode(resp.Body))
		}
		if id == "" || id == "null" {
			return nil, errors.New("the versions bucket answered a write without a version id: is versioning on?")
		}
		byKey[k] = append([]version{{Marker: h.del, Key: k, ID: id}}, byKey[k]...)
	}
	var want []version
	for _, k := range slices.Sorted(maps.Keys(byKey)) {
		vs := byKey[k]
		vs[0].Latest = true
		want = append(want, vs...)
	}
	return want, nil
}

// walkVersions lists the check's prefix to its end at max-keys max.
func (t *T) walkVersions(max int) ([]version, error) {
	q := versionsQuery{Prefix: t.prefix, MaxKeys: max}
	var got []version
	seen := map[[2]string]bool{}
	held := 0
	for page := range pageLimit {
		p, err := t.listVersions(q)
		if err != nil {
			return got, err
		}
		got = append(got, p.Entries...)
		for _, v := range p.Entries {
			held += len(v.Key) + len(v.ID)
		}
		switch {
		case !p.Truncated:
			return got, nil
		case held > maxWalkBytes:
			t.deviate(stop, "max-keys %d: the listing sent over %d MiB of names in %d pages and was not done (the checks' fixtures are far smaller)", max, maxWalkBytes>>20, page+1)
			return got, errStopped
		}
		next := [2]string{p.NextKeyMarker, p.NextVersionID}
		if next[0] == "" || seen[next] {
			t.deviate(stop, "max-keys %d: a truncated page with markers %q (empty or repeated)", max, next)
			return got, errStopped
		}
		if held += len(next[0]) + len(next[1]); held > maxWalkBytes { // seen keeps every marker followed
			t.deviate(stop, "max-keys %d: the listing sent over %d MiB of names and markers in %d pages and was not done (the checks' fixtures are far smaller)", max, maxWalkBytes>>20, page+1)
			return got, errStopped
		}
		seen[next] = true
		q.KeyMarker, q.VersionIDMarker = next[0], next[1]
	}
	t.deviate(stop, "max-keys %d: the listing did not end within %d pages", max, pageLimit)
	return got, errStopped
}

// ids is each entry as "key version-id", and "(marker)" for a delete
// marker, for comparing walks: an entry listed as the other kind is not
// the same entry.
func (t *T) ids(vs []version) []string {
	out := make([]string, len(vs))
	for i, v := range vs {
		out[i] = fmt.Sprintf("%q %s", t.rel(v.Key), v.ID)
		if v.Marker {
			out[i] += " (marker)"
		}
	}
	return out
}

func kind(vs []version, marker bool) []version {
	return slices.DeleteFunc(slices.Clone(vs), func(v version) bool { return v.Marker != marker })
}

var versionPageSizes = []int{1000, 3, 1}

func checkVersionsOrder(t *T) error {
	want, err := t.writeHistory()
	if err != nil {
		return err
	}
	for _, max := range versionPageSizes {
		got, err := t.walkVersions(max)
		if errors.Is(err, errStopped) {
			continue // recorded; the other page sizes still count
		}
		if err != nil {
			return err
		}
		whole := t.sameEntries(max, got, want)
		for _, marker := range []bool{false, true} {
			name := map[bool]string{false: "versions", true: "delete markers"}[marker]
			if gk, wk := t.ids(kind(got, marker)), t.ids(kind(want, marker)); whole && !slices.Equal(gk, wk) {
				t.deviate(stop, "max-keys %d: the %s are not in key order, newest first: %s", max, name, clip(gk))
			}
		}
	}
	return nil
}

// sameEntries reports the entries of want that got lacks (silent), those
// it has beyond want (silent) and those it sends twice (stop), and whether
// got holds exactly want's entries: only then are their order and latest
// flags judged.
func (t *T) sameEntries(max int, got, want []version) bool {
	g, w := t.ids(got), t.ids(want)
	gs, ws := set(g), set(w)
	var missing, extra []string
	for _, s := range w {
		if !gs[s] {
			missing = append(missing, s)
		}
	}
	for _, s := range g {
		if !ws[s] {
			extra = append(extra, s)
		}
	}
	if len(missing) > 0 {
		t.deviate(silent, "max-keys %d: %d entries missing (%s)", max, len(missing), clip(missing))
	}
	if len(extra) > 0 {
		t.deviate(silent, "max-keys %d: %d entries extra (%s)", max, len(extra), clip(extra))
	}
	d := dups(g)
	if len(d) > 0 {
		t.deviate(stop, "max-keys %d: %d entries sent twice (%s)", max, len(d), clip(d))
	}
	return len(missing)+len(extra)+len(d) == 0
}

func checkVersionsInterleave(t *T) error {
	want, err := t.writeHistory()
	if err != nil {
		return err
	}
	for _, max := range versionPageSizes[:2] {
		got, err := t.walkVersions(max)
		if errors.Is(err, errStopped) {
			continue // recorded; the other page sizes still count
		}
		if err != nil {
			return err
		}
		if !t.sameEntries(max, got, want) {
			continue // the order of entries that are not there is not judged
		}
		if g, w := t.ids(got), t.ids(want); !slices.Equal(g, w) {
			first := 0
			for first < min(len(g), len(w)) && g[first] == w[first] {
				first++
			}
			t.differ("max-keys %d: Version and DeleteMarker entries are not one sequence in key order, newest first (as AWS sends them); first difference at entry %d", max, first+1)
		}
	}
	return nil
}

func checkVersionsLatest(t *T) error {
	want, err := t.writeHistory()
	if err != nil {
		return err
	}
	newest := map[string]string{}
	for _, v := range want {
		if v.Latest {
			newest[v.Key] = v.ID
		}
	}
	for _, max := range versionPageSizes {
		got, err := t.walkVersions(max)
		if errors.Is(err, errStopped) {
			continue // recorded; the other page sizes still count
		}
		if err != nil {
			return err
		}
		// Latest flags are judged only for keys whose entries all came back.
		t.sameEntries(max, got, want)
		listed, wanted := map[string]int{}, map[string]int{}
		for _, v := range got {
			listed[v.Key]++
		}
		for _, v := range want {
			wanted[v.Key]++
		}
		latest := map[string][]string{}
		for _, v := range got {
			if v.Latest {
				latest[v.Key] = append(latest[v.Key], v.ID)
			}
		}
		for _, k := range slices.Sorted(maps.Keys(newest)) {
			switch l := latest[k]; {
			case listed[k] != wanted[k]:
				// reported by sameEntries
			case len(l) == 0:
				t.deviate(silent, "max-keys %d: %s has no entry marked latest", max, quote(t.rel(k)))
			case len(l) > 1:
				t.deviate(silent, "max-keys %d: %s has %d entries marked latest", max, quote(t.rel(k)), len(l))
			case l[0] != newest[k]:
				t.deviate(silent, "max-keys %d: %s marks %s latest, its newest is %s", max, quote(t.rel(k)), l[0], newest[k])
			}
		}
	}
	return nil
}
