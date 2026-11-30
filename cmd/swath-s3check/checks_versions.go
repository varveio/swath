// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"maps"
	"slices"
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
// say (LastModified can tie).
func (t *checkRun) writeHistory() ([]version, error) {
	byKey := map[string][]version{}
	for _, h := range history {
		k := t.key(h.name)
		// A write answered with a server error may still have made a version
		// (AWS documents that a 500 can leave the request done): a retry's
		// success would then leave a version the history has no id for, and
		// a correct listing would show it as extra. The fixture is then not
		// known, and is not judged; the journal sends the cleanup to recover
		// the key.
		var unknown *response
		resp, err := t.patiently(func() (*response, error) {
			var resp *response
			var err error
			if h.del {
				resp, err = t.del(t.vers, k)
			} else {
				resp, err = t.put(t.vers, k, []byte(h.name), nil)
			}
			if err == nil && resp.Status/100 == 5 && !slowedDown(resp) && unknown == nil {
				unknown = resp
			}
			return resp, err
		})
		switch {
		case err != nil:
			return nil, err
		case unknown != nil:
			return nil, fmt.Errorf("writing %q: answered %d %s, which may have made a version the history cannot name", h.name, unknown.Status, errorCode(unknown.Body))
		}
		id := resp.Header.Get("X-Amz-Version-Id")
		if !h.del && refuses(resp) {
			why := fmt.Sprintf("%s: %d %s", quoteKey(h.name), resp.Status, errorCode(resp.Body))
			t.res.Refused = append(t.res.Refused, why)
			if !holdsControl(h.name) { // a store may refuse control characters (B2)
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
func (t *checkRun) walkVersions(max int) ([]version, error) {
	q := versionsQuery{Prefix: t.prefix, MaxKeys: max}
	var got []version
	seen := map[[2]string]bool{}
	for range pageLimit {
		p, err := t.listVersions(q)
		if err != nil {
			return got, err
		}
		got = append(got, p.Entries...)
		if !p.Truncated {
			return got, nil
		}
		next := [2]string{p.NextKeyMarker, p.NextVersionID}
		if next[0] == "" || seen[next] {
			t.breaks(&ruleVersionsPaged, stop, "max-keys %d: a truncated page with markers %q (empty or repeated)", max, next)
			return got, errStopped
		}
		seen[next] = true
		q.KeyMarker, q.VersionIDMarker = next[0], next[1]
	}
	t.breaks(&ruleVersionsPaged, stop, "max-keys %d: the listing did not end within %d pages", max, pageLimit)
	return got, errStopped
}

// versionWalks walks the check's prefix at each page size and hands each
// walk that reached the end of the listing to judge, with the exchanges
// of its pages. A walk that stopped early has its finding recorded and is
// not judged; the other page sizes still are.
func (t *checkRun) versionWalks(sizes []int, judge func(max int, got []version, ev []int)) error {
	for _, max := range sizes {
		mark := t.mark()
		got, err := t.walkVersions(max)
		switch {
		case errors.Is(err, errStopped):
		case err != nil:
			return err
		default:
			judge(max, got, t.since(mark))
		}
	}
	return nil
}

// ids is each entry as "key version-id", and "(marker)" for a delete
// marker, for comparing walks: an entry listed as the other kind is not
// the same entry.
func (t *checkRun) ids(vs []version) []string {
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

func checkVersionsOrder(t *checkRun) error {
	want, err := t.writeHistory()
	if err != nil {
		return err
	}
	return t.versionWalks(versionPageSizes, func(max int, got []version, ev []int) {
		whole := t.sameEntries(max, got, want, ev)
		for _, marker := range []bool{false, true} {
			name := map[bool]string{false: "versions", true: "delete markers"}[marker]
			if gk, wk := t.ids(kind(got, marker)), t.ids(kind(want, marker)); whole && !slices.Equal(gk, wk) {
				t.find(finding{Severity: stop, Text: fmt.Sprintf("max-keys %d: the %s are not in key order, newest first: %s", max, name, clip(gk)),
					Exchanges: ev, Expected: wk, Actual: gk}, nil)
			}
		}
	})
}

// sameEntries reports the entries of want that got lacks (silent), those
// it has beyond want (silent) and those it sends twice (stop), shown by
// the exchanges ev, and whether got holds exactly want's entries: only
// then are their order and latest flags judged.
func (t *checkRun) sameEntries(max int, got, want []version, ev []int) bool {
	gs, ws := t.ids(got), t.ids(want)
	missing, extra, twice := compare(gs, ws)
	for _, c := range []struct {
		sev     severity
		entries []string
		what    string
	}{{silent, missing, "missing"}, {silent, extra, "extra"}, {stop, twice, "sent twice"}} {
		if len(c.entries) > 0 {
			t.find(finding{Severity: c.sev, Text: fmt.Sprintf("max-keys %d: %d entries %s (%s)", max, len(c.entries), c.what, clip(c.entries)),
				Exchanges: ev, Expected: ws, Actual: gs}, &ruleVersionsListed)
		}
	}
	return len(missing)+len(extra)+len(twice) == 0
}

func checkVersionsInterleave(t *checkRun) error {
	want, err := t.writeHistory()
	if err != nil {
		return err
	}
	return t.versionWalks(versionPageSizes[:2], func(max int, got []version, ev []int) {
		if !t.sameEntries(max, got, want, ev) {
			return // the order of entries that are not there is not judged
		}
		if g, w := t.ids(got), t.ids(want); !slices.Equal(g, w) {
			first := 0
			for first < min(len(g), len(w)) && g[first] == w[first] {
				first++
			}
			t.find(finding{Severity: difference, Text: fmt.Sprintf("max-keys %d: Version and DeleteMarker entries are not one sequence in key order, newest first (as AWS sends them); first difference at entry %d", max, first+1),
				Exchanges: ev, Expected: w, Actual: g}, nil)
		}
	})
}

func checkVersionsLatest(t *checkRun) error {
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
	return t.versionWalks(versionPageSizes, func(max int, got []version, ev []int) {
		// Latest flags are judged only for keys whose entries all came back.
		t.sameEntries(max, got, want, ev)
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
				t.findOn(ev, silent, "max-keys %d: %s has no entry marked latest", max, quote(t.rel(k)))
			case len(l) > 1:
				t.findOn(ev, silent, "max-keys %d: %s has %d entries marked latest", max, quote(t.rel(k)), len(l))
			case l[0] != newest[k]:
				t.findOn(ev, silent, "max-keys %d: %s marks %s latest, its newest is %s", max, quote(t.rel(k)), l[0], newest[k])
			}
		}
	})
}
