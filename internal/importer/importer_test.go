// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/varveio/swath/internal/source"
)

// TestOverlapping: runs sorted by first key group where one starts at or
// before the furthest last key before it (touching included, a long run
// holding later ones in its group); a run alone is no group.
func TestOverlapping(t *testing.T) {
	type span struct{ lo, hi string }
	for _, c := range []struct {
		runs []span
		want [][]int
	}{
		{nil, nil},
		{[]span{{"a", "b"}, {"c", "d"}}, nil},
		{[]span{{"a", "c"}, {"c", "d"}}, [][]int{{0, 1}}},                              // touching: they share c
		{[]span{{"a", "z"}, {"b", "c"}, {"d", "e"}, {"zz", "zz"}}, [][]int{{0, 1, 2}}}, // a's z holds the group open
		{[]span{{"a", "b"}, {"a", "c"}, {"d", "e"}, {"e", "f"}}, [][]int{{0, 1}, {2, 3}}},
	} {
		got := Overlapping(c.runs, func(s span) (string, string) { return s.lo, s.hi })
		if fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Errorf("%v: %v, want %v", c.runs, got, c.want)
		}
	}
}

// TestSeedSplitters: n-1 splitters at about equal rows of the cuts, none
// repeated and none at the prior dataset's last key.
func TestSeedSplitters(t *testing.T) {
	cuts := []source.Cut{{Key: "b", Rows: 10}, {Key: "d", Rows: 10}, {Key: "f", Rows: 10}, {Key: "h", Rows: 10}}
	if got := SeedSplitters(cuts, 4); !slices.Equal(got, []string{"b", "d", "f"}) {
		t.Fatalf("4 buckets: %q", got)
	}
	if got := SeedSplitters(cuts, 2); !slices.Equal(got, []string{"d"}) {
		t.Fatalf("2 buckets: %q", got)
	}
	// More buckets than cuts: a cut splits once, the last cut never.
	if got := SeedSplitters(cuts, 16); !slices.Equal(got, []string{"b", "d", "f"}) {
		t.Fatalf("16 buckets: %q", got)
	}
	// Cuts of no rows (an empty dataset) split nothing.
	if got := SeedSplitters([]source.Cut{{Key: "b"}, {Key: "d"}}, 4); got != nil {
		t.Fatalf("no rows: %q", got)
	}
}

// memberReport is a report of two members, in their order.
type memberReport struct {
	B int `json:"b"`
	A int `json:"a"`
}

func (*memberReport) Summary() Summary { return Summary{} }

// emptyReport is a report of no members.
type emptyReport struct{}

func (*emptyReport) Summary() Summary { return Summary{} }

// TestEnvelope: the kind first, then the report's members; a report of
// none, and a run's missing report (nil, or a nil pointer), are the kind
// alone; a report that is not an object is refused.
func TestEnvelope(t *testing.T) {
	for _, c := range []struct {
		name string
		rep  Report
		want string
	}{
		{"members", &memberReport{B: 2, A: 1}, `{"kind":"k","b":2,"a":1}`},
		{"no members", &emptyReport{}, `{"kind":"k"}`},
		{"nil", nil, `{"kind":"k"}`},
		{"nil pointer", (*emptyReport)(nil), `{"kind":"k"}`},
	} {
		b, err := json.Marshal(Envelope{Kind: "k", Report: c.rep})
		if err != nil || string(b) != c.want {
			t.Errorf("%s: %s (%v), want %s", c.name, b, err, c.want)
		}
	}
	if b, err := json.Marshal(Envelope{Kind: "k", Report: notObject{}}); err == nil {
		t.Errorf("a report that is no object: %s", b)
	}
}

// notObject is a report that encodes as an array.
type notObject []int

func (notObject) Summary() Summary { return Summary{} }
