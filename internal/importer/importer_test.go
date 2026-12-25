// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"encoding/json"
	"runtime"
	"slices"
	"testing"

	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/source"
)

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

// TestComplete: what c leaves to the import is set, what it says is kept, and
// what no kind can run with is refused.
func TestComplete(t *testing.T) {
	var c Common
	if err := c.Complete(); err != nil || c.Workers != runtime.GOMAXPROCS(0) || c.PartSize != parquetout.DefaultPartSize {
		t.Errorf("%+v, %v", c, err)
	}
	c = Common{Workers: 20, PartSize: 5}
	if err := c.Complete(); err != nil || c.Workers != 20 || c.PartSize != 5 {
		t.Errorf("%+v, %v", c, err)
	}
	for _, c := range []Common{{Workers: -1}, {PartSize: -1}, {Prefix: "logs/\xc3"}} {
		if err := c.Complete(); err == nil {
			t.Errorf("%+v accepted", c)
		}
	}
}

// TestEnvelope: the shared members first, then the report's; a report of
// none, and a run's missing report (nil, or a nil pointer), are the shared
// ones alone; a report that is not an object is refused.
func TestEnvelope(t *testing.T) {
	const shared = `{"report_version":1,"kind":"k","build":{"tool":"swath","version":"v1"},"outcome":{"status":"failed","error":"no","complete":false,"exit_code":1,"resumable":false}`
	e := Envelope{ReportVersion: 1, Kind: "k", Build: inventory.Build{Tool: "swath", Version: "v1"},
		Outcome: inventory.Outcome{Status: inventory.StatusFailed, ExitCode: 1, Error: "no"}}
	for _, c := range []struct {
		name string
		rep  Report
		want string
	}{
		{"members", &memberReport{B: 2, A: 1}, shared + `,"b":2,"a":1}`},
		{"no members", &emptyReport{}, shared + "}"},
		{"nil", nil, shared + "}"},
		{"nil pointer", (*emptyReport)(nil), shared + "}"},
	} {
		e.Report = c.rep
		b, err := json.Marshal(e)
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
