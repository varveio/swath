// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimagetest

import (
	"fmt"
	"iter"
	"slices"
	"time"
)

// Warehouse yields about n keys of a Hive warehouse in ascending byte order,
// each computed as it is yielded (the same keys for the same n):
//
//	warehouse/DB.db/TABLE/dt=YYYY-MM-DD/hour=HH/part-NNNNN-XXXXXXXX.snappy.parquet
//
// Six databases hold 16 tables each, sized by Zipf (the largest holds about
// a fifth of the keys). The large ones and about half the rest are
// partitioned by day and hour, the others by day only, over a month to two
// years ending 2026-11-30 (further back for a large table); a partition holds
// between an eighth and eight times its table's mean, and a _SUCCESS
// marker. Two unpartitioned tables, events.db/staging and logs.db/raw, hold
// 2 % of the keys each in one flat directory.
func Warehouse(n int) iter.Seq[string] {
	tables := warehouseLayout(n)
	return func(yield func(string) bool) {
		for _, t := range tables {
			if !t.keys(yield) {
				return
			}
		}
	}
}

var (
	warehouseDBs   = []string{"analytics", "events", "finance", "logs", "ml", "sales"}
	warehouseNames = []string{"accounts", "clicks", "devices", "events", "features", "impressions", "invoices",
		"orders", "payments", "predictions", "profiles", "requests", "sessions", "signups", "transactions", "users"}
	warehouseFlat = map[string]string{"events": "staging", "logs": "raw"}
	warehouseEnd  = time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)
)

// whTable is one warehouse table.
type whTable struct {
	dir    string // ending in '/'
	files  int    // the table's share of n
	flat   bool
	hourly bool
	days   int
	seed   uint64
}

func warehouseLayout(n int) []whTable {
	// minMean and maxMean bound a table's mean files per partition: a
	// small table is daily and covers fewer days, a large one hourly and
	// goes back further, so that part numbers keep five digits.
	const flatShare, minMean, maxMean = 0.02, 20, 1000
	var tables []whTable
	var weights []float64
	sum, g := 0.0, 0
	for _, db := range warehouseDBs {
		names := slices.Clone(warehouseNames)
		if f, ok := warehouseFlat[db]; ok {
			names = append(names, f)
			slices.Sort(names)
		}
		for _, name := range names {
			t := whTable{dir: "warehouse/" + db + ".db/" + name + "/", seed: mix(uint64(len(tables)) + 1)}
			w := 0.0
			if name == warehouseFlat[db] {
				t.flat = true
				t.files = max(1, int(float64(n)*flatShare))
			} else {
				w = 1 / float64(g*37%(len(warehouseDBs)*len(warehouseNames))+1)
				sum += w
				g++
			}
			weights = append(weights, w)
			tables = append(tables, t)
		}
	}
	rest := float64(n) * (1 - flatShare*float64(len(warehouseFlat)))
	for i := range tables {
		t := &tables[i]
		if t.flat {
			continue
		}
		t.files = max(1, int(rest*weights[i]/sum))
		t.days = 30 + int(t.seed>>1%700)
		t.hourly = (t.seed&1 == 1 || t.files > maxMean*t.days) && t.files >= minMean*24*t.days
		t.days = max(1, min(max(t.days, t.files/(t.hours()*maxMean)), t.files/minMean))
	}
	return tables
}

func (t *whTable) hours() int {
	if t.hourly {
		return 24
	}
	return 1
}

// keys yields the table's keys.
func (t *whTable) keys(yield func(string) bool) bool {
	if t.flat {
		for i := range t.files {
			if !yield(fmt.Sprintf("%spart-%07d.json.gz", t.dir, i)) {
				return false
			}
		}
		return true
	}
	hours := t.hours()
	// A partition holds its _SUCCESS marker and mean*2^e files, e in
	// -3..3; the mean of 2^e is 15.875/7.
	mean := max(0, float64(t.files)/float64(t.days*hours)-1) * 7 / 15.875
	start := warehouseEnd.AddDate(0, 0, 1-t.days)
	for d := range t.days {
		dt := t.dir + "dt=" + start.AddDate(0, 0, d).Format(time.DateOnly) + "/"
		for h := range hours {
			p := dt
			if t.hourly {
				p += fmt.Sprintf("hour=%02d/", h)
			}
			x := mix(t.seed ^ uint64(d*24+h))
			files := max(1, int(mean*float64(uint64(1)<<(x%7))/8+0.5))
			if !yield(p + "_SUCCESS") {
				return false
			}
			for i := range files {
				if !yield(fmt.Sprintf("%spart-%05d-%08x.snappy.parquet", p, i, uint32(x>>32))) {
					return false
				}
			}
		}
	}
	return true
}
