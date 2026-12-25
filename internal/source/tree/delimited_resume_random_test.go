// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package tree

// A randomized check of Delimited.Restart: random key
// sets rich in delimiter edge cases, store pages in a shuffled order and of
// random size, every cut K (and keys never emitted), and a bucket changed
// between the runs.

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
)

// shuffleLister is a byte-exact delimiter listing whose folder entries
// come in a per-folder shuffled order, size a page.
type shuffleLister struct {
	keys     []string
	size     int
	seed     uint64
	prefixes []string
}

func (m *shuffleLister) ListFolder(_ context.Context, prefix, token string) (*FolderPage[int64], error) {
	if token == "" {
		m.prefixes = append(m.prefixes, prefix)
	}
	type ent struct {
		k      string
		folder bool
	}
	var names []ent
	seen := map[string]bool{}
	for _, k := range m.keys {
		rest, ok := strings.CutPrefix(k, prefix)
		if !ok {
			continue
		}
		e := ent{k: k}
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			e = ent{k: prefix + rest[:i+1], folder: true}
		}
		id := e.k
		if e.folder {
			id += "\x00F"
		}
		if !seen[id] {
			seen[id] = true
			names = append(names, e)
		}
	}
	h := fnv.New64a()
	h.Write([]byte(prefix))
	r := rand.New(rand.NewPCG(m.seed, h.Sum64()))
	r.Shuffle(len(names), func(i, j int) { names[i], names[j] = names[j], names[i] })
	at := 0
	if token != "" {
		at, _ = strconv.Atoi(strings.TrimPrefix(token, prefix+"#"))
	}
	end := min(len(names), at+m.size)
	p := &FolderPage[int64]{}
	for _, n := range names[at:end] {
		if n.folder {
			p.Folders = append(p.Folders, n.k)
		} else {
			p.Objects = append(p.Objects, schema.Row[int64]{Key: n.k, Data: int64(len(n.k))})
		}
	}
	if end < len(names) {
		p.Truncated, p.Token = true, prefix+"#"+strconv.Itoa(end)
	}
	return p, nil
}

var advSegs = []string{"", "", "a", "a", "a-", "a.", "a0", "b", "ab", "é", "e\u0301", "\x7f", "日", "\U0010FFFF", " ", "~"}

func advKeys(r *rand.Rand) []string {
	n := 1 + r.IntN(40)
	set := map[string]bool{}
	for range n {
		depth := 1 + r.IntN(4)
		segs := make([]string, depth)
		for i := range segs {
			segs[i] = advSegs[r.IntN(len(advSegs))]
		}
		k := strings.Join(segs, "/")
		if r.IntN(4) == 0 {
			k += "/" // a marker
		}
		if k == "" {
			k = "a"
		}
		set[k] = true
		// Seed the pathological neighbors of folders: "x" and "x/" and
		// siblings that sort between a prefix and its children.
		if i := strings.LastIndexByte(k, '/'); i >= 0 && r.IntN(3) == 0 {
			d := k[:i]
			for _, s := range []string{"", "/", "-", ".", "0"} {
				if d+s != "" && r.IntN(2) == 0 {
					set[d+s] = true
				}
			}
		}
	}
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func advWalk(keys []string, sel string, size int, seed uint64, restart bool, after string) ([]string, []string, error) {
	l := &shuffleLister{keys: keys, size: size, seed: seed}
	d := NewDelimited[int64](l, DelimitedOptions[int64]{Select: sel})
	if restart {
		if err := d.Restart(after); err != nil {
			return nil, nil, err
		}
	}
	w := NewWalker(d.Root(), d, Options[int64]{})
	var out []string
	var walk func(r Range[struct{}, struct{}]) error
	walk = func(r Range[struct{}, struct{}]) error {
		var items []any
		if err := w.Expand(context.Background(), r, &recorder[struct{}, struct{}, int64]{items: &items}); err != nil {
			return err
		}
		for _, it := range items {
			switch v := it.(type) {
			case string:
				out = append(out, v)
			case Range[struct{}, struct{}]:
				if err := walk(v); err != nil {
					return err
				}
			}
		}
		return nil
	}
	err := walk(w.Root())
	return out, l.prefixes, err
}

// refusedScope: a walk stopped for a folder that could hold keys of its
// scope under another spelling, not for another protocol violation.
func refusedScope(err error) bool {
	return errors.Is(err, source.ErrProtocol) && strings.Contains(err.Error(), "outside the scope")
}

func after(keys []string, k string) []string {
	var out []string
	for _, x := range keys {
		if x > k {
			out = append(out, x)
		}
	}
	return out
}

// TestDelimitedRestartRandom: for random key sets and scopes, every
// cut K of the full walk (and keys near K that were never emitted):
// emitted-up-to-K + restarted == full, exactly; no folder wholly before
// K is listed.
func TestDelimitedRestartRandom(t *testing.T) {
	iters := 150
	if testing.Short() {
		iters = 40
	}
	r := rand.New(rand.NewPCG(1, 2))
	cases := 0
	for it := range iters {
		keys := advKeys(r)
		sels := []string{""}
		for range 2 {
			k := keys[r.IntN(len(keys))]
			sels = append(sels, k[:r.IntN(len(k)+1)])
		}
		for _, sel := range sels {
			size := 1 + r.IntN(4)
			if r.IntN(5) == 0 {
				size = 1000
			}
			seed := uint64(it)
			var scope []string
			for _, k := range keys {
				if strings.HasPrefix(k, sel) {
					scope = append(scope, k)
				}
			}
			full, _, err := advWalk(keys, sel, size, seed, false, "")
			if err != nil {
				// A partial scope refused for a normalized sibling: a
				// restart must refuse too, never list.
				got, asked, rerr := advWalk(keys, sel, size, seed, true, scope[0])
				if start := sel[:strings.LastIndexByte(sel, '/')+1]; !refusedScope(err) || !refusedScope(rerr) || len(got) != 0 || !slices.Equal(asked, []string{start}) {
					t.Fatalf("keys %q sel %+q: full walk: %v; restarted after %+q: %v, emitted %q, listed %+q", keys, sel, err, scope[0], rerr, got, asked)
				}
				continue
			}
			if !slices.Equal(full, scope) {
				t.Fatalf("keys %q sel %+q size %d: full walk %q, want %q", keys, sel, size, full, scope)
			}
			cuts := map[string]bool{}
			for _, k := range full {
				cuts[k] = true
				cuts[k+"\x00"] = true
				cuts[k+"/"] = true
				if s := k[:len(k)-1]; strings.HasPrefix(s, sel) {
					cuts[s] = true
				}
			}
			for k := range cuts {
				if !strings.HasPrefix(k, sel) {
					continue
				}
				for _, rs := range []uint64{seed, seed + 7777} { // the store's order differs on the resume
					got, asked, err := advWalk(keys, sel, size, rs, true, k)
					what := fmt.Sprintf("keys %q sel %+q size %d K %+q", keys, sel, size, k)
					if err != nil {
						t.Fatalf("%s: %v", what, err)
					}
					want := after(full, k)
					if !slices.Equal(got, want) {
						t.Fatalf("%s:\n got %q\nwant %q", what, got, want)
					}
					// prefix delivered + resumed == full
					var pre []string
					for _, x := range full {
						if x <= k {
							pre = append(pre, x)
						}
					}
					if all := append(pre, got...); !slices.Equal(all, full) {
						t.Fatalf("%s: prefix+resume != full", what)
					}
					for _, p := range asked {
						if !strings.HasPrefix(k, p) && p < k && !checked(k, p) {
							t.Fatalf("%s: listed %+q wholly before K", what, p)
						}
					}
					cases++
				}
			}
		}
	}
	t.Logf("%d restarts checked", cases)
}

// TestDelimitedRestartRandomChanged: the bucket changes between the
// runs (keys added and removed, a folder turned into an object and back):
// the restart neither fails nor loops, and emits exactly the current keys
// of the scope after K, in order.
func TestDelimitedRestartRandomChanged(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for it := range 2000 {
		before := advKeys(r)
		now := advKeys(r)
		now = append(now, before[:r.IntN(len(before))]...)
		slices.Sort(now)
		now = slices.Compact(now)
		k := before[r.IntN(len(before))]
		got, _, err := advWalk(now, "", 1+r.IntN(3), uint64(it), true, k)
		if err != nil {
			t.Fatalf("before %q now %q K %+q: %v", before, now, k, err)
		}
		if want := after(now, k); !slices.Equal(got, want) {
			t.Fatalf("before %q now %q K %+q:\n got %q\nwant %q", before, now, k, got, want)
		}
	}
}
