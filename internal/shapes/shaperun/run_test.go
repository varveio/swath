// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package shaperun

import "testing"

// TestMatcher: the text stream comparer takes rows in any write split,
// skips the header, unescapes the key column, and names the first
// mismatch, a missing row or a surplus one.
func TestMatcher(t *testing.T) {
	keys := []string{"a/1", "a/\t2", "b\\c", "ctl\x01", "日本/x"}
	stream := "key\tsize\na/1\t1\na/\\t2\t2\nb\\\\c\t3\nctl\\x01\t4\n日本/x\t5\n"
	for _, cut := range []int{1, 7, len(stream)} {
		m := &matcher{keys: keys}
		for i := 0; i < len(stream); i += cut {
			if _, err := m.Write([]byte(stream[i:min(i+cut, len(stream))])); err != nil {
				t.Fatal(err)
			}
		}
		if ok, why := m.done(); !ok {
			t.Fatalf("cut %d: %s", cut, why)
		}
	}
	for name, c := range map[string]struct {
		keys   []string
		stream string
		want   string
	}{
		"wrong":   {keys, "h\na/1\t1\na/x\t2\n", "row 1 is \"a/x\", want \"a/\\t2\""},
		"missing": {keys[:2], "h\na/1\t1\n", "1 rows, want 2"},
		"surplus": {keys[:1], "h\na/1\t1\na/9\t2\n", "row 1 is \"a/9\" past the last key"},
		"torn":    {keys[:1], "h\na/1\t1", "an unterminated last line of 5 bytes"},
	} {
		m := &matcher{keys: c.keys}
		m.Write([]byte(c.stream))
		if ok, why := m.done(); ok || why != c.want {
			t.Errorf("%s: %v %q, want %q", name, ok, why, c.want)
		}
	}
}
