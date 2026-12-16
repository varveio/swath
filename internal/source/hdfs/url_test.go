// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import "testing"

// TestParseURL: a root names a nameservice and a directory of it, its path
// literal; the canonical root is the importer's source URI.
func TestParseURL(t *testing.T) {
	for _, c := range []struct{ root, ns, prefix, canonical string }{
		{"hdfs://emu", "emu", "", "hdfs://emu"},
		{"hdfs://emu/", "emu", "", "hdfs://emu"},
		{"hdfs://my-ns.1_x:8020/a/b", "my-ns.1_x:8020", "a/b/", "hdfs://my-ns.1_x:8020/a/b/"},
		{"hdfs://emu/a/b/", "emu", "a/b/", "hdfs://emu/a/b/"},
		{"hdfs://emu/pct%41/sp ace/é", "emu", "pct%41/sp ace/é/", "hdfs://emu/pct%41/sp ace/é/"},
		{"hdfs://emu/x/.reserved", "emu", "x/.reserved/", "hdfs://emu/x/.reserved/"},
	} {
		ns, prefix, err := ParseURL(c.root)
		if err != nil || ns != c.ns || prefix != c.prefix || Root(ns, prefix) != c.canonical {
			t.Errorf("ParseURL(%q) = %q, %q, %v; Root %q", c.root, ns, prefix, err, Root(ns, prefix))
		}
	}
	for _, root := range []string{"hdfs://", "hdfs:///a", "hdfs://n s/a", "hdfs://ns@x/a", "HDFS://emu", "webhdfs://emu", "emu/a",
		"hdfs://emu//", "hdfs://emu//a", "hdfs://emu/a//b", "hdfs://emu/a/./b", "hdfs://emu/a/..", "hdfs://emu/d/.snapshot", "hdfs://emu/d/.snapshot/s1",
		"hdfs://emu/.reserved/.inodes/1", "hdfs://emu/\xff"} {
		if ns, prefix, err := ParseURL(root); err == nil {
			t.Errorf("ParseURL(%q) = %q, %q", root, ns, prefix)
		}
	}
}

// TestWithPrefix: a root narrows to the directory of a longer prefix, and
// declines a prefix whose directory it cannot name.
func TestWithPrefix(t *testing.T) {
	for _, c := range []struct{ root, prefix, want string }{
		{"hdfs://emu", "a/b/c*", "hdfs://emu/a/b/"},
		{"hdfs://emu/a", "a/b/", "hdfs://emu/a/b/"},
		{"hdfs://emu/a", "a/bc", "hdfs://emu/a/"},
		{"hdfs://emu", "x", "hdfs://emu"},
		{"hdfs://emu", "a/.snapshot/s", "hdfs://emu"},
		{"hdfs://emu", "a//b/", "hdfs://emu"},
		{"s3://b", "a/", "s3://b"},
	} {
		if got := WithPrefix(c.root, c.prefix); got != c.want {
			t.Errorf("WithPrefix(%q, %q) = %q, want %q", c.root, c.prefix, got, c.want)
		}
	}
}
