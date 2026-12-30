// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/varveio/swath/internal/plains3"
	"github.com/varveio/swath/internal/shapes"
)

// maxKey is S3's key limit in bytes, the corpus's prefix included.
const maxKey = 1024

// A suite is a disjoint part of the corpus: the keys under
// PREFIX/NAME/. A store takes a suite whole, refuses it whole or does
// without it, so keys that some stores treat apart have a suite of their own.
type suite struct {
	name string
	what string
	// keys returns the suite's keys under prefix (PREFIX/NAME/), in any
	// order, each at most maxKey bytes.
	keys func(prefix string) []string
}

// suites is the corpus. A change here, or to a shape it names, is a new
// corpus: every bucket filled before needs a new fill (TestCorpusPinned).
var suites = []suite{
	{"core", "portable keys: pagination, folders, hashes, multi-byte names, '%', near-equal siblings", coreKeys},
	{"cases/markers", "folder-marker objects ('x/') beside their folders' keys", func(p string) []string {
		out := []string{p}
		for i := range 5 {
			d := fmt.Sprintf("%sm%d/", p, i)
			out = append(out, d, d+"a", d+"sub/", d+"sub/b")
		}
		return out
	}},
	{"cases/parents", "an object whose name is also a folder's, and names that sort between the two", func(p string) []string {
		return []string{p + "a", p + "a!", p + "a-b/c", p + "a/b", p + "a/b/c", p + "a0"}
	}},
	{"cases/unicode-order", "U+E000 to U+FFFD beside U+10000 and up: byte order is not UTF-16 order", func(p string) []string {
		var out []string
		for _, lead := range []rune{0xD7FF, 0xE000, 0xF8FF, 0xFFFD, 0x10000, 0x1F600, 0x10FFFD} {
			out = append(out, p+string(lead)+"-x", p+string(lead)+"/y", p+"d/"+string(lead))
		}
		return out
	}},
	{"cases/controls", "C0 control characters and DEL, line breaks included", func(p string) []string {
		var out []string
		for c := rune(1); c <= 0x7F; c++ {
			if c < 0x20 || c == 0x7F {
				out = append(out, fmt.Sprintf("%sc%sx", p, string(c)))
			}
		}
		return append(out, p+"two\n\nbreaks", p+"crlf\r\n")
	}},
	{"cases/empty-segments", "empty path segments ('//')", func(p string) []string {
		return []string{p + "/lead", p + "a//b", p + "a///c", p + "trail//"}
	}},
	{"cases/dot-segments", "'.' and '..' as path segments", func(p string) []string {
		return []string{p + "./a", p + "a/../b", p + "a/./b", p + "..", p + "a/.."}
	}},
	{"cases/max-length", "keys of 1,023 and 1,024 bytes in many segments", func(p string) []string {
		return longKeys(p + strings.Repeat("deep-segment-of-32-bytes-in-all/", maxKey/32))
	}},
	{"cases/long-segments", "keys of 1,023 and 1,024 bytes whose last segment is most of them", func(p string) []string {
		return longKeys(p + "flat-" + strings.Repeat("x", maxKey))
	}},
}

// longKeys cuts s to keys of 1,023 and 1,024 bytes, three of each that
// differ in their last byte.
func longKeys(s string) []string {
	var out []string
	for _, n := range []int{maxKey - 2, maxKey - 1} {
		for _, last := range []string{"0", "1", "z"} {
			out = append(out, s[:n]+last)
		}
	}
	return out
}

// coreKeys is the portable suite: small instances of the shapes
// (internal/shapes) that every store accepts, each under its own folder.
// The counter alone fills more than one page of 1,000.
func coreKeys(prefix string) []string {
	var out []string
	for _, c := range []struct {
		shape string
		scale int
	}{
		{"counter", 1200}, {"baseline", 400}, {"hash_under_folders", 300}, {"sparse_then_dense", 300},
		{"trailing_variants", 300}, {"percent_keys", 200}, {"highbytes", 200}, {"onekey_folders", 200}, {"chain50", 50},
	} {
		s, ok := shapes.Lookup(c.shape)
		if !ok {
			panic("fieldtest: no shape " + c.shape)
		}
		for _, k := range s.Keys(c.scale) {
			out = append(out, prefix+c.shape+"/"+k)
		}
	}
	return out
}

// object is one object of the corpus: what fill writes, and what a listing
// must then show of it.
type object struct {
	key       string
	size      int64
	multipart bool
	suite     string
}

// corpusObject derives an object from its key alone: about one in ten is empty (a
// folder marker always), the rest 1 byte to 4 KiB, and about one in 250 is
// written as a one-part multipart upload, if an upload can carry its key.
func corpusObject(suite, key string) object {
	h := sha256.Sum256([]byte(key))
	n, m := binary.BigEndian.Uint32(h[:4]), binary.BigEndian.Uint32(h[4:8])
	o := object{key: key, suite: suite}
	if n%10 != 0 && !strings.HasSuffix(key, "/") {
		o.size, o.multipart = int64(1+n/10%4096), m%250 == 0 && xmlCarries(key)
	}
	return o
}

// xmlCarries reports whether an XML 1.0 document can hold key. S3 answers the
// start and the end of a multipart upload with the key in XML, and offers no
// encoding for it there as a listing does (encoding-type=url): AWS sends a
// control character as it is, and the answer cannot be parsed.
func xmlCarries(key string) bool {
	for _, r := range key {
		switch {
		case r == '\t', r == '\n', r == '\r':
		case r < 0x20, r == utf8.RuneError, r == 0xFFFE, r == 0xFFFF:
			return false
		}
	}
	return true
}

// write is the object as the writer takes it: its key's digest, repeated.
func (o object) write() plains3.Object {
	h := sha256.Sum256([]byte(o.key))
	return plains3.Object{Key: o.key, Body: bytes.Repeat(h[:], int(o.size)/len(h)+1)[:o.size], Multipart: o.multipart}
}

// corpus is every object under prefix, which ends in '/', in unsigned byte order of the key.
func corpus(prefix string) []object {
	var out []object
	for _, s := range suites {
		for _, k := range s.keys(prefix + s.name + "/") {
			if len(k) > maxKey {
				panic(fmt.Sprintf("fieldtest: %s makes a key of %d bytes", s.name, len(k)))
			}
			out = append(out, corpusObject(s.name, k))
		}
	}
	slices.SortFunc(out, func(a, b object) int { return strings.Compare(a.key, b.key) })
	for i := 1; i < len(out); i++ {
		if out[i].key == out[i-1].key {
			panic(fmt.Sprintf("fieldtest: the corpus repeats %q", out[i].key))
		}
	}
	return out
}
