// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// What an expectation was made from.
const (
	fromGenerator = "generator"
	fromManifest  = "manifest"
)

// expectation is what a check holds swath to: every object under the source,
// in unsigned byte order of the key, and what identifies the set. The JSON is
// the report's.
type expectation struct {
	From       string `json:"from"`
	Corpus     string `json:"corpus,omitempty"` // "": a manifest of other objects
	Digest     string `json:"sha256"`
	Objects    int    `json:"objects"`
	WithMD5    int    `json:"with_md5"`    // rows whose content's MD5 is compared
	WithoutMD5 int    `json:"without_md5"` // rows whose is not
	rows       []row
}

func newExpectation(from string, rows []row) expectation {
	e := expectation{From: from, Digest: digest(rows), Objects: len(rows), rows: rows}
	for _, r := range rows {
		if r.md5 == notCompared {
			e.WithoutMD5++
		} else {
			e.WithMD5++
		}
	}
	return e
}

func (e expectation) String() string {
	set := fmt.Sprintf("%d objects, sha256 %s", e.Objects, e.Digest)
	switch {
	case e.From == fromGenerator:
		return "corpus " + e.Corpus + ": " + set
	case e.Corpus != "":
		return "a manifest of corpus " + e.Corpus + ": " + set
	}
	return fmt.Sprintf("a manifest: %s; %d with an MD5 to compare, %d without", set, e.WithMD5, e.WithoutMD5)
}

// digest identifies a set of rows by every key, size and MD5. The key's bytes
// go in as they are, after their count: a quoted form would change with Go's
// Unicode tables.
func digest(rows []row) string {
	h := sha256.New()
	for _, r := range rows {
		fmt.Fprintf(h, "%d:%s %d %s\n", len(r.key), r.key, r.size, r.md5)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// expectation is the corpus on this site, as the generator makes it.
func (s site) expectation() expectation {
	e := newExpectation(fromGenerator, expected(s.objects()))
	e.Corpus = corpusName
	return e
}

// maxManifest is the largest manifest read, in bytes. A check that lists three
// times within 2,000 requests of 1,000 objects sees at most 666,666: this
// leaves each 1,610 bytes, and a line with a key of 1,024 takes about 1,100.
const maxManifest = 1 << 30

// manifest is the expectation that the file at path holds: the lines that
// printKeys prints, in any order. It names the corpus if they are what a fill
// of this site writes.
func (s site) manifest(path string) (expectation, error) {
	fi, err := os.Stat(path) // before it is opened, which waits on a pipe
	if err != nil {
		return expectation{}, err
	}
	if !fi.Mode().IsRegular() {
		return expectation{}, fmt.Errorf("%s: the manifest is not a regular file", path)
	}
	if fi.Size() > maxManifest {
		return expectation{}, fmt.Errorf("%s: the manifest is %d bytes, over the %d that are read", path, fi.Size(), maxManifest)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return expectation{}, err
	}
	rows, err := parseManifest(b, s.at.Prefix)
	if err != nil {
		return expectation{}, fmt.Errorf("%s: %w", path, err)
	}
	e := newExpectation(fromManifest, rows)
	if corpusPrefix(s.at.Prefix) == nil && e.Digest == s.expectation().Digest {
		e.Corpus = corpusName
	}
	return e, nil
}

// parseManifest reads a manifest whose keys all lie under prefix. A key is
// taken as it is or refused, never changed.
func parseManifest(b []byte, prefix string) ([]row, error) {
	var rows []row
	lines := map[string]int{} // by key
	n, total := 0, int64(0)
	for line := range bytes.Lines(b) {
		n++
		r, err := parseRow(line)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", n, err)
		}
		if !strings.HasPrefix(r.key, prefix) {
			return nil, fmt.Errorf("line %d: %q is not under the source's prefix %q", n, r.key, prefix)
		}
		if first, ok := lines[r.key]; ok {
			return nil, fmt.Errorf("line %d: %q is on line %d too", n, r.key, first)
		}
		if r.size > math.MaxInt64-total { // the totals of swath du, and those it is held to, would wrap alike
			return nil, fmt.Errorf("line %d: the sizes up to here add up to more than %d bytes", n, int64(math.MaxInt64))
		}
		total += r.size
		lines[r.key] = n
		rows = append(rows, r)
	}
	if len(rows) == 0 {
		return nil, errors.New("the manifest has no rows")
	}
	slices.SortFunc(rows, func(a, b row) int { return strings.Compare(a.key, b.key) })
	return rows, nil
}

// parseRow reads one line of a manifest. It goes token by token because
// json.Unmarshal takes a field repeated, null or in another case.
func parseRow(line []byte) (row, error) {
	if !utf8.Valid(line) {
		return row{}, errors.New("not valid UTF-8")
	}
	if halfPair(line) {
		return row{}, errors.New(`a \u escape is half of a surrogate pair, which is no character`)
	}
	if !json.Valid(line) || !bytes.HasPrefix(bytes.TrimSpace(line), []byte("{")) {
		return row{}, errors.New("not one JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.UseNumber()
	dec.Token() // the '{'; the line is valid, so no token fails
	var r row
	seen := map[json.Token]bool{}
	for dec.More() {
		name, _ := dec.Token()
		value, _ := dec.Token()
		if seen[name] {
			return row{}, fmt.Errorf("the field %q is repeated", name)
		}
		seen[name] = true
		switch name {
		case "key":
			if r.key, _ = value.(string); r.key == "" {
				return row{}, errors.New("key is not a string, or is empty")
			}
		case "size":
			number, _ := value.(json.Number)
			size, err := strconv.ParseInt(number.String(), 10, 64)
			if err != nil || size < 0 {
				return row{}, errors.New("size is not a whole number of bytes from 0 up")
			}
			r.size = size
		case "md5":
			r.md5, _ = value.(string)
			if !md5Hex.MatchString(r.md5) {
				return row{}, errors.New("md5 is not 32 lowercase hex digits (leave the field out if the MD5 is not known)")
			}
		default:
			return row{}, fmt.Errorf("unknown field %q", name)
		}
	}
	if !seen["key"] || !seen["size"] {
		return row{}, errors.New("a row needs a key and a size")
	}
	return r, nil
}

var (
	md5Hex    = regexp.MustCompile(`^[0-9a-f]{32}$`)
	pair      = regexp.MustCompile(`(?i)\\ud[89ab][0-9a-f]{2}\\ud[c-f][0-9a-f]{2}`)
	surrogate = regexp.MustCompile(`(?i)\\ud[89a-f]`)
)

// halfPair reports whether line escapes half of a surrogate pair alone, which
// encoding/json reads as U+FFFD: another key.
func halfPair(line []byte) bool {
	line = bytes.ReplaceAll(line, []byte(`\\`), []byte("_")) // an escaped backslash begins no escape
	return surrogate.Match(pair.ReplaceAll(line, []byte("_")))
}
