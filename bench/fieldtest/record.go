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
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// recordVersion is the fill record's format.
const recordVersion = 1

// standard is the only storage class of the corpus.
const standard = "STANDARD"

// row is one object as a listing shows it.
type row struct {
	key      string
	size     int64
	etag     string
	class    string
	modified time.Time
}

// recordHeader is the first line of a fill record: which corpus was written,
// on which kind of store and under which prefix. It does not say where: it
// names no bucket, endpoint, region or account.
type recordHeader struct {
	Version  int       `json:"fieldtest_record"`
	Store    string    `json:"store"`
	Prefix   string    `json:"prefix"`
	Digest   string    `json:"corpus_sha256"`
	Class    string    `json:"storage_class"`
	FilledAt time.Time `json:"filled_at"`
	Requests int64     `json:"requests"`
	Accepted int       `json:"accepted"`
	Refused  int       `json:"refused"`
}

func (s site) header() recordHeader {
	return recordHeader{Version: recordVersion, Store: s.kind, Prefix: s.prefix, Digest: s.digest(), Class: standard}
}

// writeRecord writes a fill record: JSON lines, the header and then an array
// [key, size, etag, modified] for each accepted object, in key order. The
// time is cut to the microsecond, as swath's schema holds it. The file
// appears whole or not at all.
func writeRecord(path string, h recordHeader, rows []row) error {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(h); err != nil {
		return err
	}
	for _, r := range rows {
		if err := enc.Encode([]any{r.key, r.size, r.etag, micros(r.modified)}); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b.Bytes(), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// micros is t in UTC, cut to the microsecond: the precision of swath's
// schema, and so of every comparison with what it lists.
func micros(t time.Time) time.Time { return t.UTC().Truncate(time.Microsecond) }

// writable fails if a file could not be made at path, which does not exist:
// a fill finds that out before it writes a bucket, not after. It leaves path's
// directory behind.
func writable(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	f.Close()
	return os.Remove(f.Name())
}

// readRecord reads the fill record at path and holds it to s and to the
// corpus as this build makes it: a record of another kind of store, another
// prefix or another corpus is refused. It returns the rows a listing must show and
// the file's SHA-256.
func readRecord(path string, s site) ([]row, string, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, "", fmt.Errorf("no fill record at %s: a fill that finishes writes it", path)
	}
	if err != nil {
		return nil, "", err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	var h recordHeader
	if err := dec.Decode(&h); err != nil {
		return nil, "", fmt.Errorf("fill record %s: %w", path, err)
	}
	want := s.header()
	for _, f := range []struct{ name, got, want string }{
		{"format", fmt.Sprint(h.Version), fmt.Sprint(want.Version)}, {"kind of store", h.Store, want.Store},
		{"prefix", h.Prefix, want.Prefix}, {"storage class", h.Class, want.Class}, {"corpus", h.Digest, want.Digest},
	} {
		if f.got != f.want {
			return nil, "", fmt.Errorf("fill record %s is stale: its %s is %q, and this check has %q", path, f.name, f.got, f.want)
		}
	}
	accept, _ := s.objects()
	var rows []row
	for {
		var r row
		err := dec.Decode(&[]any{&r.key, &r.size, &r.etag, &r.modified})
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, "", fmt.Errorf("fill record %s: object %d: %w", path, len(rows)+1, err)
		}
		if i := len(rows); i >= len(accept) || accept[i].key != r.key || accept[i].size != r.size || r.etag == "" || r.modified.IsZero() {
			return nil, "", fmt.Errorf("fill record %s: object %d (%q, %d bytes) is not the corpus's", path, len(rows)+1, r.key, r.size)
		}
		r.class = h.Class
		rows = append(rows, r)
	}
	if len(rows) != len(accept) || h.Accepted != len(accept) {
		return nil, "", fmt.Errorf("fill record %s holds %d objects and says %d; the corpus has %d", path, len(rows), h.Accepted, len(accept))
	}
	sum := sha256.Sum256(b)
	return rows, hex.EncodeToString(sum[:]), nil
}
