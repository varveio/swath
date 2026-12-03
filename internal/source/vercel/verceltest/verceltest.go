// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package verceltest fakes Vercel Blob's folded list API for tests (test
// support; nothing in the tool imports it): Fake, an http.RoundTripper
// that answers a store's folded listings from a set of blobs a test sets
// and changes.
package verceltest

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The fake's store and the read-write token it accepts.
const (
	Store = "store_Test123"
	Token = "vercel_blob_rw_Test123_fixture-secret"
)

// Blob is what the store holds at a pathname.
type Blob struct {
	Size       int64
	UploadedAt time.Time
	ETag       string
}

// Fake answers GET folded listings, as the client sends them, of its
// blobs: a level's blobs and its folders (each name up to the first "/"
// after the prefix), Arrange's order, at most limit entries per answer.
// A cursor is the offset of its answer's first entry, bound to the prefix
// and the limit it was issued for: a cursor sent with another of either
// fails the request. Each answer reads the blobs as they are then.
type Fake struct {
	mu      sync.Mutex
	blobs   map[string]Blob
	arrange func([]string)
	sent    []string
	answer  func(*http.Request) (*http.Response, error)
}

// New is a fake of blobs, listed in reverse byte order: an order a client
// must not rely on.
func New(blobs map[string]Blob) *Fake {
	return &Fake{blobs: blobs, arrange: slices.Reverse[[]string]}
}

// Arrange sets the order a level's names are listed in: arrange orders
// them, sorted in byte order when it is called.
func (f *Fake) Arrange(arrange func([]string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.arrange = arrange
}

// Set replaces the store's blobs.
func (f *Fake) Set(blobs map[string]Blob) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blobs = blobs
}

// Answer makes answer answer each request in the fake's place while it
// returns a response or an error; nil, nil leaves the request to the fake.
func (f *Fake) Answer(answer func(*http.Request) (*http.Response, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answer = answer
}

// Sent is the prefixes of the requests answered so far, in order.
func (f *Fake) Sent() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.sent)
}

// Client is an HTTP client whose every request the fake answers.
func (f *Fake) Client() *http.Client { return &http.Client{Transport: f} }

// RoundTrip answers one request (http.RoundTripper).
func (f *Fake) RoundTrip(r *http.Request) (*http.Response, error) {
	f.mu.Lock()
	answer := f.answer
	f.mu.Unlock()
	if answer != nil {
		if resp, err := answer(r); resp != nil || err != nil {
			return resp, err
		}
	}

	q := r.URL.Query()
	limit, err := strconv.Atoi(q.Get("limit"))
	switch {
	case r.Method != http.MethodGet || q.Get("mode") != "folded" || r.Header.Get("Authorization") != "Bearer "+Token:
		return nil, fmt.Errorf("verceltest: not a folded listing request with the store's token")
	case err != nil || limit < 1 || limit > 1000:
		return nil, fmt.Errorf("verceltest: limit %q", q.Get("limit"))
	}
	prefix := q.Get("prefix")

	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = append(f.sent, prefix)
	page, err := f.page(prefix, q.Get("cursor"), limit)
	if err != nil {
		return nil, err
	}
	return Response(page)
}

// page is the answer at cursor of the level of prefix.
func (f *Fake) page(prefix, cursor string, limit int) (Page, error) {
	folders := map[string]bool{}
	var names []string
	for key := range f.blobs {
		rel, ok := strings.CutPrefix(key, prefix)
		if !ok {
			continue
		}
		if slash := strings.IndexByte(rel, '/'); slash >= 0 {
			folders[prefix+rel[:slash+1]] = true
			continue
		}
		names = append(names, key)
	}
	for folder := range folders {
		names = append(names, folder)
	}
	slices.Sort(names)
	f.arrange(names)

	offset := 0
	if cursor != "" {
		at, bound, ok := strings.Cut(cursor, ":")
		n, err := strconv.Atoi(at)
		if !ok || err != nil || n <= 0 || bound != binding(prefix, limit) {
			return Page{}, fmt.Errorf("verceltest: a cursor sent with another prefix or limit than its own, or never issued: %q", cursor)
		}
		offset = min(n, len(names))
	}
	end := min(offset+limit, len(names))
	page := Page{Blobs: []WireBlob{}, Folders: []string{}, HasMore: end < len(names)}
	if page.HasMore {
		page.Cursor = strconv.Itoa(end) + ":" + binding(prefix, limit)
	}
	for _, name := range names[offset:end] {
		if folders[name] {
			page.Folders = append(page.Folders, name)
			continue
		}
		b := f.blobs[name]
		page.Blobs = append(page.Blobs, WireBlob{name, b.Size, b.UploadedAt.Format(time.RFC3339Nano), b.ETag})
	}
	return page, nil
}

func binding(prefix string, limit int) string {
	return strconv.Itoa(limit) + ":" + hex.EncodeToString([]byte(prefix))
}

// WireBlob is a blob as a folded listing sends it.
type WireBlob struct {
	Pathname   string `json:"pathname"`
	Size       int64  `json:"size"`
	UploadedAt string `json:"uploadedAt"`
	ETag       string `json:"etag"`
}

// Page is one answer of a folded listing as it is sent.
type Page struct {
	Blobs   []WireBlob `json:"blobs"`
	Folders []string   `json:"folders"`
	HasMore bool       `json:"hasMore"`
	Cursor  string     `json:"cursor,omitempty"`
}

// Response is page as a 200 answer.
func Response(page Page) (*http.Response, error) {
	b, err := json.Marshal(page)
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(bytes.NewReader(b)), ContentLength: int64(len(b))}, nil
}
