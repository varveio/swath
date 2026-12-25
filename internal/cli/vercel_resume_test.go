// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/source/vercel"
)

// vercelStore is a fake Vercel Blob store answering the folded list API
// from keys: each folder's direct blobs and virtual folders in reverse
// byte order (the walk relies on no order), pages of limit entries chained
// by a cursor. It records every request's query.
type vercelStore struct {
	keys  []string
	limit int

	mu  sync.Mutex
	log []url.Values
}

func (s *vercelStore) requests() []url.Values {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.log)
}

func (s *vercelStore) RoundTrip(r *http.Request) (*http.Response, error) {
	q := r.URL.Query()
	prefix, cursor := q.Get("prefix"), q.Get("cursor")
	s.mu.Lock()
	s.log = append(s.log, q)
	s.mu.Unlock()
	folder := map[string]bool{}
	for _, k := range s.keys {
		if rel, ok := strings.CutPrefix(k, prefix); ok {
			if i := strings.IndexByte(rel, '/'); i >= 0 {
				folder[prefix+rel[:i+1]] = true
			} else {
				folder[k] = false
			}
		}
	}
	names := slices.Sorted(func(yield func(string) bool) {
		for n := range folder {
			if !yield(n) {
				return
			}
		}
	})
	slices.Reverse(names)
	at := 0
	if cursor != "" {
		var err error
		if at, err = strconv.Atoi(cursor); err != nil || at <= 0 || at >= len(names) {
			return nil, fmt.Errorf("a cursor %q outside folder %q", cursor, prefix)
		}
	}
	end := min(at+s.limit, len(names))
	type blob struct {
		Pathname   string `json:"pathname"`
		Size       int64  `json:"size"`
		UploadedAt string `json:"uploadedAt"`
		ETag       string `json:"etag"`
	}
	page := struct {
		Blobs   []blob   `json:"blobs"`
		Folders []string `json:"folders"`
		HasMore bool     `json:"hasMore"`
		Cursor  string   `json:"cursor,omitempty"`
	}{Blobs: []blob{}, Folders: []string{}, HasMore: end < len(names)}
	if page.HasMore {
		page.Cursor = strconv.Itoa(end)
	}
	for _, n := range names[at:end] {
		if folder[n] {
			page.Folders = append(page.Folders, n)
		} else {
			page.Blobs = append(page.Blobs, blob{n, int64(len(n)), "2026-01-01T00:00:00Z", `"` + n + `"`})
		}
	}
	b, err := json.Marshal(page)
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(bytes.NewReader(b)), ContentLength: int64(len(b)), Request: r}, nil
}

// vercelResumeConfig is a dataset run of the store s into out, as
// treeResumeConfig's of a bucket: parts of 100 rows, one encoder and a
// small reorder budget.
func vercelResumeConfig(s *vercelStore, out string, resume bool) inventory.Config {
	cfg := treeResumeConfig("", out, resume)
	cfg.Source = inventory.SourceConfig{URI: "vercel://store_test", Options: &vercel.Options{
		Token: "vercel_blob_rw_test_secret", PageSize: s.limit, HTTPClient: &http.Client{Transport: s}}}
	return cfg
}

// TestVercelDatasetResumes: a stopped dataset run of a Vercel Blob store
// resumes (checkResumes).
func TestVercelDatasetResumes(t *testing.T) {
	keys := resumeKeys()
	s := &vercelStore{keys: keys, limit: 7}
	checkResumes(t, keys, resumeRuns{
		config:   func(out string, resume bool) inventory.Config { return vercelResumeConfig(s, out, resume) },
		requests: s.requests, next: "cursor",
	})
}
