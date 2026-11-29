// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

// entry is one line of the journal: a write about to be sent (Op put,
// delete, upload) or what it created (a version id, an upload id).
type entry struct {
	Store     string `json:"store"`
	Op        string `json:"op"` // put, delete, complete, refused (a put answered 4xx), upload, done-upload, version
	Key       string `json:"key"`
	VersionID string `json:"version_id,omitempty"`
	UploadID  string `json:"upload_id,omitempty"`
}

// journal records every write of a run on disk before it is sent, so the
// cleanup, in this run or a later one (-cleanup), deletes exactly what the
// run wrote and nothing it only listed.
type journal struct {
	mu   sync.Mutex
	f    *os.File
	path string
}

func createJournal(path string) (*journal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	return &journal{f: f, path: path}, nil
}

func (j *journal) add(e entry) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if _, err := j.f.Write(append(b, '\n')); err != nil {
		return err
	}
	return j.f.Sync()
}

func (j *journal) close() error { return j.f.Close() }

func readJournal(path string) ([]entry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var es []entry
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		var e entry
		if err := json.Unmarshal(sc.Bytes(), &e); err != nil {
			return es, fmt.Errorf("%s: %w", path, err)
		}
		es = append(es, e)
	}
	return es, sc.Err()
}

// throttled reports whether an answer asks the client to slow down.
func throttled(r *response) bool {
	return r.Status == http.StatusServiceUnavailable || r.Status == http.StatusTooManyRequests || errorCode(r.Body) == "SlowDown"
}

// plant writes objects under the check's prefix (names relative to it),
// each body as given, backing off while the store throttles. It returns
// the absolute keys stored, in byte order; a key the store refused is
// listed in the result's Refused with the answer, not stored.
func (t *T) plant(objs map[string]string) ([]string, error) {
	names := make([]string, 0, len(objs))
	for n := range objs {
		names = append(names, n)
	}
	slices.Sort(names)
	if t.planted != nil {
		keys := make([]string, len(names))
		for i, n := range names {
			keys[i] = t.key(n)
		}
		slices.Sort(keys)
		return keys, t.planted(keys)
	}
	var stored []string
	for _, n := range names {
		k := t.key(n)
		for wait := 100 * time.Millisecond; ; wait *= 2 {
			resp, err := t.put(t.bucket, k, []byte(objs[n]), nil)
			if err != nil {
				return stored, err
			}
			if throttled(resp) && wait < 30*time.Second {
				if err := sleep(t.ctx, wait); err != nil {
					return stored, err
				}
				continue
			}
			if resp.Status/100 == 2 {
				stored = append(stored, k)
			} else {
				t.res.Refused = append(t.res.Refused, fmt.Sprintf("%q: %d %s", n, resp.Status, errorCode(resp.Body)))
			}
			break
		}
	}
	return stored, nil
}

// keys plants empty objects at names.
func (t *T) plantKeys(names ...string) ([]string, error) {
	objs := make(map[string]string, len(names))
	for _, n := range names {
		objs[n] = ""
	}
	return t.plant(objs)
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// cleanupWorkers is how many deletes the cleanup sends at once.
const cleanupWorkers = 16

// cleanup deletes what the journal says a run wrote: every version id it
// recorded, then each key it wrote with no version id recorded (a store
// without versioning, or an attempt whose answer was lost), and aborts
// every upload not completed. A plain delete that creates a delete marker
// has the marker deleted too, and a store that sends version ids it cannot
// delete by (501) gets a plain delete. Unlike the checks' requests, a
// delete is retried while the store throttles or fails. It returns what it
// could not delete.
func cleanup(ctx context.Context, stores map[string]*store, es []entry) []string {
	type target struct{ store, key string }
	versions := map[target][]string{}
	var keys []target
	uploads := map[string]target{}
	writes := map[target]int{} // writes not refused
	for _, e := range es {
		tg := target{e.Store, e.Key}
		switch e.Op {
		case "put", "delete", "complete":
			writes[tg]++
			if !slices.Contains(keys, tg) {
				keys = append(keys, tg)
			}
		case "refused":
			writes[tg]--
		case "version":
			versions[tg] = append(versions[tg], e.VersionID)
		case "upload":
			if e.UploadID != "" {
				uploads[e.UploadID] = tg
			}
		case "done-upload":
			delete(uploads, e.UploadID)
		}
	}

	var mu sync.Mutex
	var left []string
	fail := func(tg target, what string, err error) {
		mu.Lock()
		defer mu.Unlock()
		left = append(left, fmt.Sprintf("%s %q %s: %v", tg.store, tg.key, what, err))
	}
	del := func(s *store, key string, q [][2]string) (*response, error) {
		for wait := 250 * time.Millisecond; ; wait *= 2 {
			resp, err := s.send(ctx, &request{Method: http.MethodDelete, Key: key, Query: q})
			transient := err != nil || throttled(resp) || resp.Status >= 500 && resp.Status != http.StatusNotImplemented
			if transient && wait < 4*time.Second {
				if sleep(ctx, wait) != nil {
					return nil, ctx.Err()
				}
				continue
			}
			if err == nil && resp.Status/100 != 2 && resp.Status != http.StatusNotFound {
				err = &statusError{resp.Status, errorCode(resp.Body)}
			}
			return resp, err
		}
	}
	clean := func(tg target) {
		s := stores[tg.store]
		if s == nil {
			fail(tg, "", errors.New("no such store in this run"))
			return
		}
		unversioned := false
		for _, v := range versions[tg] {
			q := [][2]string{{"versionId", v}}
			_, err := del(s, tg.key, q)
			var se *statusError
			switch {
			case errors.As(err, &se) && se.Status == http.StatusNotImplemented:
				unversioned = true
			case errors.As(err, &se) && se.Status/100 == 4 && gone(ctx, s, tg.key, q):
				// deleted already (a store may answer 400 for a version it no longer has)
			case err != nil:
				fail(tg, "version "+v, err)
			}
			if unversioned {
				break
			}
		}
		if len(versions[tg]) > 0 && !unversioned || writes[tg] == 0 {
			return // deleted by version, or never stored
		}
		resp, err := del(s, tg.key, nil)
		if err != nil {
			fail(tg, "", err)
			return
		}
		if v := resp.Header.Get("X-Amz-Version-Id"); v != "" && v != "null" && !unversioned {
			if _, err := del(s, tg.key, [][2]string{{"versionId", v}}); err != nil {
				fail(tg, "delete marker "+v, err)
			}
		}
	}

	jobs := make(chan func())
	var wg sync.WaitGroup
	for range cleanupWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobs {
				job()
			}
		}()
	}
	for id, tg := range uploads {
		jobs <- func() {
			if _, err := del(stores[tg.store], tg.key, [][2]string{{"uploadId", id}}); err != nil {
				fail(tg, "upload "+id, err)
			}
		}
	}
	for _, tg := range keys {
		jobs <- func() { clean(tg) }
	}
	close(jobs)
	wg.Wait()
	slices.Sort(left)
	return left
}

// gone reports whether s says key (at the version in q) does not exist.
func gone(ctx context.Context, s *store, key string, q [][2]string) bool {
	resp, err := s.send(ctx, &request{Method: http.MethodHead, Key: key, Query: q})
	return err == nil && resp.Status == http.StatusNotFound
}

// runRoot is a run's prefix: the -prefix, a UTC stamp and four random hex
// digits, so a run's objects are easy to find and never another run's.
func runRoot(prefix string, now time.Time, rand uint16) (string, error) {
	if prefix == "" || !strings.HasSuffix(prefix, "/") {
		return "", fmt.Errorf("-prefix %q: give a folder, ending in /", prefix)
	}
	return fmt.Sprintf("%s%s-%04x/", prefix, now.UTC().Format("20060102T150405Z"), rand), nil
}
