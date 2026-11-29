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

// entry is one line of the journal. A write is journaled twice: its intent
// before it is sent (Op put, delete, complete; initiate for a multipart
// upload), and its outcome once answered (acked, with the version id it
// made, if any; refused, when the store answered that nothing was made;
// upload, with the id of an initiated upload, or no-upload; done-upload,
// when one is completed). An intent with no outcome is a write whose answer was lost:
// it may or may not have happened.
type entry struct {
	Store     string `json:"store"`
	Op        string `json:"op"`
	Key       string `json:"key"`
	VersionID string `json:"version_id,omitempty"`
	UploadID  string `json:"upload_id,omitempty"`
}

// journal records every write of a run on disk before it is sent, so the
// cleanup, in this run or a later one (-cleanup), deletes what the run
// wrote and nothing else.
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
		if e.Op == "version" { // an outcome, as journals before "acked" wrote it
			e.Op = "acked"
		}
		es = append(es, e)
	}
	return es, sc.Err()
}

// throttled reports whether an answer asks the client to slow down.
func throttled(r *response) bool {
	return r.Status == http.StatusServiceUnavailable || r.Status == http.StatusTooManyRequests || errorCode(r.Body) == "SlowDown"
}

// denied reports whether an answer refuses the caller rather than the
// request: credentials that may not write, or are not valid.
func denied(r *response) bool {
	switch errorCode(r.Body) {
	case "AccessDenied", "InvalidAccessKeyId", "ExpiredToken", "InvalidToken", "AllAccessDisabled", "AccountProblem":
		return true
	}
	return r.Status == http.StatusUnauthorized
}

// fixtureRefused is a check that cannot be judged because the store
// refused fixture keys it needs: a capability difference (key-charset
// says which keys), not a deviation, and no evidence either way.
type fixtureRefused struct{ keys []string }

func (e *fixtureRefused) Error() string {
	return fmt.Sprintf("the store refuses fixture keys the check needs: %s", strings.Join(e.keys, "; "))
}

// plant writes objects under the check's prefix (names relative to it),
// each body as given, backing off while the store throttles, and returns
// the absolute keys stored, in byte order. The store refusing a key (a
// 4xx that is not about the caller) is recorded in the result's Refused;
// unless optional says the check can do without it, the check is then
// skipped (fixtureRefused). Any other failure (a server error, an answer
// lost, credentials refused) is an error: an empty fixture proves nothing.
func (t *T) plant(objs map[string]string, optional func(name string) bool) ([]string, error) {
	names := make([]string, 0, len(objs))
	for n := range objs {
		names = append(names, n)
	}
	slices.Sort(names)
	switch t.phase {
	case fixtureOnly:
		keys := make([]string, len(names))
		for i, n := range names {
			keys[i] = t.key(n)
		}
		t.collect(keys...)
		return nil, errPlanted
	case readOnly:
		return t.held(names, optional)
	}
	var stored []string
	var missing []string
	for _, n := range names {
		k := t.key(n)
		resp, err := t.putPatiently(t.bucket, k, []byte(objs[n]))
		switch {
		case err != nil:
			return nil, err
		case resp.Status/100 == 2:
			stored = append(stored, k)
		case resp.Status/100 == 4 && !denied(resp):
			why := fmt.Sprintf("%s: %d %s", quoteKey(n), resp.Status, errorCode(resp.Body))
			t.res.Refused = append(t.res.Refused, why)
			if optional == nil || !optional(n) {
				missing = append(missing, why)
			}
		default:
			return nil, fmt.Errorf("planting %q: %d %s", n, resp.Status, errorCode(resp.Body))
		}
	}
	if len(missing) > 0 {
		return nil, &fixtureRefused{missing}
	}
	if t.phase == plantOnly {
		return stored, errPlanted
	}
	return stored, nil
}

// held is plant for a store that already holds the fixture (-read-only):
// the keys the plant-only run's journal says were stored, or, with no
// journal, every name; a name not stored counts as refused.
func (t *T) held(names []string, optional func(name string) bool) ([]string, error) {
	var keys, missing []string
	for _, n := range names {
		k := t.key(n)
		if t.stored == nil || t.stored[k] {
			keys = append(keys, k)
			continue
		}
		why := fmt.Sprintf("%s: not stored by the plant-only run", quoteKey(n))
		t.res.Refused = append(t.res.Refused, why)
		if optional == nil || !optional(n) {
			missing = append(missing, why)
		}
	}
	if len(missing) > 0 {
		return nil, &fixtureRefused{missing}
	}
	return keys, nil
}

// putPatiently puts an object, waiting out throttling.
func (t *T) putPatiently(s *store, key string, body []byte) (*response, error) {
	for wait := 100 * time.Millisecond; ; wait *= 2 {
		resp, err := t.put(s, key, body, nil)
		if err != nil || !throttled(resp) || wait >= 30*time.Second {
			return resp, err
		}
		if err := sleep(t.ctx, wait); err != nil {
			return nil, err
		}
	}
}

// plantKeys plants empty objects at names, every one needed.
func (t *T) plantKeys(names ...string) ([]string, error) {
	return t.plant(empty(names), nil)
}

// plantSome plants empty objects at names; those optional picks may be
// refused.
func (t *T) plantSome(optional func(name string) bool, names ...string) ([]string, error) {
	return t.plant(empty(names), optional)
}

func empty(names []string) map[string]string {
	objs := make(map[string]string, len(names))
	for _, n := range names {
		objs[n] = ""
	}
	return objs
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

// target is one key of one store the journal names.
type target struct{ store, key string }

// plan is what the journal says about one target.
type plan struct {
	versions   []string // version ids its writes made
	unresolved int      // writes whose answer was lost
	plain      bool     // a write made no version id: the store may not version
	initiated  int      // upload initiations whose answer was lost
}

// cleanup deletes what the journal says a run wrote, and returns what it
// could not show deleted. For each key it deletes the versions its writes
// made, by id. A key with a write whose answer was lost, or written with no
// version id, is recovered by listing the versions of that one key
// (ListObjectVersions with the key as the prefix, only entries naming the
// key exactly) and deleting each; a store that cannot list versions gets a
// plain delete, and the key must then be gone (HEAD 404). An upload not
// completed is aborted, and an initiation whose answer was lost is found
// by listing the uploads of that one key. Deletes are retried while the
// store throttles or fails; the checks' requests never are.
func cleanup(ctx context.Context, stores map[string]*store, es []entry) []string {
	plans := map[target]*plan{}
	var order []target
	uploads := map[string]target{}
	get := func(tg target) *plan {
		if plans[tg] == nil {
			plans[tg] = &plan{}
			order = append(order, tg)
		}
		return plans[tg]
	}
	for _, e := range es {
		tg := target{e.Store, e.Key}
		p := get(tg)
		switch e.Op {
		case "put", "delete", "complete":
			p.unresolved++
		case "acked":
			p.unresolved--
			if e.VersionID == "" || e.VersionID == "null" {
				p.plain = true
			} else {
				p.versions = append(p.versions, e.VersionID)
			}
		case "refused":
			p.unresolved--
		case "initiate":
			p.initiated++
		case "upload":
			p.initiated--
			uploads[e.UploadID] = tg
		case "no-upload":
			p.initiated--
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
	c := cleaner{ctx: ctx}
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
			s := stores[tg.store]
			if s == nil {
				fail(tg, "upload "+id, errNoStore)
				return
			}
			if _, err := c.del(s, tg.key, [][2]string{{"uploadId", id}}); err != nil {
				fail(tg, "upload "+id, err)
			}
		}
	}
	for _, tg := range order {
		p := plans[tg]
		jobs <- func() {
			s := stores[tg.store]
			if s == nil {
				fail(tg, "", errNoStore)
				return
			}
			if p.initiated > 0 {
				if err := c.abortUploads(s, tg.key); err != nil {
					fail(tg, "an upload whose initiation was not answered", err)
				}
			}
			if err := c.clean(s, tg.key, p); err != nil {
				fail(tg, "", err)
			}
		}
	}
	close(jobs)
	wg.Wait()
	slices.Sort(left)
	return left
}

var errNoStore = errors.New("no such store in this run (give its bucket flag)")

// cleaner sends the cleanup's requests.
type cleaner struct{ ctx context.Context }

// send sends r, retried while the store throttles or fails.
func (c cleaner) send(s *store, r *request) (*response, error) {
	for wait := 250 * time.Millisecond; ; wait *= 2 {
		resp, err := s.send(c.ctx, r)
		transient := err != nil || throttled(resp) || resp.Status >= 500 && resp.Status != http.StatusNotImplemented
		if !transient || wait >= 4*time.Second {
			return resp, err
		}
		if sleep(c.ctx, wait) != nil {
			return nil, c.ctx.Err()
		}
	}
}

// del deletes key (with q's version or upload id); a key or version
// already gone (404) is no error.
func (c cleaner) del(s *store, key string, q [][2]string) (*response, error) {
	resp, err := c.send(s, &request{Method: http.MethodDelete, Key: key, Query: q})
	if err == nil && resp.Status/100 != 2 && resp.Status != http.StatusNotFound {
		err = &statusError{resp.Status, errorCode(resp.Body)}
	}
	return resp, err
}

// clean deletes one key's versions as p records them, recovering what it
// does not record.
func (c cleaner) clean(s *store, key string, p *plan) error {
	for _, v := range p.versions {
		_, err := c.del(s, key, [][2]string{{"versionId", v}})
		var se *statusError
		switch {
		case err == nil:
		case errors.As(err, &se) && se.Status == http.StatusNotImplemented:
			p.plain = true // the store sent version ids it does not delete by (R2)
		case errors.As(err, &se) && se.Status/100 == 4 && c.gone(s, key, v):
			// deleted already (a store may answer 400 for a version it no longer has)
		default:
			return fmt.Errorf("version %s: %w", v, err)
		}
	}
	switch {
	case p.unresolved > 0:
		return c.recover(s, key) // a write may have made a version the journal has no id for
	case !p.plain:
		return nil
	}
	resp, err := c.del(s, key, nil) // written with no version id: a store that does not version
	if err != nil {
		return err
	}
	if v := resp.Header.Get("X-Amz-Version-Id"); v != "" && v != "null" && len(p.versions) == 0 {
		return c.recover(s, key) // it versions after all: the marker hides what the writes made
	}
	return nil
}

// recover deletes every version of key the store lists, or, if it cannot
// list versions, the key itself, and then requires the key gone.
func (c cleaner) recover(s *store, key string) error {
	ids, err := c.versionsOf(s, key)
	if err != nil {
		return err
	}
	if ids == nil { // no versions listing: a plain delete, and the key must be gone
		resp, err := c.del(s, key, nil)
		if err != nil {
			return err
		}
		if v := resp.Header.Get("X-Amz-Version-Id"); v != "" && v != "null" {
			_, err := c.del(s, key, [][2]string{{"versionId", v}})
			var se *statusError
			if err != nil && !(errors.As(err, &se) && se.Status == http.StatusNotImplemented) {
				return fmt.Errorf("delete marker %s: %w", v, err)
			}
		}
		if !c.gone(s, key, "") {
			return errors.New("still there after a plain delete")
		}
		return nil
	}
	for _, v := range ids {
		if _, err := c.del(s, key, [][2]string{{"versionId", v}}); err != nil && !c.gone(s, key, v) {
			return fmt.Errorf("version %s: %w", v, err)
		}
	}
	after, err := c.versionsOf(s, key)
	if err != nil {
		return err
	}
	if len(after) > 0 {
		return fmt.Errorf("versions %v still listed", after)
	}
	return nil
}

// versionsOf is the version ids the store lists for exactly key, [] for
// none, or nil when it does not list versions (4xx, 501).
func (c cleaner) versionsOf(s *store, key string) ([]string, error) {
	ids := []string{}
	q := [][2]string{{"versions", ""}, {"encoding-type", "url"}, {"prefix", key}}
	for range pageLimit {
		resp, err := c.send(s, &request{Method: http.MethodGet, Query: q})
		if err != nil {
			return nil, err
		}
		if resp.Status/100 == 4 || resp.Status == http.StatusNotImplemented {
			return nil, nil
		}
		if resp.Status != http.StatusOK {
			return nil, &statusError{resp.Status, errorCode(resp.Body)}
		}
		p, err := parseVersions(resp.Body)
		if err != nil {
			return nil, err
		}
		for _, v := range p.Entries {
			if v.Key == key {
				ids = append(ids, v.ID)
			}
		}
		if !p.Truncated || p.NextKeyMarker > key {
			return ids, nil
		}
		q = [][2]string{{"versions", ""}, {"encoding-type", "url"}, {"prefix", key}, {"key-marker", p.NextKeyMarker}, {"version-id-marker", p.NextVersionID}}
	}
	return nil, fmt.Errorf("the versions of %q did not end within %d pages", key, pageLimit)
}

// abortUploads aborts every upload the store lists for exactly key.
func (c cleaner) abortUploads(s *store, key string) error {
	resp, err := c.send(s, &request{Method: http.MethodGet, Query: [][2]string{{"uploads", ""}, {"encoding-type", "url"}, {"prefix", key}}})
	if err != nil {
		return err
	}
	if resp.Status != http.StatusOK {
		return fmt.Errorf("listing its uploads: %w", &statusError{resp.Status, errorCode(resp.Body)})
	}
	ups, err := parseUploads(resp.Body)
	if err != nil {
		return err
	}
	for _, u := range ups {
		if u.Key != key {
			continue
		}
		if _, err := c.del(s, key, [][2]string{{"uploadId", u.ID}}); err != nil {
			return fmt.Errorf("upload %s: %w", u.ID, err)
		}
	}
	return nil
}

// gone reports whether s says key (at version v, if given) does not exist.
func (c cleaner) gone(s *store, key, v string) bool {
	var q [][2]string
	if v != "" {
		q = [][2]string{{"versionId", v}}
	}
	resp, err := c.send(s, &request{Method: http.MethodHead, Key: key, Query: q})
	return err == nil && resp.Status == http.StatusNotFound
}

// maxRoot bounds a run's prefix: the checks need room under it for keys of
// up to 1,025 bytes.
const maxRoot = 512

// runRoot is a run's prefix: the -prefix, a UTC stamp and four random hex
// digits, so a run's objects are easy to find and never another run's.
func runRoot(prefix string, now time.Time, rand uint16) (string, error) {
	if prefix == "" || !strings.HasSuffix(prefix, "/") {
		return "", fmt.Errorf("-prefix %q: give a folder, ending in /", prefix)
	}
	root := fmt.Sprintf("%s%s-%04x/", prefix, now.UTC().Format("20060102T150405Z"), rand)
	return root, checkRoot(root)
}

// checkRoot refuses a run's prefix that leaves the checks no room.
func checkRoot(root string) error {
	if !strings.HasSuffix(root, "/") {
		return fmt.Errorf("the run's prefix %q: give a folder, ending in /", root)
	}
	if len(root) > maxRoot {
		return fmt.Errorf("the run's prefix is %d bytes; at most %d leave the checks room for 1,024-byte keys", len(root), maxRoot)
	}
	return nil
}
