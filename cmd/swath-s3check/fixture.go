// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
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
	f    journalFile
	path string
	err  error // the first failed append: the journal takes no more
}

// journalFile is where a journal's lines go: an *os.File, in tests a
// file that fails.
type journalFile interface {
	io.Writer
	Sync() error
	Close() error
}

// createJournal starts a journal for writes to stores. Its first lines
// bind it to them (Op store: the store's name and where it is), so that a
// cleanup given other stores deletes nothing.
func createJournal(path string, stores ...*store) (*journal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	j := &journal{f: f, path: path}
	for _, s := range stores {
		if s == nil {
			continue
		}
		if err := j.add(entry{Store: s.name, Op: "store", Key: s.identity()}); err != nil {
			f.Close()
			return nil, err
		}
	}
	return j, nil
}

// bound checks that stores are where the journal's writes went: every
// store a write names must be bound by the journal, to where it is now.
func bound(stores map[string]*store, es []entry) error {
	where := map[string]string{}
	for _, e := range es {
		if e.Op == "store" {
			where[e.Store] = e.Key
		}
	}
	for _, e := range es {
		if e.Op == "store" {
			continue
		}
		w, ok := where[e.Store]
		switch s := stores[e.Store]; {
		case !ok:
			return fmt.Errorf("the journal does not say where store %q is (a journal written before journals named their stores); nothing deleted", e.Store)
		case s == nil:
			continue // reported per key: no such store in this run
		case s.identity() != w:
			return fmt.Errorf("the journal's %s writes went to %s, not %s; nothing deleted", e.Store, w, s.identity())
		}
	}
	return nil
}

func (j *journal) add(e entry) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil {
		// A failed append may have left part of a line: another line
		// after it would make the torn one an interior line, which
		// readJournal calls corruption. So no more lines, and no more writes.
		return fmt.Errorf("the journal took no line since an earlier append failed: %w", j.err)
	}
	if _, err := j.f.Write(append(b, '\n')); err != nil {
		j.err = err
		return err
	}
	if err := j.f.Sync(); err != nil {
		j.err = err
		return err
	}
	return nil
}

func (j *journal) close() error { return j.f.Close() }

// readJournal reads a journal. A run killed while writing a line leaves
// that last line cut short: its write was never sent (an intent is synced
// before its request goes), or its outcome is lost (and the intent stands),
// so the lines before it are the journal. A bad line before the last is
// corruption, and an error.
func readJournal(path string) ([]entry, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines := bytes.Split(b, []byte("\n"))
	var es []entry
	for i, line := range lines {
		if len(line) == 0 {
			continue
		}
		var e entry
		if err := json.Unmarshal(line, &e); err != nil {
			if i == len(lines)-1 { // no newline after it: torn
				break
			}
			return es, fmt.Errorf("%s, line %d: %w", path, i+1, err)
		}
		if e.Op == "version" { // an outcome, as journals before "acked" wrote it
			e.Op = "acked"
		}
		es = append(es, e)
	}
	return es, nil
}

// acked reports whether a write's answer says it was done: a 2xx with no
// <Error> body (S3 may answer 200 and an error).
func acked(r *response) bool { return r.Status/100 == 2 && errorCode(r.Body) == "" }

// operational reports whether a status and error code are about the
// request rather than what it asked: the store throttling, or refusing the
// caller. Such an answer is an error of the run, never a check's verdict.
func operational(status int, code string) bool {
	return status == http.StatusServiceUnavailable || status == http.StatusTooManyRequests || code == "SlowDown" || deniedCode(status, code)
}

// throttled reports whether an answer asks the client to slow down.
func throttled(r *response) bool {
	return r.Status == http.StatusServiceUnavailable || r.Status == http.StatusTooManyRequests || errorCode(r.Body) == "SlowDown"
}

// denied reports whether an answer refuses the caller rather than the
// request: credentials that may not write, or are not valid.
func denied(r *response) bool { return deniedCode(r.Status, errorCode(r.Body)) }

func deniedCode(status int, code string) bool {
	switch code {
	case "AccessDenied", "InvalidAccessKeyId", "ExpiredToken", "InvalidToken", "AllAccessDisabled", "AccountProblem":
		return true
	}
	return status == http.StatusUnauthorized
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
		if t.probing && optional != nil && optional(n) && t.ctx.Err() == nil && (err != nil || !acked(resp) && (resp.Status/100 != 4 || throttled(resp) || denied(resp))) {
			t.unjudge(k, err, resp)
			continue
		}
		switch {
		case err != nil:
			return nil, err
		case acked(resp):
			stored = append(stored, k)
		case throttled(resp):
			return nil, fmt.Errorf("planting %q: still throttled (%d %s) after backing off %s", n, resp.Status, errorCode(resp.Body), patience)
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

// unjudge records that a probe's write of k got no usable answer.
func (t *T) unjudge(k string, err error, resp *response) {
	if t.unjudged == nil {
		t.unjudged = map[string]string{}
	}
	if err != nil {
		t.unjudged[k] = err.Error()
	} else {
		t.unjudged[k] = fmt.Sprintf("%d %s", resp.Status, errorCode(resp.Body))
	}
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

// patience is how long a write backs off while the store throttles.
var patience = 30 * time.Second

// putPatiently puts an object, waiting out throttling.
func (t *T) putPatiently(s *store, key string, body []byte) (*response, error) {
	return t.patiently(func() (*response, error) { return t.put(s, key, body, nil) })
}

// patiently sends a write again while the store throttles it, up to
// patience; the last answer is returned as it is.
func (t *T) patiently(write func() (*response, error)) (*response, error) {
	for wait := 100 * time.Millisecond; ; wait *= 2 {
		resp, err := write()
		if err != nil || !throttled(resp) || wait >= patience {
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
	if err := bound(stores, es); err != nil {
		return []string{err.Error()}
	}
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
		if e.Op == "store" {
			continue
		}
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
	failed := map[target]error{} // keys whose clean failed, for a second pass
	report := func(tg target, what string, err error) string {
		if what == "" {
			return fmt.Sprintf("%s %q: %v", tg.store, tg.key, err)
		}
		return fmt.Sprintf("%s %q %s: %v", tg.store, tg.key, what, err)
	}
	fail := func(tg target, what string, err error) {
		mu.Lock()
		defer mu.Unlock()
		left = append(left, report(tg, what, err))
	}
	c := cleaner{ctx: ctx, written: map[string]map[string]bool{}}
	for _, tg := range order {
		if c.written[tg.store] == nil {
			c.written[tg.store] = map[string]bool{}
		}
		c.written[tg.store][tg.key] = true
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
				mu.Lock()
				failed[tg] = err
				mu.Unlock()
			}
		}
	}
	close(jobs)
	wg.Wait()
	// A filesystem-backed store refuses to delete a key while keys under it
	// as a folder remain (versitygw: 400 ErrDirectoryNotEmpty): what failed
	// is tried once more, one at a time, longest key first.
	again := slices.SortedFunc(maps.Keys(failed), func(a, b target) int {
		return cmp.Or(len(b.key)-len(a.key), strings.Compare(a.key, b.key), strings.Compare(a.store, b.store))
	})
	for _, tg := range again {
		if err := c.clean(stores[tg.store], tg.key, plans[tg]); err != nil {
			left = append(left, report(tg, "", err))
		}
	}
	slices.Sort(left)
	return left
}

var errNoStore = errors.New("no such store in this run (give its bucket flag)")

// cleaner sends the cleanup's requests.
type cleaner struct {
	ctx     context.Context
	written map[string]map[string]bool // the keys the journal names, by store
}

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
	if err == nil && !acked(resp) && resp.Status != http.StatusNotFound {
		err = &statusError{resp.Status, errorCode(resp.Body)} // a 200 with an <Error> body deleted nothing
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
		case err == nil && !p.plain && !c.gone(s, key, v):
			return fmt.Errorf("version %s: the DELETE was answered as done, and a HEAD still finds it", v)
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
	// Written with no version id, or "null": a store that does not version,
	// or one whose versioning is suspended.
	marker, err := c.plainDelete(s, key)
	switch {
	case err != nil:
		return err
	case marker != "" && marker != "null":
		return c.recover(s, key) // it versions after all: the writes' versions are not known
	}
	resp, err := c.send(s, &request{Method: http.MethodHead, Key: key})
	switch {
	case err != nil:
		return err
	case resp.Status == http.StatusNotFound && resp.Header.Get("X-Amz-Delete-Marker") == "true":
		return c.recover(s, key) // a marker, so versions: the store versions after all
	case resp.Status != http.StatusNotFound:
		return fmt.Errorf("a plain DELETE was answered as done, and a HEAD answers %d", resp.Status)
	}
	return nil
}

// xmlCarries reports whether XML 1.0 text can hold s: valid UTF-8 of
// characters XML allows (no C0 control but tab, newline and carriage
// return; not U+FFFE or U+FFFF).
func xmlCarries(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if r < 0x20 && r != '\t' && r != '\n' && r != '\r' || r == 0xFFFE || r == 0xFFFF {
			return false
		}
	}
	return true
}

// errNoVersions is a store that answers a versions listing 501.
var errNoVersions = errors.New("the store does not list versions")

// recover deletes every version of key the store lists and requires the
// listing then empty. Only a store that does not list versions (501) gets
// a plain delete instead, and only if nothing shows that it versions.
func (c cleaner) recover(s *store, key string) error {
	ids, err := c.versionsOf(s, key)
	if errors.Is(err, errNoVersions) {
		return c.recoverUnlisted(s, key)
	}
	if err != nil {
		return err
	}
	plain := false
	for _, v := range ids {
		if v == "" {
			plain = true
			continue
		}
		_, err := c.del(s, key, [][2]string{{"versionId", v}})
		var se *statusError
		switch {
		case err == nil:
		case errors.As(err, &se) && se.Status == http.StatusNotImplemented:
			plain = true // ids it lists but does not delete by
		case errors.As(err, &se) && se.Status/100 == 4 && c.gone(s, key, v):
		default:
			return fmt.Errorf("version %s: %w", v, err)
		}
	}
	if plain {
		if _, err := c.del(s, key, nil); err != nil {
			return err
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

// recoverUnlisted recovers key on a store that does not list versions: a
// plain delete, after which the key must be gone, and the store must show
// no sign of keeping versions the delete would only have hidden.
func (c cleaner) recoverUnlisted(s *store, key string) error {
	marker, err := c.plainDelete(s, key)
	switch {
	case err != nil:
		return err
	case marker != "" && marker != "null":
		return fmt.Errorf("the store versions (its delete made marker %s) but does not list versions: versions of the key may remain", marker)
	}
	resp, err := c.send(s, &request{Method: http.MethodHead, Key: key})
	switch {
	case err != nil:
		return err
	case resp.Status != http.StatusNotFound:
		return fmt.Errorf("still there after a plain delete (HEAD %d)", resp.Status)
	case resp.Header.Get("X-Amz-Delete-Marker") == "true":
		return errors.New("the store versions (HEAD names a delete marker) but does not list versions: versions of the key may remain")
	}
	return nil
}

// plainDelete deletes key with no version id. A store that versions,
// versioning enabled or suspended, then makes a delete marker and names
// it: plainDelete deletes that marker by id and returns its id ("null"
// when suspended), or "" when no marker was made or the store cannot
// delete by the id it sent (R2 sends ids on an unversioned bucket, and
// answers 501 to deletes by them).
func (c cleaner) plainDelete(s *store, key string) (string, error) {
	resp, err := c.del(s, key, nil)
	if err != nil {
		return "", err
	}
	v := resp.Header.Get("X-Amz-Version-Id")
	isMarker := resp.Header.Get("X-Amz-Delete-Marker") == "true"
	switch {
	case isMarker && v == "":
		v = "null"
	case v == "null" && !isMarker, v == "":
		return "", nil
	}
	_, err = c.del(s, key, [][2]string{{"versionId", v}})
	var se *statusError
	switch {
	case err == nil:
		return v, nil
	case errors.As(err, &se) && se.Status == http.StatusNotImplemented && !isMarker:
		return "", nil
	default:
		return "", fmt.Errorf("delete marker %s: %w", v, err)
	}
}

// versionsOf is the version ids the store lists for exactly key, [] for
// none. A store that does not list versions (501) is errNoVersions; any
// other refusal, credentials refused included, is an error: the versions
// it hides may be there.
func (c cleaner) versionsOf(s *store, key string) ([]string, error) {
	ids := []string{}
	base := [][2]string{{"versions", ""}, {"encoding-type", "url"}, {"prefix", key}}
	q := base
	for range pageLimit {
		resp, err := c.send(s, &request{Method: http.MethodGet, Query: q})
		if err != nil {
			return nil, err
		}
		code := errorCode(resp.Body)
		if resp.Status == http.StatusNotImplemented || code == "NotImplemented" {
			return nil, errNoVersions
		}
		if resp.Status != http.StatusOK || code != "" {
			return nil, fmt.Errorf("listing its versions: %w", &statusError{resp.Status, code})
		}
		p, err := parseVersions(resp.Body)
		if err != nil {
			return nil, err
		}
		for _, v := range p.Entries {
			switch {
			case v.Key == key:
				ids = append(ids, v.ID)
			case !xmlCarries(key) && !c.written[s.name][v.Key]:
				// The key holds what XML cannot carry, and under it is a key
				// the run did not write: the store may have changed the key to
				// list it (versitygw lists a C0 control as U+FFFD), so its
				// versions may be listed under another name.
				return nil, fmt.Errorf("listing its versions: the listing names %q, which this run did not write: versions of the key may be listed under a changed name", v.Key)
			}
		}
		switch {
		case !p.Truncated || p.NextKeyMarker > key:
			return ids, nil
		case p.NextKeyMarker == "":
			return nil, errors.New("listing its versions: a truncated page with no NextKeyMarker")
		}
		q = append(slices.Clone(base), [2]string{"key-marker", p.NextKeyMarker})
		if p.NextVersionID != "" {
			q = append(q, [2]string{"version-id-marker", p.NextVersionID})
		}
	}
	return nil, fmt.Errorf("the versions of %q did not end within %d pages", key, pageLimit)
}

// abortUploads aborts every open upload of key, then lists them again: a
// store may answer an abort and keep the upload.
func (c cleaner) abortUploads(s *store, key string) error {
	err := c.eachUpload(s, key, func(id string) error {
		if _, err := c.del(s, key, [][2]string{{"uploadId", id}}); err != nil {
			return fmt.Errorf("upload %s: %w", id, err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return c.eachUpload(s, key, func(id string) error {
		return fmt.Errorf("upload %s: the abort was answered as done, and the upload is still listed", id)
	})
}

// eachUpload calls fn with the id of each open upload of key, through
// every page of the key's uploads listing.
func (c cleaner) eachUpload(s *store, key string, fn func(id string) error) error {
	base := [][2]string{{"uploads", ""}, {"encoding-type", "url"}, {"prefix", key}}
	q := base
	for range pageLimit {
		resp, err := c.send(s, &request{Method: http.MethodGet, Query: q})
		if err != nil {
			return err
		}
		if code := errorCode(resp.Body); resp.Status != http.StatusOK || code != "" {
			return fmt.Errorf("listing its uploads: %w", &statusError{resp.Status, code})
		}
		p, err := parseUploads(resp.Body)
		if err != nil {
			return err
		}
		for _, u := range p.Uploads {
			if u.Key != key {
				continue
			}
			if err := fn(u.ID); err != nil {
				return err
			}
		}
		switch {
		case !p.Truncated || p.NextKeyMarker > key:
			return nil
		case p.NextKeyMarker == "" || p.NextUploadIDMarker == "":
			return errors.New("listing its uploads: a truncated page with no NextKeyMarker or NextUploadIdMarker")
		}
		q = append(slices.Clone(base), [2]string{"key-marker", p.NextKeyMarker}, [2]string{"upload-id-marker", p.NextUploadIDMarker})
	}
	return fmt.Errorf("the uploads of %q did not end within %d pages", key, pageLimit)
}

// gone reports whether s says key (at version v, if given) does not exist.
// A versioned key whose current version is a delete marker also answers
// 404: to show it has no versions takes a versions listing.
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
