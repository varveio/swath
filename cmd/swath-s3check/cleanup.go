// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

// cleanupWorkers is how many deletes the cleanup sends at once.
const cleanupWorkers = 16

// target is one key of one store the journal names.
type target struct{ store, key string }

// plan is what the journal says about one target.
type plan struct {
	versions   []string // version ids its writes made
	unresolved int      // writes whose answer was lost
	plain      bool     // a write made no version id: the store may not version
}

// work is what a journal leaves to clean up.
type work struct {
	order []target // the keys written, in the order first journaled
	plans map[target]*plan
}

// planCleanup reads a journal's entries into the work of its cleanup. An
// op it does not know is an error, before anything is deleted: a journal
// of an earlier version that wrote multipart uploads is cleaned up by
// that version's -cleanup.
func planCleanup(es []entry) (work, error) {
	w := work{plans: map[target]*plan{}}
	for _, e := range es {
		if e.Op == "store" {
			continue
		}
		tg := target{e.Store, e.Key}
		p := w.plans[tg]
		if p == nil {
			p = &plan{}
			w.plans[tg] = p
			w.order = append(w.order, tg)
		}
		switch e.Op {
		case "put", "delete":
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
		default:
			return work{}, fmt.Errorf("the journal records %s %q, which this version does not clean up (run the -cleanup of the version that wrote it); nothing deleted", e.Op, e.Key)
		}
	}
	return w, nil
}

// written is the keys the journal names, by store.
func (w work) written() map[string]map[string]bool {
	out := map[string]map[string]bool{}
	for _, tg := range w.order {
		if out[tg.store] == nil {
			out[tg.store] = map[string]bool{}
		}
		out[tg.store][tg.key] = true
	}
	return out
}

// cleanup deletes what the journal says a run wrote, and returns what it
// could not show deleted. For each key it deletes the versions its writes
// made, by id. A key with a write whose answer was lost, or written with no
// version id, is recovered by listing the versions of that one key
// (ListObjectVersions with the key as the prefix, only entries naming the
// key exactly) and deleting each; a store that cannot list versions gets a
// plain delete, and the key must then be gone (HEAD 404). Deletes are
// retried while the store throttles or fails; the checks' requests never
// are.
func cleanup(ctx context.Context, stores map[string]*store, es []entry) []string {
	if err := bound(stores, es); err != nil {
		return []string{err.Error()}
	}
	w, err := planCleanup(es)
	if err != nil {
		return []string{err.Error()}
	}
	var left []string
	var mu sync.Mutex
	failed := map[target]bool{} // keys whose clean failed, for a second pass (under mu)
	report := func(tg target, err error) string { return fmt.Sprintf("%s %q: %v", tg.store, tg.key, err) }
	c := cleaner{ctx: ctx, written: w.written()}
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
	for _, tg := range w.order {
		s, p := stores[tg.store], w.plans[tg]
		if s == nil {
			left = append(left, report(tg, errNoStore))
			continue
		}
		jobs <- func() {
			if err := c.clean(s, tg.key, p); err != nil {
				mu.Lock()
				failed[tg] = true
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
		if err := c.clean(stores[tg.store], tg.key, w.plans[tg]); err != nil {
			left = append(left, report(tg, err))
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

// del deletes key (with q's version id, if any); a key or version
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
	resp, there, err := c.headAfterDelete(s, key)
	switch {
	case err != nil:
		return err
	case there:
		return fmt.Errorf("a plain DELETE was answered as done, and a HEAD answers %d", resp.Status)
	case resp.Header.Get("X-Amz-Delete-Marker") == "true":
		return c.recover(s, key) // a marker, so versions: the store versions after all
	}
	return nil
}

// headAfterDelete is HEAD of key after a plain delete, and whether the key
// is still there. One HEAD 200 is checked against a listing: SeaweedFS
// answers HEAD 200 for the folder an emptied key ending in / leaves behind
// (Content-Type application/x-directory, no body), while no listing names
// the key, which is gone. Any other HEAD 200 is the key.
func (c cleaner) headAfterDelete(s *store, key string) (*response, bool, error) {
	resp, err := c.send(s, &request{Method: http.MethodHead, Key: key})
	switch {
	case err != nil:
		return nil, false, err
	case resp.Status == http.StatusNotFound:
		return resp, false, nil
	case resp.Status != http.StatusOK || !strings.HasSuffix(key, "/") ||
		resp.Header.Get("Content-Type") != "application/x-directory" || cmp.Or(resp.Header.Get("Content-Length"), "0") != "0":
		return resp, true, nil
	}
	l, err := c.send(s, &request{Method: http.MethodGet, Query: listQuery{Prefix: key, MaxKeys: 1}.params()})
	if err != nil {
		return nil, false, err
	}
	if code := errorCode(l.Body); l.Status != http.StatusOK || code != "" {
		return nil, false, fmt.Errorf("HEAD answers 200 after a plain DELETE, and listing the key answers %d %s", l.Status, code)
	}
	p, err := parseList(l.Body)
	if err != nil {
		return nil, false, err
	}
	first := merge(p.Keys, p.Prefixes)
	return resp, len(first) > 0 && first[0] == key, nil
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
	resp, there, err := c.headAfterDelete(s, key)
	switch {
	case err != nil:
		return err
	case there:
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
		held := false
		for _, v := range p.Entries {
			switch {
			case v.Key == key:
				ids, held = append(ids, v.ID), true
			case !xmlCarries(key) && !c.written[s.name][v.Key]:
				// The key holds what XML cannot carry, and under it is a key
				// the run did not write: the store may have changed the key to
				// list it (versitygw lists a C0 control as U+FFFD), so its
				// versions may be listed under another name.
				return nil, fmt.Errorf("listing its versions: the listing names %q, which this run did not write: versions of the key may be listed under a changed name", v.Key)
			}
		}
		// A marker may be opaque (SeaweedFS, MinIO: base64, or the key with
		// a suffix), so it is followed, never compared with the key. The
		// key sorts before every other key it is a prefix of: a page that
		// holds entries and none of the key's is past them.
		switch {
		case !p.Truncated, len(p.Entries) > 0 && !held:
			return ids, nil
		case p.NextKeyMarker == "":
			return nil, errors.New("listing its versions: a truncated page with no NextKeyMarker")
		}
		next := append(slices.Clone(base), [2]string{"key-marker", p.NextKeyMarker})
		if p.NextVersionID != "" {
			next = append(next, [2]string{"version-id-marker", p.NextVersionID})
		}
		if slices.Equal(next, q) {
			return nil, errors.New("listing its versions: a truncated page repeats the markers it was asked from")
		}
		q = next
	}
	return nil, fmt.Errorf("the versions of %q did not end within %d pages", key, pageLimit)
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
