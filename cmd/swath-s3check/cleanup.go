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

// keyRequests is about how many requests the cleanup sends for one key: a
// DELETE and the HEAD that shows it gone, or the listing of its versions
// and their DELETEs; for a time budget.
const keyRequests = 4

// sweepRequests is about how many requests the cleanup's last listing of
// a store sends for n keys: a page of each listing per 1,000 entries, two
// listings (the second after recovering what the first found), and the
// recovery of a few keys; for a time budget.
func sweepRequests(n int) int { return 2*(n/1000+1) + 4*keyRequests }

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
// that version's cleanup command.
func planCleanup(es []entry) (work, error) {
	w := work{plans: map[target]*plan{}}
	for _, e := range es {
		if e.header() {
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
		case opPut, opDelete:
			p.unresolved++
		case opAcked:
			p.unresolved--
			if e.VersionID == "" || e.VersionID == "null" {
				p.plain = true
			} else {
				p.versions = append(p.versions, e.VersionID)
			}
		case opRefused:
			p.unresolved--
		default:
			return work{}, fmt.Errorf("the journal records %s %q, which this version does not clean up (run the cleanup command of the version that wrote it); nothing deleted", e.Op, e.Key)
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

// cleanup deletes what the journal says a run wrote, sending each request
// again as patience allows while the store throttles or fails, and returns
// what it could not show deleted, each with the store's last answer when it
// answered. For each key it deletes the versions its writes
// made, by id. A key with a write whose answer was lost, or written with no
// version id, is recovered by listing the versions of that one key
// (ListObjectVersions with the key as the prefix, only entries naming the
// key exactly) and deleting each; a store that cannot list versions gets a
// plain delete, and the key must then be gone (HEAD 404). Then it lists
// the run's prefix in each store the run wrote to (sweep) and names what
// is still there. The checks' requests are never sent again; only fixture
// writes and the cleanup's are.
//
// The deletes have a time budget sized from the work (the keys, the
// workers, the backoff); the last listing has its own, so it runs however
// long the deletes took. Only ctx ending, the user stopping the cleanup,
// skips it.
func cleanup(ctx context.Context, stores map[string]*store, es []entry, patience backoff) []string {
	if err := bound(stores, es); err != nil {
		return []string{err.Error()}
	}
	w, err := planCleanup(es)
	if err != nil {
		return []string{err.Error()}
	}
	left := &leftovers{reported: map[target]bool{}}
	var mu sync.Mutex
	failed := map[target]bool{} // keys whose clean failed, for a second pass (under mu)
	c := cleaner{written: w.written(), patience: patience}
	var cancel context.CancelFunc
	c.ctx, cancel = within(ctx, patience.budget(keyRequests*((len(w.order)+cleanupWorkers-1)/cleanupWorkers)))
	defer cancel()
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
			left.addKey(tg, errNoStore)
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
	cancel()
	c.ctx, cancel = within(ctx, patience.budget(keyRequests*len(again)))
	defer cancel()
	for _, tg := range again {
		if err := c.clean(stores[tg.store], tg.key, w.plans[tg]); err != nil {
			left.addKey(tg, err)
		}
	}
	cancel()
	for _, name := range slices.Sorted(maps.Keys(c.written)) {
		s := stores[name]
		switch {
		case s == nil: // its keys are reported each
		case ctx.Err() != nil:
			left.addStore(name, fmt.Errorf("the run's prefix was not listed to show nothing is left: the cleanup was stopped (%w)", ctx.Err()))
		default:
			c.ctx, cancel = within(ctx, patience.budget(sweepRequests(len(w.order))))
			c.remains(s, journalRoot(es), left)
			cancel()
		}
	}
	slices.Sort(left.lines)
	return left.lines
}

// leftovers is what the cleanup could not show deleted, one line each.
type leftovers struct {
	lines    []string
	reported map[target]bool // the keys a line names
}

// addKey reports a key the cleanup could not show deleted, and why.
func (l *leftovers) addKey(tg target, err error) {
	l.lines = append(l.lines, fmt.Sprintf("%s %q: %v", tg.store, tg.key, err))
	l.reported[tg] = true
}

// addStore reports that what a store holds could not be shown, and why.
func (l *leftovers) addStore(name string, err error) {
	l.lines = append(l.lines, fmt.Sprintf("%s: %v", name, err))
}

// remains is the cleanup's last word on store s: it lists everything s
// holds under the run's root, every version and delete marker (sweep), and
// names what is there. This is evidence beside each key's own
// verification, not instead of it: a store whose answers to the run's
// writes or deletes misled the cleanup (a refusal that stored, versions
// without version headers, a key stored under another spelling) still
// lists what it holds. An entry naming a key the journal records, and not
// yet reported, is recovered as a lost write is, and the root listed again;
// any other entry is named and never deleted: nothing shows it is the
// run's. A root the store cannot list leaves the cleanup unproven. What it
// finds goes to left, beside what the keys' own cleanup reported there.
func (c cleaner) remains(s *store, root string, left *leftovers) {
	if root == "" {
		left.addStore(s.name, errors.New("the journal names no run prefix, so what the store holds beyond the keys it names was not listed"))
		return
	}
	found, err := c.sweep(s, root)
	if err == nil {
		recovered := map[string]bool{}
		for _, v := range found {
			tg := target{s.name, v.Key}
			if !c.written[s.name][v.Key] || left.reported[tg] || recovered[v.Key] {
				continue
			}
			recovered[v.Key] = true
			if err := c.recover(s, v.Key); err != nil {
				left.addKey(tg, err)
			}
		}
		if len(recovered) > 0 {
			found, err = c.sweep(s, root)
		}
	}
	if err != nil {
		left.addStore(s.name, fmt.Errorf("listing the run's prefix %q, to show nothing is left: %w", root, err))
		return
	}
	var keys []string // in listing order
	byKey := map[string][]version{}
	for _, v := range found {
		if _, seen := byKey[v.Key]; !seen {
			keys = append(keys, v.Key)
		}
		byKey[v.Key] = append(byKey[v.Key], v)
	}
	for _, k := range keys {
		tg, vs := target{s.name, k}, byKey[k]
		if left.reported[tg] || c.folderOnly(s, k, vs) {
			continue // named already, or not an object
		}
		why := "not a key the journal records, so not deleted"
		if c.written[s.name][k] {
			why = "a key the run wrote; its recovery did not remove it"
		}
		listed := make([]string, len(vs))
		for i, v := range vs {
			listed[i] = describe(v)
		}
		left.addKey(tg, fmt.Errorf("still listed under the run's prefix (%s): %s", strings.Join(listed, ", "), why))
	}
}

// describe is an entry of the sweep as a leftover names it.
func describe(v version) string {
	switch {
	case v.Marker:
		return "delete marker " + v.ID
	case v.ID != "":
		return "version " + v.ID
	}
	return "the key" // listed by ListObjectsV2, which names no version
}

// folderOnly reports whether vs, what the sweep lists of key, is
// SeaweedFS's folder, not an object: a key ending in / listed as one entry
// that is not a delete marker, which HEAD answers as the folder
// headAfterDelete lets through, while a listing of the key does not name
// it.
func (c cleaner) folderOnly(s *store, key string, vs []version) bool {
	if !strings.HasSuffix(key, "/") || len(vs) != 1 || vs[0].Marker {
		return false
	}
	resp, there, err := c.headAfterDelete(s, key)
	return err == nil && !there && resp.Status == http.StatusOK
}

// sweep lists every version and delete marker s holds under root, or,
// from a store that does not list versions (501), every key, each listing
// followed to its final page.
func (c cleaner) sweep(s *store, root string) ([]version, error) {
	var found []version
	err := c.eachVersion(s, root, func(v version) error {
		found = append(found, v)
		return nil
	})
	if !errors.Is(err, errNoVersions) {
		return found, err
	}
	found = nil
	err = c.eachKey(s, root, func(k string) { found = append(found, version{Key: k}) })
	return found, err
}

// eachKey sends visit every key ListObjectsV2 lists under prefix, by
// continuation tokens to the final page. A truncated page without a token,
// or a token already followed, is an error: the keys after it are not
// known.
func (c cleaner) eachKey(s *store, prefix string, visit func(key string)) error {
	q := listQuery{Prefix: prefix}
	seen := map[string]bool{}
	for range pageLimit {
		resp, err := c.send(s, &request{Method: http.MethodGet, Query: q.params()})
		if err != nil {
			return err
		}
		if code := errorCode(resp.Body); resp.Status != http.StatusOK || code != "" {
			return fmt.Errorf("listing its keys: %w", &statusError{resp.Status, code})
		}
		p, err := parseList(resp.Body)
		if err != nil {
			return err
		}
		for _, k := range p.Keys {
			visit(k)
		}
		switch {
		case !p.Truncated:
			return nil
		case p.Token == "":
			return errors.New("listing its keys: a truncated page with no continuation token")
		case seen[p.Token]:
			return errors.New("listing its keys: a continuation token already followed")
		}
		seen[p.Token] = true
		q.Token = p.Token
	}
	return fmt.Errorf("the keys under %q did not end within %d pages", prefix, pageLimit)
}

var errNoStore = errors.New("no such store in this run (give its bucket flag)")

// within is ctx bounded by budget, if there is one.
func within(ctx context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	if budget <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, budget)
}

// cleaner sends the cleanup's requests.
type cleaner struct {
	ctx      context.Context
	written  map[string]map[string]bool // the keys the journal names, by store
	patience backoff
}

// send sends r, again while the store throttles or fails, or the answer is
// lost: the cleanup's requests are idempotent.
func (c cleaner) send(s *store, r *request) (*response, error) {
	return c.patience.retry(c.ctx, true, func() (*response, error) { return s.send(c.ctx, r) })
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
	versioned, err := c.deletePlain(s, key)
	if err != nil || versioned == "" {
		return err
	}
	return c.recover(s, key) // it versions after all: the writes' versions are not known
}

// deletePlain deletes key with no version id and requires it then gone:
// HEAD 404, or SeaweedFS's folder (headAfterDelete). It returns what shows
// that the store versions after all (the delete made a marker, or the HEAD
// names one), "" when nothing does: the key's versions, if any, are then
// not gone with it.
func (c cleaner) deletePlain(s *store, key string) (string, error) {
	marker, err := c.plainDelete(s, key)
	switch {
	case err != nil:
		return "", err
	case marker != "" && marker != "null":
		return "its delete made marker " + marker, nil
	}
	resp, there, err := c.headAfterDelete(s, key)
	switch {
	case err != nil:
		return "", err
	case there:
		return "", fmt.Errorf("a plain DELETE was answered as done, and a HEAD answers %d", resp.Status)
	case resp.Header.Get("X-Amz-Delete-Marker") == "true":
		return "HEAD names a delete marker", nil
	}
	return "", nil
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

// errNoVersions is a store that answers a versions listing 501, or with an
// object listing.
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
	versioned, err := c.deletePlain(s, key)
	if err == nil && versioned != "" {
		err = fmt.Errorf("the store versions (%s) but does not list versions: versions of the key may remain", versioned)
	}
	return err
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
	err := c.eachVersion(s, key, func(v version) error {
		switch {
		case v.Key == key:
			ids = append(ids, v.ID)
		case !xmlCarries(key) && !c.written[s.name][v.Key]:
			// The key holds what XML cannot carry, and under it is a key
			// the run did not write: the store may have changed the key to
			// list it (versitygw lists a C0 control as U+FFFD), so its
			// versions may be listed under another name.
			return fmt.Errorf("listing its versions: the listing names %q, which this run did not write: versions of the key may be listed under a changed name", v.Key)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return ids, nil
}

// eachVersion sends visit every version and delete marker
// ListObjectVersions lists under prefix, and ends at the first error visit
// returns. A store that does not list versions (501) is errNoVersions; any
// other refusal, credentials refused included, is an error: the versions
// it hides may be there.
func (c cleaner) eachVersion(s *store, prefix string, visit func(version) error) error {
	base := [][2]string{{"versions", ""}, {"encoding-type", "url"}, {"prefix", prefix}}
	q := base
	for range pageLimit {
		resp, err := c.send(s, &request{Method: http.MethodGet, Query: q})
		if err != nil {
			return err
		}
		code := errorCode(resp.Body)
		if resp.Status == http.StatusNotImplemented || code == "NotImplemented" {
			return errNoVersions
		}
		if resp.Status != http.StatusOK || code != "" {
			return fmt.Errorf("listing its versions: %w", &statusError{resp.Status, code})
		}
		if objectsForVersions(resp.Body) {
			return errNoVersions
		}
		p, err := parseVersions(resp.Body)
		if err != nil {
			return err
		}
		for _, v := range p.Entries {
			if err := visit(v); err != nil {
				return err
			}
		}
		// A marker may be opaque (SeaweedFS, MinIO: base64, or the key with
		// a suffix), and a store may send a key's entries among those of
		// longer keys, so the listing is followed to its final page.
		switch {
		case !p.Truncated:
			return nil
		case p.NextKeyMarker == "":
			return errors.New("listing its versions: a truncated page with no NextKeyMarker")
		}
		next := append(slices.Clone(base), [2]string{"key-marker", p.NextKeyMarker})
		if p.NextVersionID != "" {
			next = append(next, [2]string{"version-id-marker", p.NextVersionID})
		}
		if slices.Equal(next, q) {
			return errors.New("listing its versions: a truncated page repeats the markers it was asked from")
		}
		q = next
	}
	return fmt.Errorf("the versions under %q did not end within %d pages", prefix, pageLimit)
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
