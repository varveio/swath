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
	initiated  int      // upload initiations whose answer was lost
}

// work is what a journal leaves to clean up.
type work struct {
	order   []target // the keys written, in the order first journaled
	plans   map[target]*plan
	uploads map[string]target // uploads initiated and not completed, by id
}

// planCleanup reads a journal's entries into the work of its cleanup.
func planCleanup(es []entry) work {
	w := work{plans: map[target]*plan{}, uploads: map[string]target{}}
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
			w.uploads[e.UploadID] = tg
		case "no-upload":
			p.initiated--
		case "done-upload":
			delete(w.uploads, e.UploadID)
		}
	}
	return w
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
// plain delete, and the key must then be gone (HEAD 404). An upload not
// completed is aborted, and an initiation whose answer was lost is found
// by listing the uploads of that one key. Deletes are retried while the
// store throttles or fails; the checks' requests never are.
func cleanup(ctx context.Context, stores map[string]*store, es []entry) []string {
	if err := bound(stores, es); err != nil {
		return []string{err.Error()}
	}
	w := planCleanup(es)
	var mu sync.Mutex
	var left []string
	failed := map[target]bool{} // keys whose clean failed, for a second pass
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
	for id, tg := range w.uploads {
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
	for _, tg := range w.order {
		p := w.plans[tg]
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
