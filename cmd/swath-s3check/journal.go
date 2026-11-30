// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
)

// entry is one line of the journal. A write is journaled twice: its intent
// before it is sent (opPut or opDelete), and its outcome once answered
// (opAcked, with the version id it made, if any; opRefused, when the store
// answered that nothing was made). An intent with no outcome is a write
// whose answer was lost: it may or may not have happened.
type entry struct {
	Store     string `json:"store"`
	Op        op     `json:"op"`
	Key       string `json:"key"`
	VersionID string `json:"version_id,omitempty"`
}

// op is what a journal line records, as the journal spells it.
type op string

const (
	opStore   op = "store"   // binds a store name to where it is (Key: its identity)
	opRoot    op = "root"    // the run's prefix (Key), under which every write goes
	opPut     op = "put"     // intent: a PUT of Key is about to be sent
	opDelete  op = "delete"  // intent: a DELETE of Key (a delete marker) is about to be sent
	opAcked   op = "acked"   // outcome: done, with the version id it made, if any
	opRefused op = "refused" // outcome: the store answered that nothing was made
	// opAckedBefore is opAcked as journals spelled it before "acked".
	opAckedBefore op = "version"
)

// The stores a run writes to, by the names the journal binds.
const (
	bucketStore   = "bucket"   // --bucket
	versionsStore = "versions" // --versions-bucket
)

// journal records every write of a run on disk before it is sent, so the
// cleanup, in this run or a later one (the cleanup command), deletes what the run
// wrote and nothing else.
type journal struct {
	mu  sync.Mutex
	f   journalFile
	err error // the first failed append: the journal takes no more
}

// journalFile is where a journal's lines go: an *os.File, in tests a
// file that fails.
type journalFile interface {
	io.Writer
	Sync() error
	Close() error
}

// createJournal starts a journal for writes under root to stores. Its
// first lines bind it to them (opStore: the store's name and where it is),
// so that a cleanup given other stores deletes nothing, and name the root
// (opRoot), which the cleanup lists at its end.
func createJournal(path, root string, stores ...*store) (*journal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syncDir(filepath.Dir(path)); err != nil { // the file's name survives a crash
		f.Close()
		os.Remove(path)
		return nil, err
	}
	j, err := startJournal(f, root, stores...)
	if err != nil {
		f.Close()
		return nil, err
	}
	return j, nil
}

// startJournal is a journal appending to f, its header written: a line
// binding each store, then the root's.
func startJournal(f journalFile, root string, stores ...*store) (*journal, error) {
	j := &journal{f: f}
	for _, s := range stores {
		if s == nil {
			continue
		}
		if err := j.add(entry{Store: s.name, Op: opStore, Key: s.identity()}); err != nil {
			return nil, err
		}
	}
	if err := j.add(entry{Op: opRoot, Key: root}); err != nil {
		return nil, err
	}
	return j, nil
}

// syncDir makes dir's entries durable, the new journal's name among them.
// Windows cannot open a directory to sync it: there the journal's own syncs
// are all there is.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// header reports whether e describes the journal (its stores, its root)
// rather than a write.
func (e entry) header() bool { return e.Op == opStore || e.Op == opRoot }

// journalRoot is the run's prefix as the journal names it: its root line,
// or, in a journal written before journals named it, the prefix of the
// run's first write, its preflight object. "" when it names none.
func journalRoot(es []entry) string {
	for _, e := range es {
		if e.Op == opRoot {
			return e.Key
		}
	}
	for _, e := range es {
		if e.Op == opPut {
			root, _ := strings.CutSuffix(e.Key, preflightName)
			if root != e.Key {
				return root
			}
			break
		}
	}
	return ""
}

// bound checks that stores are where the journal's writes went: every
// store a write names must be bound by the journal, to where it is now.
func bound(stores map[string]*store, es []entry) error {
	where := map[string]string{}
	for _, e := range es {
		if e.Op == opStore {
			where[e.Store] = e.Key
		}
	}
	for _, e := range es {
		if e.header() {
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
		if e.Op == opAckedBefore {
			e.Op = opAcked
		}
		es = append(es, e)
	}
	return es, nil
}

// storedKeys is what a fixture plant run's journal says the store holds: the
// keys of the listing bucket whose PUT was acknowledged, and the run's
// prefix.
func storedKeys(es []entry) (map[string]bool, string) {
	stored := map[string]bool{}
	for _, e := range es {
		if e.Store != bucketStore {
			continue
		}
		switch e.Op {
		case opAcked:
			stored[e.Key] = true
		case opDelete:
			delete(stored, e.Key)
		}
	}
	return stored, journalRoot(es)
}
