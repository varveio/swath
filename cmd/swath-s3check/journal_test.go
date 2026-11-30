// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// TestJournalBound: a journal is replayed only against the stores that
// received its writes. Given another bucket, the cleanup deletes nothing.
func TestJournalBound(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("bound")
	k := tt.key("k")
	if _, err := tt.put(tt.bucket, k, []byte("x"), nil); err != nil {
		t.Fatal(err)
	}
	e.f.mu.Lock()
	e.f.buckets["other"] = &fakeBucket{objs: map[string][]fakeVersion{}, spelling: map[string]string{}}
	e.f.put(e.f.buckets["other"], k, []byte("not the run's"))
	e.f.mu.Unlock()
	es, err := readJournal(e.jpath)
	if err != nil {
		t.Fatal(err)
	}
	wrong := map[string]*store{bucketStore: e.mk(bucketStore, "other"), versionsStore: e.stores[versionsStore]}
	left := cleanup(context.Background(), wrong, es, e.r.patience)
	if len(e.f.buckets["other"].objs) == 0 {
		t.Error("the cleanup deleted from a bucket the journal's writes did not go to")
	}
	if len(left) == 0 {
		t.Error("the cleanup reported nothing left on the wrong bucket")
	}
	if left := cleanup(context.Background(), e.stores, es, e.r.patience); len(left) > 0 {
		t.Errorf("on the right stores: left %v", left)
	}
}

// TestJournalBoundAddressing: a journal written with path-style requests
// is not cleaned through virtual-host ones: the identity names the route.
func TestJournalBoundAddressing(t *testing.T) {
	e := newEnv(t, quirks{})
	if _, err := e.writer("addr").plantKeys("k"); err != nil {
		t.Fatal(err)
	}
	es, err := readJournal(e.jpath)
	if err != nil {
		t.Fatal(err)
	}
	moved := map[string]*store{}
	for name, s := range e.stores {
		c := *s
		c.virtualHost = true
		moved[name] = &c
	}
	if err := bound(moved, es); err == nil {
		t.Error("a path-style journal was accepted for virtual-host requests")
	}
}

// tornFile writes half of its first write and fails; later writes succeed.
type tornFile struct {
	bytes.Buffer
	writes int
}

func (f *tornFile) Write(b []byte) (int, error) {
	f.writes++
	if f.writes == 1 {
		f.Buffer.Write(b[:len(b)/2])
		return len(b) / 2, errors.New("no space left on device")
	}
	return f.Buffer.Write(b)
}

func (f *tornFile) Sync() error { return nil }

func (f *tornFile) Close() error { return nil }

// TestJournalLatchesFailure: an append that wrote part of its line leaves a
// torn tail. Another append after it would make the torn line an interior
// one, which a reader rightly calls corruption, so every cleanup would
// refuse the journal. After one failed append, the journal takes no more.
func TestJournalLatchesFailure(t *testing.T) {
	f := &tornFile{}
	j := &journal{f: f}
	if err := j.add(entry{Op: opPut, Key: "a"}); err == nil {
		t.Fatal("the torn append reported success")
	}
	if err := j.add(entry{Op: opPut, Key: "b"}); err == nil {
		t.Error("an append after a torn one was accepted")
	}
	if f.writes != 1 {
		t.Errorf("%d writes reached the file, want 1", f.writes)
	}
}

// syncLog is a journal's file that keeps what it was given and the order
// of its writes and syncs; a handler of the fake reads it while the
// client waits.
type syncLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
	ops []string // "write" or "sync", in order
}

func (f *syncLog) Write(b []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ops = append(f.ops, "write")
	return f.buf.Write(b)
}

func (f *syncLog) Sync() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ops = append(f.ops, "sync")
	return nil
}

func (f *syncLog) Close() error { return nil }

// synced reports whether every line written so far was synced after it,
// and whether line is among them.
func (f *syncLog) synced(line string) (all, has bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	all = len(f.ops) > 0 && f.ops[len(f.ops)-1] == "sync"
	for i, op := range f.ops {
		if op == "write" && (i+1 == len(f.ops) || f.ops[i+1] != "sync") {
			all = false
		}
	}
	return all, strings.Contains(f.buf.String(), line)
}

// TestJournalSyncsEachLine: a write's intent is on the disk before its
// request is sent, and its outcome before the next one: the journal syncs
// each line it appends, its header's too. A run's journal is the file
// createJournal opens, synced as such (the other tests' unsynced wrapper is
// theirs).
func TestJournalSyncsEachLine(t *testing.T) {
	j, err := createJournal(filepath.Join(t.TempDir(), "run.journal"), "root/")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := j.f.(*os.File); !ok {
		t.Errorf("a run's journal writes to %T, not the file", j.f)
	}
	j.close()

	e := newEnv(t, quirks{})
	log := &syncLog{}
	if e.j, err = startJournal(log, e.r.root, e.stores[bucketStore], e.stores[versionsStore]); err != nil {
		t.Fatal(err)
	}
	e.r.j = e.j
	var early []string
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut {
			intent, _ := json.Marshal(entry{Store: bucketStore, Op: opPut, Key: key})
			if all, has := log.synced(string(intent)); !all || !has {
				early = append(early, fmt.Sprintf("%s (every line synced: %v, its intent written: %v)", key, all, has))
			}
		}
		return false
	})
	if _, err := e.writer("sync").plantKeys("a", "b"); err != nil {
		t.Fatal(err)
	}
	e.f.mu.Lock()
	defer e.f.mu.Unlock()
	if e.f.puts != 2 || len(early) > 0 {
		t.Errorf("%d PUTs; sent before their intent was synced: %v", e.f.puts, early)
	}
	if all, _ := log.synced(""); !all {
		t.Errorf("a line was not synced: %v", log.ops)
	}
}

// TestTornJournal: a run killed mid-write leaves a last line cut short.
// That line's write was never sent, so the rest of the journal stands; a
// bad line before the end is corruption, and an error.
func TestTornJournal(t *testing.T) {
	dir := t.TempDir()
	good := `{"store":"bucket","op":"put","key":"a"}` + "\n" + `{"store":"bucket","op":"acked","key":"a"}` + "\n"
	torn := dir + "/torn"
	if err := os.WriteFile(torn, []byte(good+`{"store":"buck`), 0o600); err != nil {
		t.Fatal(err)
	}
	es, err := readJournal(torn)
	if err != nil || len(es) != 2 {
		t.Errorf("a torn last line: %d entries, %v; want the 2 before it", len(es), err)
	}
	bad := dir + "/bad"
	if err := os.WriteFile(bad, []byte(`{"store":"buck`+"\n"+good), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readJournal(bad); err == nil {
		t.Error("a bad line before the end read as no error")
	}
}

// TestJournalLineFormat: a journal outlives the build that wrote it, and
// the cleanup command of another build reads it: each op is spelled as journals have
// always spelled it, and the legacy outcome op reads as acked.
func TestJournalLineFormat(t *testing.T) {
	f := &tornFile{writes: 1} // past its one failing write
	j := &journal{f: f}
	for _, e := range []entry{
		{Store: bucketStore, Op: opStore, Key: "http://h bucket b path-style"},
		{Store: bucketStore, Op: opPut, Key: "a"},
		{Store: bucketStore, Op: opAcked, Key: "a", VersionID: "v1"},
		{Store: versionsStore, Op: opDelete, Key: "b"},
		{Store: versionsStore, Op: opRefused, Key: "b"},
	} {
		if err := j.add(e); err != nil {
			t.Fatal(err)
		}
	}
	want := `{"store":"bucket","op":"store","key":"http://h bucket b path-style"}
{"store":"bucket","op":"put","key":"a"}
{"store":"bucket","op":"acked","key":"a","version_id":"v1"}
{"store":"versions","op":"delete","key":"b"}
{"store":"versions","op":"refused","key":"b"}
`
	if got := f.String(); got != want {
		t.Errorf("the journal reads\n%s\nwant\n%s", got, want)
	}
	p := t.TempDir() + "/legacy"
	if err := os.WriteFile(p, []byte(`{"store":"bucket","op":"version","key":"a","version_id":"v1"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if es, err := readJournal(p); err != nil || len(es) != 1 || es[0].Op != opAcked {
		t.Errorf("a legacy outcome reads as %+v, %v; want acked", es, err)
	}
}
