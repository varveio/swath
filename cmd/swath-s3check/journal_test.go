// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"os"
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
	e.f.put(e.f.buckets["other"], k, []byte("not the run's"), 0)
	e.f.mu.Unlock()
	es, err := readJournal(e.jpath)
	if err != nil {
		t.Fatal(err)
	}
	wrong := map[string]*store{"bucket": e.mk("bucket", "other"), "versions": e.stores["versions"]}
	left := cleanup(context.Background(), wrong, es)
	if len(e.f.buckets["other"].objs) == 0 {
		t.Error("the cleanup deleted from a bucket the journal's writes did not go to")
	}
	if len(left) == 0 {
		t.Error("the cleanup reported nothing left on the wrong bucket")
	}
	if left := cleanup(context.Background(), e.stores, es); len(left) > 0 {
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
	if err := j.add(entry{Op: "put", Key: "a"}); err == nil {
		t.Fatal("the torn append reported success")
	}
	if err := j.add(entry{Op: "put", Key: "b"}); err == nil {
		t.Error("an append after a torn one was accepted")
	}
	if f.writes != 1 {
		t.Errorf("%d writes reached the file, want 1", f.writes)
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
