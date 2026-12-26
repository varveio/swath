// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"bytes"
	"cmp"
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs/hdfstest"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/tree"
	"github.com/varveio/swath/reader/listing"
)

// emitted collects a walk's rows and the places it could not read, in key
// order.
type emitted struct {
	rows   []schema.Row[Entry]
	unread []listing.Unread
	walk   func(tree.FolderRange) error
}

func (e *emitted) Rows(rows []schema.Row[Entry]) error { e.rows = append(e.rows, rows...); return nil }
func (e *emitted) Child(r tree.FolderRange) error      { return e.walk(r) }
func (e *emitted) Unread(u listing.Unread)             { e.unread = append(e.unread, u) }

func (e *emitted) keys() []string {
	var keys []string
	for i := range e.rows {
		keys = append(keys, e.rows[i].Key)
	}
	return keys
}

// list walks root with short retries.
func list(t *testing.T, ctx context.Context, root string, opt Options) (*emitted, source.Report, error) {
	t.Helper()
	// A listing asks a NameNode that has answered again without end.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	opt.retry = objhttp.Retry{MaxAttempts: 4, BaseBackoff: time.Nanosecond, MaxBackoff: time.Nanosecond}
	o, err := Open(ctx, root, opt)
	if err != nil {
		return &emitted{}, source.Report{}, err
	}
	return walk(ctx, o)
}

func walk(ctx context.Context, o *Opened) (*emitted, source.Report, error) {
	out := &emitted{}
	out.walk = func(r tree.FolderRange) error { return o.Walker.Expand(ctx, r, out) }
	err := out.walk(o.Walker.Root())
	return out, o.Report(), err
}

func asUser(t *testing.T, name string) {
	t.Setenv(UserEnv, name)
	t.Setenv(TokenEnv, "")
}

func count(r source.Report, name string) int64 { return r.Stats.(*Stats).Counters.Value(name) }

// TestOrder: rows come in byte order of their keys, whatever the pages and
// the NameNode's own order of signed bytes, and every row holds what the
// NameNode said.
func TestOrder(t *testing.T) {
	asUser(t, "alice")
	paths := []string{"/a", "/a-b", "/a.b/", "/a.b/x", "/a!", "/dir/", "/dir/a/", "/dir/a/z", "/dir/a-", "/dir/a0", "/empty/", "/é/", "/é/ü", "/日本", "/😀", "/\uff5e", "/~",
		"/we ird%2F+?x;y&=#:/", "/we ird%2F+?x;y&=#:/%41"}
	var want []string
	for _, p := range paths {
		want = append(want, p[1:])
	}
	slices.Sort(want)
	for _, limit := range []int{1, 2, 1000} {
		ns := hdfstest.New()
		ns.Limit = limit
		ns.Add(paths...)
		got, rep, err := list(t, t.Context(), "hdfs://ns1", Options{NameNodes: []string{ns.NameNode(t, 0).URL}})
		if err != nil || !slices.Equal(got.keys(), want) {
			t.Fatalf("limit %d: %v\n got %q\nwant %q", limit, err, got.keys(), want)
		}
		if !rep.Coverage.Complete || rep.Coverage.Target != "hdfs://ns1" || !strings.HasPrefix(rep.Brief, "files=13 dirs=6 ") {
			t.Errorf("limit %d: coverage %+v, %s", limit, rep.Coverage, rep.Brief)
		}
		for _, r := range ns.Requests() {
			if r.Op != "LISTSTATUS_BATCH" || r.Query.Get("user.name") != "alice" {
				t.Errorf("request %+v", r)
			}
		}
	}
}

// TestRoot: a listing holds what is below its directory, under keys from
// the namespace's root, and no sibling with a longer name.
func TestRoot(t *testing.T) {
	asUser(t, "alice")
	ns := hdfstest.New()
	ns.Add("/a/", "/a/b/", "/a/b/f", "/a/bc", "/a/b.d/", "/f")
	ns.Put("/link", hdfstest.Status{Type: "SYMLINK", Symlink: "/a"})
	opt := Options{NameNodes: []string{ns.NameNode(t, 0).URL}}
	for _, root := range []string{"hdfs://ns1/a/b", "hdfs://ns1/a/b/"} {
		got, rep, err := list(t, t.Context(), root, opt)
		if err != nil || !slices.Equal(got.keys(), []string{"a/b/f"}) || rep.Coverage.Prefix != "a/b/" || rep.Coverage.Target != "hdfs://ns1/a/b/" {
			t.Errorf("%s: %q, %v, coverage %+v", root, got.keys(), err, rep.Coverage)
		}
	}
	for root, class := range map[string]objhttp.Class{"hdfs://ns1/gone": objhttp.ClassNotFound, "hdfs://ns1/f": objhttp.ClassUnsupported, "hdfs://ns1/link": objhttp.ClassUnsupported} {
		_, rep, err := list(t, t.Context(), root, opt)
		if objhttp.Label(err) != string(class) || rep.Coverage.Complete {
			t.Errorf("%s: %v (%s), complete %t; want %s", root, err, objhttp.Label(err), rep.Coverage.Complete, class)
		}
	}
	for _, root := range []string{"hdfs://", "hdfs:///a", "hdfs://a b/", "hdfs://u@ns/", "hdfs://ns1//a", "hdfs://ns1/a//b", "hdfs://ns1/a/../b", "hdfs://ns1/./a", "hdfs://ns1/\xff", "hdfs://ns1/a\x00", "s3://ns1/a"} {
		if ns, prefix, err := ParseURL(root); err == nil {
			t.Errorf("ParseURL(%q) = %q, %q", root, ns, prefix)
		}
	}
}

// TestRows: what a status becomes. The sticky bit is kept and the marks
// Hadoop 2 sets above it are not, an erasure-coded file has no replication,
// a directory no size and no access time, a symlink its target.
func TestRows(t *testing.T) {
	base := func(f func(*fileStatus)) *fileStatus {
		s := &fileStatus{PathSuffix: "n", Type: "FILE", Length: new(int64(7)), ModificationTime: new(int64(5)), AccessTime: 6, Permission: "644", Owner: "o", Group: "g", Replication: 3, FileID: 9}
		f(s)
		return s
	}
	common := Entry{Mtime: 5000, Atime: 6000, Mode: 0o644, Inode: 9, Owner: "o", Group: "g", Present: HasAtime | HasOwner | HasGroup}
	want := func(f func(*Entry)) Entry { e := common; f(&e); return e }
	for name, tc := range map[string]struct {
		in  *fileStatus
		key string
		out Entry
	}{
		"file": {base(func(*fileStatus) {}), "d/n", want(func(e *Entry) { e.Size, e.Repl = 7, 3; e.Present |= HasSize | HasReplication })},
		"erasure-coded": {base(func(s *fileStatus) { s.ECBit, s.Replication = true, 1 }), "d/n",
			want(func(e *Entry) { e.Size = 7; e.Present |= HasSize })},
		"no owner": {base(func(s *fileStatus) { s.Owner, s.Group = "", "" }), "d/n",
			want(func(e *Entry) {
				e.Size, e.Repl, e.Owner, e.Group = 7, 3, "", ""
				e.Present = HasSize | HasReplication | HasAtime
			})},
		"directory": {base(func(s *fileStatus) {
			s.Type, s.Length, s.AccessTime, s.Permission = "DIRECTORY", new(int64), 0, "11777"
		}), "d/n/",
			want(func(e *Entry) { e.Kind, e.Mode, e.Atime = KindDir, 0o1777, 0; e.Present &^= HasAtime })},
		"symlink": {base(func(s *fileStatus) { s.Type, s.Symlink, s.Length = "SYMLINK", "/t", new(int64) }), "d/n",
			want(func(e *Entry) { e.Kind, e.LinkTarget = KindSymlink, "/t"; e.Present |= HasSize | HasLink })},
	} {
		row, err := rowOf("d/", tc.in)
		if err != nil || row.Key != tc.key || row.Data != tc.out {
			t.Errorf("%s: %q %+v, %v; want %q %+v", name, row.Key, row.Data, err, tc.key, tc.out)
		}
	}
	for name, f := range map[string]func(*fileStatus){
		"type": func(s *fileStatus) { s.Type = "SOCKET" }, "permission": func(s *fileStatus) { s.Permission = "rwx" }, "no file ID": func(s *fileStatus) { s.FileID = 0 },
		"length": func(s *fileStatus) { s.Length = new(int64(-1)) }, "mtime": func(s *fileStatus) { s.ModificationTime = new(int64(1 << 62)) },
		"missing length": func(s *fileStatus) { s.Length = nil }, "missing mtime": func(s *fileStatus) { s.ModificationTime = nil }, "atime": func(s *fileStatus) { s.AccessTime = -1 << 63 },
	} {
		if row, err := rowOf("d/", base(f)); !errors.Is(err, source.ErrProtocol) {
			t.Errorf("a bad %s: %+v, %v", name, row, err)
		}
	}
}

// TestHostileNames: a NameNode's names are held to the importer's limits,
// and none leaves its directory.
func TestHostileNames(t *testing.T) {
	asUser(t, "alice")
	file := func(f func(*hdfstest.Status)) hdfstest.Status {
		s := hdfstest.Status{PathSuffix: "n", Type: "FILE", Permission: "644", FileID: 9}
		f(&s)
		return s
	}
	for name, tc := range map[string]struct {
		st   hdfstest.Status
		want error
	}{
		"longest name":   {file(func(s *hdfstest.Status) { s.PathSuffix = strings.Repeat("n", MaxPathBytes) }), nil},
		"longer name":    {file(func(s *hdfstest.Status) { s.PathSuffix = strings.Repeat("n", MaxPathBytes+1) }), source.ErrProtocol},
		"longest target": {file(func(s *hdfstest.Status) { s.Type, s.Symlink = "SYMLINK", strings.Repeat("n", MaxPathBytes) }), nil},
		"longer target":  {file(func(s *hdfstest.Status) { s.Type, s.Symlink = "SYMLINK", strings.Repeat("n", MaxPathBytes+1) }), source.ErrProtocol},
		"longer owner":   {file(func(s *hdfstest.Status) { s.Owner = strings.Repeat("n", MaxPathBytes+1) }), source.ErrProtocol},
		"slash":          {file(func(s *hdfstest.Status) { s.PathSuffix = "a/b" }), source.ErrProtocol},
		"parent":         {file(func(s *hdfstest.Status) { s.PathSuffix, s.Type = "..", "DIRECTORY" }), source.ErrProtocol},
		"self":           {file(func(s *hdfstest.Status) { s.PathSuffix, s.Type = "", "DIRECTORY" }), source.ErrProtocol},
		"NUL":            {file(func(s *hdfstest.Status) { s.PathSuffix = "a\x00" }), source.ErrProtocol},
	} {
		ns := hdfstest.New()
		ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool { hdfstest.Page(w, 0, tc.st); return true }
		got, _, err := list(t, t.Context(), "hdfs://ns1", Options{NameNodes: []string{ns.NameNode(t, 0).URL}})
		if !errors.Is(err, tc.want) || (tc.want == nil) != (len(got.rows) == 1) {
			t.Errorf("%s: %d rows, %.300v", name, len(got.rows), err)
		}
	}
	// A key past the limit, of names within theirs.
	st := &fileStatus{PathSuffix: "nn", Type: "FILE", Length: new(int64), ModificationTime: new(int64), Permission: "644", FileID: 9}
	if _, err := rowOf(strings.Repeat("d", MaxKey-3)+"/", st); err != nil {
		t.Errorf("a key of %d bytes: %.300v", MaxKey, err)
	}
	if _, err := rowOf(strings.Repeat("d", MaxKey-2)+"/", st); !errors.Is(err, source.ErrUnsupported) {
		t.Errorf("a key of %d bytes: %.300v", MaxKey+1, err)
	}
}

// TestNotUTF8: a name listed with U+FFFD is a row where the name finds the
// same inode, and stops the listing where it does not: WebHDFS replaced
// bytes, and the key would name nothing.
func TestNotUTF8(t *testing.T) {
	asUser(t, "alice")
	const name = "bad\uFFFD"
	for what, tc := range map[string]struct {
		put  *hdfstest.Status // what the listed spelling finds
		want error
		typ  string // as listed; "": put's
	}{
		"the name itself":            {&hdfstest.Status{Type: "FILE", FileID: 7}, nil, ""},
		"a symlink":                  {&hdfstest.Status{Type: "SYMLINK", Symlink: "/t", FileID: 7}, nil, ""},
		"a symlink listed as a file": {&hdfstest.Status{Type: "SYMLINK", Symlink: "/t", FileID: 7}, source.ErrUnsupported, "FILE"},
		"nothing":                    {nil, source.ErrUnsupported, ""},
		"another inode":              {&hdfstest.Status{Type: "FILE", FileID: 8}, source.ErrUnsupported, ""},
	} {
		ns := hdfstest.New()
		if tc.put != nil {
			ns.Put("/"+name, *tc.put)
		}
		typ := "FILE"
		if tc.put != nil {
			typ = cmp.Or(tc.typ, tc.put.Type)
		}
		ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool {
			if r.Op == "LISTSTATUS_BATCH" {
				hdfstest.Page(w, 0, hdfstest.Status{PathSuffix: name, Type: typ, Permission: "644", FileID: 7, Symlink: "/t"})
				return true
			}
			return false
		}
		got, rep, err := list(t, t.Context(), "hdfs://ns1", Options{NameNodes: []string{ns.NameNode(t, 0).URL}})
		if !errors.Is(err, tc.want) || (tc.want == nil) != slices.Equal(got.keys(), []string{name}) || count(rep, "hdfs.name_checks") != 1 {
			t.Errorf("%s: %q, %v, %d checks", what, got.keys(), err, count(rep, "hdfs.name_checks"))
		}
	}
}

// TestChanges: a directory that changes while it is paged is listed as its
// pages say, once a name; one deleted, or replaced, after its own row was
// listed leaves that row, is counted, and does not stop the listing.
func TestChanges(t *testing.T) {
	asUser(t, "alice")
	for name, tc := range map[string]struct {
		change   func(ns *hdfstest.Namespace)
		want     []string
		vanished int64
	}{
		"entries come and go": {func(ns *hdfstest.Namespace) { ns.Remove("/d/2"); ns.Remove("/d/3"); ns.Add("/d/0", "/d/5") }, []string{"d/", "d/1", "d/2", "d/4", "d/5", "e"}, 0},
		"deleted":             {func(ns *hdfstest.Namespace) { ns.Remove("/d") }, []string{"d/", "e"}, 1},
		"now a file":          {func(ns *hdfstest.Namespace) { ns.Remove("/d"); ns.Add("/d") }, []string{"d/", "e"}, 1},
		"now a symlink": {func(ns *hdfstest.Namespace) {
			ns.Remove("/d")
			ns.Put("/d", hdfstest.Status{Type: "SYMLINK", Symlink: "/e"})
		}, []string{"d/", "e"}, 1},
	} {
		ns := hdfstest.New()
		ns.Limit = 2
		ns.Add("/d/", "/d/1", "/d/2", "/d/3", "/d/4", "/e")
		ns.Fault = func(_ http.ResponseWriter, r hdfstest.Request) bool {
			if r.Path == "/d" && r.StartAfter == "2" {
				tc.change(ns)
			}
			return false
		}
		got, rep, err := list(t, t.Context(), "hdfs://ns1", Options{NameNodes: []string{ns.NameNode(t, 0).URL}})
		if err != nil || !slices.Equal(got.keys(), tc.want) || count(rep, "hdfs.vanished_dirs") != tc.vanished || !rep.Coverage.Complete || len(got.unread) != 0 {
			t.Errorf("%s: %q, %v, vanished %d, coverage %+v", name, got.keys(), err, count(rep, "hdfs.vanished_dirs"), rep.Coverage)
		}
	}
}

// TestDenied: a directory the user may not list keeps its row, is reported
// unread and leaves the listing incomplete; the root's refusal fails it.
// HttpFS sends the exception with HTTP 500.
func TestDenied(t *testing.T) {
	asUser(t, "bob")
	for _, status := range []int{http.StatusForbidden, http.StatusInternalServerError} {
		ns := hdfstest.New()
		ns.Add("/a/", "/locked/", "/locked/x", "/z")
		ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool {
			if r.Path == "/locked" {
				hdfstest.Exception(w, status, "AccessControlException", "Permission denied: user=bob, access=READ_EXECUTE")
				return true
			}
			return false
		}
		opt := Options{NameNodes: []string{ns.NameNode(t, 0).URL}}
		got, rep, err := list(t, t.Context(), "hdfs://ns1", opt)
		if err != nil || !slices.Equal(got.keys(), []string{"a/", "locked/", "z"}) {
			t.Fatalf("HTTP %d: %q, %v", status, got.keys(), err)
		}
		if len(got.unread) != 1 || string(got.unread[0].Key) != "locked/" || !errors.Is(got.unread[0].Reason, listing.ErrAuth) {
			t.Errorf("HTTP %d: unread %v", status, got.unread)
		}
		if rep.Coverage.Complete || rep.Coverage.Unreadable != 1 {
			t.Errorf("HTTP %d: coverage %+v", status, rep.Coverage)
		}
		if n := len(ns.Requests()); n != 3 {
			t.Errorf("HTTP %d: %d requests, want 3: a refusal is not asked again", status, n)
		}
		if _, _, err := list(t, t.Context(), "hdfs://ns1/locked", opt); objhttp.Label(err) != string(objhttp.ClassAccessDenied) || strings.Contains(err.Error(), "bob") {
			t.Errorf("HTTP %d: the root's refusal: %v", status, err)
		}
	}
}

// TestRestart: restarted after any key, the walk lists the rows after it,
// asks for no directory wholly before it, and reports its own coverage: the
// refused directory where it meets it, which is not before the key.
func TestRestart(t *testing.T) {
	asUser(t, "alice")
	ns := hdfstest.New()
	ns.Limit = 2
	ns.Add("/a!", "/a-b", "/a.b/", "/a.b/x", "/a/", "/a/b/", "/a/b/c", "/a/d", "/locked/", "/locked/y", "/z/", "/z/z/")
	ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool {
		if r.Path == "/locked" {
			hdfstest.Exception(w, http.StatusForbidden, "AccessControlException", "")
		}
		return r.Path == "/locked"
	}
	opt := Options{NameNodes: []string{ns.NameNode(t, 0).URL}}
	full, _, err := list(t, t.Context(), "hdfs://ns1", opt)
	if err != nil || len(full.rows) != 11 {
		t.Fatalf("%q, %v", full.keys(), err)
	}
	for i, after := range full.keys() {
		o, err := Open(t.Context(), "hdfs://ns1", opt)
		if err != nil {
			t.Fatal(err)
		}
		if err := o.Restart(after); err != nil {
			t.Fatal(err)
		}
		asked := len(ns.Requests())
		got, rep, err := walk(t.Context(), o)
		if err != nil || !slices.Equal(got.rows, full.rows[i+1:]) {
			t.Errorf("after %q: %q, %v; want %q", after, got.keys(), err, full.keys()[i+1:])
		}
		for _, r := range ns.Requests()[asked:] {
			if key := strings.TrimPrefix(r.Path+"/", "/"); key < after && !strings.HasPrefix(after, key) && key != "/" {
				t.Errorf("after %q: asked for %q", after, r.Path)
			}
		}
		var refused int64
		if after <= "locked/" {
			refused = 1
		}
		if cov := rep.Coverage; cov.StopReason != source.StopEndOfScope || cov.Unreadable != refused || cov.Complete != (refused == 0) {
			t.Errorf("after %q: coverage %+v, want %d unreadable", after, cov, refused)
		}
	}
	o, err := Open(t.Context(), "hdfs://ns1/a", opt)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Restart("z/"); err == nil {
		t.Error("restarted after a key outside the scope")
	}
	if o.Report().Coverage.Complete {
		t.Error("a walk not begun is complete")
	}
	if o.Ended(); !o.Report().Coverage.Complete {
		t.Error("a walk an earlier attempt ended is not complete")
	}
	// The identity a resume must match: the addresses, not the user.
	asUser(t, "bob")
	same, _ := Open(t.Context(), "hdfs://ns1/a/", opt)
	other, _ := Open(t.Context(), "hdfs://ns1/a/", Options{NameNodes: []string{"http://nn2.example.com:9870"}})
	if !reflect.DeepEqual(same.Identity(), o.Identity()) || reflect.DeepEqual(other.Identity(), o.Identity()) {
		t.Errorf("identities %+v, %+v, %+v", o.Identity(), same.Identity(), other.Identity())
	}
}

func standbyAnswer(w http.ResponseWriter) bool {
	hdfstest.Exception(w, http.StatusForbidden, "StandbyException", "Operation category READ is not supported in state standby")
	return true
}

// TestFailover: a standby, an observer that cannot serve the read, and a
// NameNode that does not answer send the listing to the next, also between
// two pages; a listing of standbys alone fails, never an empty directory.
func TestFailover(t *testing.T) {
	asUser(t, "alice")
	want := []string{"d/", "d/1", "d/2", "d/3", "e"}
	run := func(fault func(w http.ResponseWriter, r hdfstest.Request) bool, down bool) (*emitted, source.Report, error) {
		ns := hdfstest.New()
		ns.Limit, ns.Fault = 2, fault
		ns.Add("/d/", "/d/1", "/d/2", "/d/3", "/e")
		first, second := ns.NameNode(t, 0), ns.NameNode(t, 1)
		if down {
			first.Close()
		}
		return list(t, t.Context(), "hdfs://ns1", Options{NameNodes: []string{first.URL, second.URL}})
	}
	for name, tc := range map[string]struct {
		fault   func(w http.ResponseWriter, r hdfstest.Request) bool
		down    bool
		standby int64
	}{
		"the first is a standby": {func(w http.ResponseWriter, r hdfstest.Request) bool { return r.NameNode == 0 && standbyAnswer(w) }, false, 1},
		"it becomes one between pages": {func(w http.ResponseWriter, r hdfstest.Request) bool {
			return r.NameNode == 0 && r.StartAfter == "2" && standbyAnswer(w)
		}, false, 1},
		"an observer": {func(w http.ResponseWriter, r hdfstest.Request) bool {
			if r.NameNode == 0 {
				hdfstest.Exception(w, http.StatusForbidden, "ObserverRetryOnActiveException", "")
			}
			return r.NameNode == 0
		}, false, 0},
		"it is down": {nil, true, 0},
	} {
		got, rep, err := run(tc.fault, tc.down)
		if err != nil || !slices.Equal(got.keys(), want) || !rep.Coverage.Complete || count(rep, "hdfs.failovers") != 1 || count(rep, "hdfs.standby_answers") != tc.standby {
			t.Errorf("%s: %q, %v, failovers %d, standby answers %d", name, got.keys(), err, count(rep, "hdfs.failovers"), count(rep, "hdfs.standby_answers"))
		}
	}
	got, rep, err := run(func(w http.ResponseWriter, _ hdfstest.Request) bool { return standbyAnswer(w) }, false)
	if err == nil || !strings.Contains(err.Error(), "StandbyException") || len(got.rows) != 0 || rep.Coverage.Complete {
		t.Errorf("standbys alone: %q, %v, coverage %+v", got.keys(), err, rep.Coverage)
	}
}

// TestRetries: a busy NameNode and a passing failure are asked again; what
// asking again cannot change is not.
func TestRetries(t *testing.T) {
	asUser(t, "alice")
	for name, tc := range map[string]struct {
		status    int
		exception string
		class     objhttp.Class // of a listing that always gets it
		requests  int           // which that sends
	}{
		"retriable":     {403, "RetriableException", "", 4},
		"busy":          {503, "", objhttp.ClassThrottle, 4},
		"server":        {500, "IOException", "", 4},
		"no kerberos":   {401, "", objhttp.ClassAuth, 1},
		"token":         {403, "InvalidToken", objhttp.ClassAuth, 1},
		"forbidden":     {403, "", objhttp.ClassAccessDenied, 1},
		"redirect":      {307, "", "", 1},
		"old Hadoop":    {400, "IllegalArgumentException", objhttp.ClassUnsupported, 1},
		"odd exception": {404, "alice", "", 1},
	} {
		for _, once := range []bool{true, false} {
			ns := hdfstest.New()
			ns.Add("/a")
			var failed sync.Once
			ns.Fault = func(w http.ResponseWriter, _ hdfstest.Request) bool {
				fail := !once
				failed.Do(func() { fail = true })
				if fail {
					hdfstest.Exception(w, tc.status, tc.exception, "No enum constant GetOpParam.Op.LISTSTATUS_BATCH")
				}
				return fail
			}
			got, _, err := list(t, t.Context(), "hdfs://ns1", Options{NameNodes: []string{ns.NameNode(t, 0).URL}})
			if once && tc.requests > 1 {
				if err != nil || len(got.rows) != 1 {
					t.Errorf("%s once: %q, %v", name, got.keys(), err)
				}
				continue
			}
			if err == nil || tc.class != "" && objhttp.Label(err) != string(tc.class) || len(ns.Requests()) != tc.requests || strings.Contains(err.Error(), "alice") {
				t.Errorf("%s: %v (%s), %d requests, want %s, %d", name, err, objhttp.Label(err), len(ns.Requests()), tc.class, tc.requests)
			}
		}
	}
}

// TestNoPage: a 200 that is no page of a directory fails the listing; it is
// never an empty directory.
func TestNoPage(t *testing.T) {
	asUser(t, "alice")
	for _, body := range []string{"", "<html>log in</html>", "{}", "null", `{"DirectoryListing":{}}`, `{"DirectoryListing":{"partialListing":{"FileStatuses":{"FileStatus":[]}}}}`,
		`{"DirectoryListing":{"partialListing":{"FileStatuses":{}},"remainingEntries":0}}`, `{"DirectoryListing":{"partialListing":{"FileStatuses":{"FileStatus":[]}},"remainingEntries":3}}`} {
		ns := hdfstest.New()
		ns.Fault = func(w http.ResponseWriter, _ hdfstest.Request) bool { fmt.Fprint(w, body); return true }
		if _, rep, err := list(t, t.Context(), "hdfs://ns1", Options{NameNodes: []string{ns.NameNode(t, 0).URL}}); err == nil || rep.Coverage.Complete {
			t.Errorf("%q lists an empty directory", body)
		}
	}
}

// TestMalformedPageStops: a directory whose answer does not parse is asked
// again after the client's retries, and ends the listing once they are
// spent five times, though its NameNode would answer next; a busy one is
// asked again without end. So for the root, before anything has parsed.
func TestMalformedPageStops(t *testing.T) {
	defer keyrange.SetRequeueBackoff(time.Millisecond, time.Millisecond)()
	asUser(t, "alice")
	for _, tc := range []struct {
		path   string
		status int
		bad    int64 // list's client asks 4 times a round
		ends   bool
	}{
		{"/d", http.StatusOK, 16, false},
		{"/d", http.StatusOK, 20, true},
		{"/", http.StatusOK, 16, false},
		{"/", http.StatusOK, 20, true},
		{"/d", http.StatusServiceUnavailable, 28, false},
	} {
		ns := hdfstest.New()
		ns.Add("/d/", "/d/a")
		var asked atomic.Int64
		ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool {
			if r.Path != tc.path || asked.Add(1) > tc.bad {
				return false
			}
			w.WriteHeader(tc.status)
			fmt.Fprint(w, `{"DirectoryListing":`)
			return true
		}
		got, _, err := list(t, t.Context(), "hdfs://ns1", Options{NameNodes: []string{ns.NameNode(t, 0).URL}})
		if tc.ends {
			if !errors.Is(err, objhttp.ErrSyntax) || asked.Load() != tc.bad {
				t.Errorf("%+v: %v after %d requests, want the malformed answer's failure", tc, err, asked.Load())
			}
		} else if err != nil || !slices.Equal(got.keys(), []string{"d/", "d/a"}) || asked.Load() != tc.bad+1 {
			t.Errorf("%+v: %q, %v after %d requests, want every key", tc, got.keys(), err, asked.Load())
		}
	}
}

// TestBadPage: a page that breaks the listing's rules stops it, and is
// never taken for a directory that is gone or for one that is read.
func TestBadPage(t *testing.T) {
	asUser(t, "alice")
	page := func(left int, entries string) string {
		return fmt.Sprintf(`{"DirectoryListing":{"partialListing":{"FileStatuses":{"FileStatus":[%s]}},"remainingEntries":%d}}`, entries, left)
	}
	file := func(name string) string {
		return fmt.Sprintf(`{"pathSuffix":%q,"type":"FILE","length":0,"modificationTime":0,"permission":"644","fileId":9}`, name)
	}
	for name, answers := range map[string]map[string]string{ // by startAfter
		"an entry of nothing":       {"": page(0, "{}")},
		"negative remaining":        {"": page(-1, file("a"))},
		"the token's name again":    {"": page(1, file("b")), "b": page(0, file("b"))},
		"a name before the token":   {"": page(1, file("b")), "b": page(0, file("a"))},
		"not after in signed order": {"": page(1, file("a")), "a": page(0, file("é"))},
	} {
		ns := hdfstest.New()
		ns.Add("/d/")
		ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool {
			if r.Path == "/d" {
				fmt.Fprint(w, answers[r.StartAfter])
			}
			return r.Path == "/d"
		}
		got, rep, err := list(t, t.Context(), "hdfs://ns1", Options{NameNodes: []string{ns.NameNode(t, 0).URL}})
		if !errors.Is(err, source.ErrProtocol) || rep.Coverage.Complete || count(rep, "hdfs.vanished_dirs") != 0 {
			t.Errorf("%s: %q, %v, vanished %d", name, got.keys(), err, count(rep, "hdfs.vanished_dirs"))
		}
	}
}

// TestBodyLimit: an answer past maxBody is refused, not read whole.
func TestBodyLimit(t *testing.T) {
	asUser(t, "alice")
	ns := hdfstest.New()
	ns.Fault = func(w http.ResponseWriter, _ hdfstest.Request) bool {
		blank := bytes.Repeat([]byte(" "), 1<<20)
		for range maxBody>>20 + 1 {
			if _, err := w.Write(blank); err != nil {
				return true
			}
		}
		hdfstest.Page(w, 0)
		return true
	}
	if _, _, err := list(t, t.Context(), "hdfs://ns1", Options{NameNodes: []string{ns.NameNode(t, 0).URL}}); err == nil || len(ns.Requests()) != 1 {
		t.Errorf("%d requests, %v", len(ns.Requests()), err)
	}
}

// TestCancel: a canceled listing ends with its context's error while a
// request is in flight.
func TestCancel(t *testing.T) {
	asUser(t, "alice")
	ctx, cancel := context.WithCancel(t.Context())
	release := make(chan struct{})
	ns := hdfstest.New()
	ns.Add("/a/", "/a/x")
	ns.Fault = func(_ http.ResponseWriter, r hdfstest.Request) bool {
		if r.Path == "/a" {
			cancel()
			<-release
		}
		return false
	}
	nn := ns.NameNode(t, 0)
	t.Cleanup(func() { close(release) }) // before the server closes
	if _, rep, err := list(t, ctx, "hdfs://ns1", Options{NameNodes: []string{nn.URL}}); !errors.Is(err, context.Canceled) || rep.Coverage.Complete {
		t.Errorf("%v, coverage %+v", err, rep.Coverage)
	}
}

const secret = "TESTSECRETtoken+/="

// trusting is the trust of a listing of s, a TLS server.
func trusting(t *testing.T, s *httptest.Server) source.Trust {
	t.Helper()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return source.Trust{CABundle: ca}
}

// TestToken: a delegation token goes over https, in place of the user's
// name, and is refused with any plain http address before a request.
func TestToken(t *testing.T) {
	asUser(t, "alice")
	t.Setenv(TokenEnv, secret)
	ns := hdfstest.New()
	ns.Add("/a")
	plain, tls := ns.NameNode(t, 0), ns.TLSNameNode(t, 1)
	got, rep, err := list(t, t.Context(), "hdfs://ns1", Options{NameNodes: []string{tls.URL}, Trust: trusting(t, tls)})
	if err != nil || !slices.Equal(got.keys(), []string{"a"}) || rep.Stats.(*Stats).Authentication != "delegation_token" {
		t.Fatalf("%q, %v, stats %+v", got.keys(), err, rep.Stats)
	}
	if q := ns.Requests()[0].Query; q.Get("delegation") != secret || q.Has("user.name") {
		t.Errorf("query %v", q)
	}
	for _, nns := range [][]string{{plain.URL}, {tls.URL, plain.URL}} {
		_, _, err := list(t, t.Context(), "hdfs://ns1", Options{NameNodes: nns})
		if _, ok := errors.AsType[*objhttp.CredentialError](err); !ok || strings.Contains(err.Error(), secret) || len(ns.Requests()) != 1 {
			t.Errorf("%v: %v, %d requests", nns, err, len(ns.Requests()))
		}
	}
}

// TestRedirect: a redirect is not followed: its host gets neither a request
// nor the token, and the error does not quote where it led.
func TestRedirect(t *testing.T) {
	asUser(t, "alice")
	t.Setenv(TokenEnv, secret)
	var asked int
	other := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { asked++; hdfstest.Page(w, 0) }))
	t.Cleanup(other.Close)
	for _, to := range []string{other.URL + "/?delegation=" + url.QueryEscape(secret), "https://%zz" + secret} {
		ns := hdfstest.New()
		ns.Fault = func(w http.ResponseWriter, _ hdfstest.Request) bool {
			w.Header()["Location"] = []string{to}
			w.WriteHeader(http.StatusTemporaryRedirect)
			return true
		}
		tls := ns.TLSNameNode(t, 0)
		if _, _, err := list(t, t.Context(), "hdfs://ns1", Options{NameNodes: []string{tls.URL}, Trust: source.Trust{NoVerify: true}}); err == nil || asked != 0 || strings.Contains(err.Error(), "TESTSECRET") {
			t.Errorf("Location %q: %v, %d requests to its host", to, err, asked)
		}
	}
}

// TestSecrecy: neither the token nor the user is in an error, whatever a
// server answers, nor in one the watch is told of, nor in the report. (A
// user's name that a server sends in place of its status line or of a
// trailer is quoted: it is no secret.)
func TestSecrecy(t *testing.T) {
	var mu sync.Mutex
	var watched []error
	source.SetWatch(&source.Watch{
		Exchange: func(e source.Exchange) { mu.Lock(); watched = append(watched, e.Err); mu.Unlock() },
		Failed:   func(f source.Failed) { mu.Lock(); watched = append(watched, f.Cause); mu.Unlock() },
	})
	t.Cleanup(func() { source.SetWatch(nil) })
	raw := func(w http.ResponseWriter, answer string) {
		if c, _, err := w.(http.Hijacker).Hijack(); err == nil {
			fmt.Fprint(c, answer)
			c.Close()
		}
	}
	for _, env := range []string{TokenEnv, UserEnv} {
		t.Setenv(UserEnv, "")
		t.Setenv(TokenEnv, "")
		t.Setenv(env, secret)
		for name, fault := range map[string]func(w http.ResponseWriter, q url.Values){
			"exception": func(w http.ResponseWriter, q url.Values) {
				hdfstest.Exception(w, 403, "InvalidToken", "token "+q.Encode()+secret)
			},
			"exception name": func(w http.ResponseWriter, _ url.Values) { hdfstest.Exception(w, 403, secret, "") },
			"body":           func(w http.ResponseWriter, _ url.Values) { fmt.Fprint(w, "not JSON "+secret) },
			"status line":    func(w http.ResponseWriter, _ url.Values) { raw(w, "HTTP/1.1 "+secret+"\r\n\r\n") },
			"trailer": func(w http.ResponseWriter, _ url.Values) {
				raw(w, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n"+secret+"\r\n\r\n")
			},
			"trailer, escaped": func(w http.ResponseWriter, q url.Values) {
				raw(w, "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n"+q.Encode()+"\r\n\r\n")
			},
			"hang up": func(w http.ResponseWriter, _ url.Values) { panic(http.ErrAbortHandler) },
		} {
			if env == UserEnv && (name == "status line" || strings.HasPrefix(name, "trailer")) {
				continue
			}
			watched = nil
			ns := hdfstest.New()
			ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool { fault(w, r.Query); return true }
			tls := ns.TLSNameNode(t, 0)
			_, rep, err := list(t, t.Context(), "hdfs://ns1", Options{NameNodes: []string{tls.URL}, Trust: source.Trust{NoVerify: true}})
			said := fmt.Sprintf("%v %+v %+v; watched %v", err, rep, rep.Stats, watched)
			if err == nil || strings.Contains(said, "TESTSECRET") {
				t.Errorf("%s, %s: %s", env, name, said)
			}
		}
	}
}

// TestNameNodes: an address is an origin; one with credentials in it is
// refused without quoting it.
func TestNameNodes(t *testing.T) {
	asUser(t, "alice")
	for _, addr := range []string{"", "nn1:9870", "ftp://nn1", "hdfs://nn1:8020", "http://nn1:9870/webhdfs/v1", "http://user:TESTSECRET@nn1:9870", "http://nn1:9870/?user.name=TESTSECRET"} {
		if _, err := Open(t.Context(), "hdfs://ns1", Options{NameNodes: []string{addr}}); err == nil || strings.Contains(err.Error(), "TESTSECRET") {
			t.Errorf("%q: %v", addr, err)
		}
	}
	if _, err := Open(t.Context(), "hdfs://ns1", Options{}); err == nil {
		t.Error("a listing opens without a NameNode's address")
	}
}
