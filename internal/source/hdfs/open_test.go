// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs/webhdfs"
	"github.com/varveio/swath/internal/source/hdfs/webhdfstest"
	"github.com/varveio/swath/internal/source/objhttp"
)

type rowSink []schema.Row[Entry]

func (s *rowSink) Write(_ context.Context, rows [][]schema.Row[Entry]) error {
	for _, seg := range rows {
		*s = append(*s, seg...)
	}
	return nil
}

// list opens root on ns's NameNodes as user alice, restarted after after
// unless it is "", and walks it.
func list(t *testing.T, ns *webhdfstest.Namespace, root, after string, opt Options) (*Opened, []schema.Row[Entry], error) {
	t.Helper()
	if opt.NameNodes == nil {
		opt.NameNodes = ns.URLs()
	}
	opt.HTTPClient, opt.User = ns.Client(), "alice"
	o, err := Open(t.Context(), root, opt)
	if err != nil {
		return nil, nil, err
	}
	if after != "" {
		if err := o.Restart(after); err != nil {
			t.Fatal(err)
		}
	}
	prepared, err := o.Bound().Prepare(bind.Env{Order: order.Options{Workers: max(opt.Workers, 1), Budget: 1 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	var got rowSink
	_, err = prepared.Run(t.Context(), &got)
	return o, got, err
}

func keys(rows []schema.Row[Entry]) []string {
	var k []string
	for _, r := range rows {
		k = append(k, r.Key)
	}
	return k
}

// names are a directory's names that the NameNode's order (signed bytes)
// and the key order (unsigned) place apart, that sort around '/', and that
// a URL must carry encoded.
var names = []string{"é", "ÿ", "日本", "\U0001F600", "\x7f", "A", "a-b", "a.b", "a0", "semi;x", "pct%41", "plus+x", "q?x", "hash#x", "sp ace", "amp&x", "eq=x", "\ufffd"}

// namespace is a namespace holding names below /n, a directory a among
// them with a file and a subdirectory, an empty directory, and a symlink
// to a, and the keys of its rows in the key order.
func namespace(t *testing.T, nameNodes int) (*webhdfstest.Namespace, []string) {
	ns := webhdfstest.New(t, nameNodes)
	want := []string{"n/"}
	for _, n := range names {
		ns.Put("/n/"+n, webhdfstest.File(int64(len(n))))
		want = append(want, "n/"+n)
	}
	ns.Put("/n/a/x", webhdfstest.File(1))
	ns.Put("/n/a/sub/y", webhdfstest.File(2))
	ns.Put("/n/empty", webhdfstest.Dir())
	ns.Put("/n/link", webhdfstest.Symlink("/n/a"))
	want = append(want, "n/a/", "n/a/x", "n/a/sub/", "n/a/sub/y", "n/empty/", "n/link")
	slices.Sort(want)
	return ns, want
}

// TestList: a walk emits every entry once in key order, whatever order
// and pages the NameNode sends them in; it sends one LISTSTATUS_BATCH a
// page of each directory, user.name on each request, encodes every name
// byte by byte, and never follows a symlink (the fake answers a request
// through one UnresolvedPathException, as a NameNode does, which fails the
// walk) or enters a snapshot (the fake fails the test).
func TestList(t *testing.T) {
	for _, limit := range []int{1, 3, 1000} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			ns, want := namespace(t, 1)
			ns.LsLimit = limit
			o, rows, err := list(t, ns, "hdfs://emu", "", Options{Workers: 3})
			if err != nil {
				t.Fatal(err)
			}
			if got := keys(rows); !slices.Equal(got, want) {
				t.Fatalf("keys\n got %q\nwant %q", got, want)
			}
			// One page per limit entries of each directory, at least one.
			children := map[string]int{"/": 1, "/n": len(names) + 3, "/n/a": 2, "/n/a/sub": 1, "/n/empty": 0}
			pages := 0
			for _, n := range children {
				pages += max(1, (n+limit-1)/limit)
			}
			var lists, statuses, jmx int
			for _, r := range ns.Requests() {
				switch r.Op {
				case "LISTSTATUS_BATCH":
					lists++
				case "GETFILESTATUS":
					statuses++
				case "JMX":
					jmx++
					continue
				}
				if r.User != "alice" {
					t.Fatalf("request %+v without user.name alice", r)
				}
			}
			// The root's status, and the one name holding U+FFFD checked.
			if lists != pages || statuses != 2 || jmx != 1 {
				t.Fatalf("%d listings (want %d), %d statuses, %d JMX: %+v", lists, pages, statuses, jmx, ns.Requests())
			}
			r := o.Report()
			v := r.Stats.(*Stats).Counters.Value
			if !r.Coverage.Complete || v("tree.dirs") != 4 || v("hdfs.replacement_char_checks") != 1 || v("attempts") != int64(len(ns.Requests())) ||
				r.Coverage.Target != "hdfs://emu" || *r.Coverage.VanishedDirs != 0 || o.Listed() != int64(len(want)) {
				t.Fatalf("report %+v %s", r.Coverage, r.Brief)
			}
		})
	}
}

// TestListScope: a directory's listing holds its subtree, keyed from the
// namespace root, without the directory's own row, and records the same
// source and scope as an import of that directory.
func TestListScope(t *testing.T) {
	ns, want := namespace(t, 1)
	o, rows, err := list(t, ns, "hdfs://emu/n/a", "", Options{})
	if err != nil {
		t.Fatal(err)
	}
	want = slices.DeleteFunc(want, func(k string) bool { return !strings.HasPrefix(k, "n/a/") || k == "n/a/" })
	if got := keys(rows); !slices.Equal(got, want) {
		t.Fatalf("keys %q, want %q", got, want)
	}
	loc, cov := o.Locator(), o.Report().Coverage
	if loc != (source.Locator{Kind: "hdfs", Root: "hdfs://emu/n/a/", Container: "emu"}) || cov.Prefix != "n/a/" || !cov.Complete {
		t.Fatalf("locator %+v, coverage %+v", loc, cov)
	}
}

// TestRestart: a walk restarted after any key it emits, or a key between
// two, emits exactly what the uninterrupted walk emits after it: the
// directories on the path to the key are walked without their rows.
func TestRestart(t *testing.T) {
	ns, want := namespace(t, 1)
	ns.LsLimit = 2
	for _, k := range want {
		for _, after := range []string{k, k + "\x00"} {
			_, rows, err := list(t, ns, "hdfs://emu", after, Options{Workers: 2})
			if err != nil {
				t.Fatal(err)
			}
			at, _ := slices.BinarySearch(want, after+"\x00")
			if got := keys(rows); !slices.Equal(got, want[at:]) {
				t.Fatalf("after %+q:\n got %q\nwant %q", after, got, want[at:])
			}
		}
	}
}

// TestListChanges: between two pages of a directory, an entry added after
// the cursor is listed, one added before it is not, and one already listed
// and then removed stays listed: every entry present throughout is listed
// exactly once.
func TestListChanges(t *testing.T) {
	ns := webhdfstest.New(t, 1)
	ns.LsLimit = 2
	for _, n := range []string{"b", "d", "f", "h"} {
		ns.Put("/c/"+n, webhdfstest.File(1))
	}
	ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
		if r.Op == "LISTSTATUS_BATCH" && r.Path == "/c" && r.StartAfter == "d" {
			ns.Put("/c/a", webhdfstest.File(1))
			ns.Put("/c/g", webhdfstest.File(1))
			ns.Remove("/c/b")
		}
		return nil
	}
	_, rows, err := list(t, ns, "hdfs://emu/c/", "", Options{})
	if want := []string{"c/b", "c/d", "c/f", "c/g", "c/h"}; err != nil || !slices.Equal(keys(rows), want) {
		t.Fatalf("keys %q, %v, want %q", keys(rows), err, want)
	}
}

// TestVanished: a directory gone when its first or a later page is asked,
// or replaced by a file, ends there, its rows already read standing; the
// listing is complete and counts them.
func TestVanished(t *testing.T) {
	ns := webhdfstest.New(t, 1)
	ns.LsLimit = 2
	for _, p := range []string{"/v/first/x", "/v/later/1", "/v/later/2", "/v/later/3", "/v/replaced/x", "/v/z"} {
		ns.Put(p, webhdfstest.File(1))
	}
	ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
		switch {
		case r.Op != "LISTSTATUS_BATCH":
		case r.Path == "/v/first":
			ns.Remove("/v/first")
		case r.Path == "/v/later" && r.StartAfter == "2":
			ns.Remove("/v/later")
		case r.Path == "/v/replaced":
			ns.Remove("/v/replaced")
			ns.Put("/v/replaced", webhdfstest.File(7))
		}
		return nil
	}
	o, rows, err := list(t, ns, "hdfs://emu/v", "", Options{})
	if want := []string{"v/first/", "v/later/", "v/later/1", "v/later/2", "v/replaced/", "v/z"}; err != nil || !slices.Equal(keys(rows), want) {
		t.Fatalf("keys %q, %v, want %q", keys(rows), err, want)
	}
	r := o.Report()
	v := r.Stats.(*Stats).Counters.Value
	if !r.Coverage.Complete || v("hdfs.vanished_dirs") != 2 || v("hdfs.replaced_dirs") != 1 || *r.Coverage.VanishedDirs != 3 || v("tree.markers") != 0 {
		t.Fatalf("coverage %+v, %s", r.Coverage, r.Brief)
	}
}

// TestOpenRefusals: a root that is missing (not_found) or is a file, a
// NameNode address that is not http(s)://HOST:PORT, and NameNodes of two
// namespaces are refused before any listing.
func TestOpenRefusals(t *testing.T) {
	ns := webhdfstest.New(t, 2)
	ns.Put("/f", webhdfstest.File(1))
	ns.Put("/link", webhdfstest.Symlink("/f"))
	for _, c := range []struct {
		root      string
		nameNodes []string
		label     string
		want      string
	}{
		{"hdfs://emu/missing", nil, "not_found", "does not exist"},
		{"hdfs://emu/f", nil, "unsupported", "not a directory"},
		{"hdfs://emu/link", nil, "unsupported", "symbolic link"},
		{"hdfs://emu/link/x", nil, "unsupported", "symbolic link"},
		{"hdfs://emu", []string{"nn1.example.com:9870"}, "unsupported", "http(s)://HOST:PORT"},
		{"hdfs://emu", []string{"http://nn1.example.com"}, "unsupported", "http(s)://HOST:PORT"},
		{"hdfs://emu", []string{"http://u@nn1.example.com:9870"}, "unsupported", "http(s)://HOST:PORT"},
		{"hdfs://emu", []string{"http://nn1.example.com:9870/webhdfs"}, "unsupported", "http(s)://HOST:PORT"},
		{"hdfs://emu", []string{"http://nn1.example.com:9870", "http://nn1.example.com:9870/"}, "unsupported", "twice"},
		{"hdfs://emu", []string{}, "unsupported", "no NameNode"},
	} {
		_, _, err := list(t, ns, c.root, "", Options{NameNodes: c.nameNodes})
		if err == nil || objhttp.Label(err) != c.label || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s %q: %v (%s), want %s saying %q", c.root, c.nameNodes, err, objhttp.Label(err), c.label, c.want)
		}
	}
	ns.NameNode(1).BlockPool = "BP-other"
	if _, _, err := list(t, ns, "hdfs://emu", "", Options{}); !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), "different namespaces") {
		t.Errorf("two block pools: %v", err)
	}
}

// TestNameNodeAddressRedacted: a refused NameNode address is quoted
// without its user information or query, which may hold a secret.
func TestNameNodeAddressRedacted(t *testing.T) {
	for _, a := range []string{"https://alice:secret@nn1.example.com:9871", "https://nn1.example.com:9871/?token=secret", "http://alice:secret@nn1:port"} {
		if _, err := ParseNameNodes([]string{a}); err == nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("%s: %v", a, err)
		}
	}
}

// TestReplacementChar: a name holding U+FFFD is checked by one
// GETFILESTATUS: the listed inode's is a genuine name; another inode's, or
// none, is a name that is not UTF-8, and stops the run (unsupported).
func TestReplacementChar(t *testing.T) {
	for _, c := range []struct {
		name  string
		fault func(*webhdfstest.Namespace)
		err   bool
	}{
		{"genuine", func(*webhdfstest.Namespace) {}, false},
		{"another inode", func(ns *webhdfstest.Namespace) { ns.Put("/r/x\ufffd", webhdfstest.File(1)) }, true},
		{"none", func(ns *webhdfstest.Namespace) { ns.Remove("/r/x\ufffd") }, true},
	} {
		ns := webhdfstest.New(t, 1)
		ns.Put("/r/x\ufffd", webhdfstest.File(1))
		ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
			if r.Op == "GETFILESTATUS" && r.Path == "/r/x\ufffd" {
				c.fault(ns)
			}
			return nil
		}
		o, rows, err := list(t, ns, "hdfs://emu/r/", "", Options{})
		if c.err {
			if !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), "not UTF-8") || len(rows) != 0 {
				t.Errorf("%s: %q, %v", c.name, keys(rows), err)
			}
			continue
		}
		if err != nil || !slices.Equal(keys(rows), []string{"r/x\ufffd"}) || o.Report().Stats.(*Stats).Counters.Value("hdfs.replacement_char_checks") != 1 {
			t.Errorf("%s: %q, %v", c.name, keys(rows), err)
		}
	}
}

// TestReplacementCharSymlink: a symbolic link listed with U+FFFD is
// checked by its own status, which GETFILESTATUS does not give.
func TestReplacementCharSymlink(t *testing.T) {
	ns := webhdfstest.New(t, 1)
	ns.Put("/r/x\ufffd", webhdfstest.Symlink("/r"))
	if _, rows, err := list(t, ns, "hdfs://emu/r/", "", Options{}); err != nil || !slices.Equal(keys(rows), []string{"r/x\ufffd"}) {
		t.Errorf("%q, %v", keys(rows), err)
	}
}

// TestOrder: a page that is not in the NameNode's order (signed bytes)
// stops the run (protocol).
func TestOrder(t *testing.T) {
	ns := webhdfstest.New(t, 1)
	ns.Unsigned, ns.LsLimit = true, 2
	for _, n := range []string{"a", "b", "é"} {
		ns.Put("/o/"+n, webhdfstest.File(1))
	}
	_, _, err := list(t, ns, "hdfs://emu/o/", "", Options{})
	if !errors.Is(err, source.ErrProtocol) || !strings.Contains(err.Error(), "not in the NameNode's order") {
		t.Fatalf("unsigned pages: %v", err)
	}
}

// TestFailover: a standby answer moves reads to the next NameNode, where
// they stay; a refused connection moves them on again. The namespace is a
// chain of directories, each listed after its parent.
func TestFailover(t *testing.T) {
	ns := webhdfstest.New(t, 2)
	ns.Put("/a/b/c/x", webhdfstest.File(1))
	ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
		switch {
		case r.Op == "LISTSTATUS_BATCH" && r.Path == "/" && r.NameNode == 0: // NN0 fails over to NN1
			ns.SetState(0, webhdfs.StateStandby)
			ns.SetState(1, webhdfs.StateActive)
		case r.Op == "LISTSTATUS_BATCH" && r.Path == "/a": // NN1 goes down; NN0 is active again
			ns.SetState(0, webhdfs.StateActive)
			ns.SetDown(1, true)
		}
		return nil
	}
	o, rows, err := list(t, ns, "hdfs://emu", "", Options{Workers: 1})
	if want := []string{"a/", "a/b/", "a/b/c/", "a/b/c/x"}; err != nil || !slices.Equal(keys(rows), want) {
		t.Fatalf("keys %q, %v", keys(rows), err)
	}
	var served []string
	for _, r := range ns.Requests() {
		if r.Op == "LISTSTATUS_BATCH" {
			served = append(served, fmt.Sprint(r.NameNode, r.Path))
		}
	}
	// The connection NN1 refused for /a/b is no request it received.
	if want := []string{"0/", "1/", "1/a", "0/a/b", "0/a/b/c"}; !slices.Equal(served, want) {
		t.Fatalf("listings %q, want %q", served, want)
	}
	v := o.Report().Stats.(*Stats).Counters.Value
	if v("hdfs.standby_answers") != 1 || v("hdfs.failovers") != 2 || v("retries") != 2 {
		t.Fatalf("standby %d, failovers %d, retries %d", v("hdfs.standby_answers"), v("hdfs.failovers"), v("retries"))
	}
}

// TestAnswers: a RetriableException is asked again, without counting a
// throttle; a refused permission stops the run (access_denied), and so do
// a refused authentication (auth) and a NameNode without LISTSTATUS_BATCH
// (unsupported).
func TestAnswers(t *testing.T) {
	for _, c := range []struct {
		answer webhdfstest.Answer
		label  string
	}{
		{webhdfstest.Answer{Status: http.StatusForbidden, Exception: "RetriableException"}, ""},
		{webhdfstest.Answer{Status: http.StatusForbidden, Exception: "AccessControlException", Message: "Permission denied"}, "access_denied"},
		{webhdfstest.Answer{Status: http.StatusUnauthorized}, "auth"},
		{webhdfstest.Answer{Status: http.StatusBadRequest, Exception: "IllegalArgumentException", Message: `Invalid value for webhdfs parameter "op": LISTSTATUS_BATCH`}, "unsupported"},
	} {
		ns := webhdfstest.New(t, 1)
		ns.Put("/d/x", webhdfstest.File(1))
		sent := false
		ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
			if r.Op == "LISTSTATUS_BATCH" && r.Path == "/d" && !sent {
				sent = true
				return &c.answer
			}
			return nil
		}
		o, rows, err := list(t, ns, "hdfs://emu", "", Options{Workers: 1})
		if c.label == "" {
			v := o.Report().Stats.(*Stats).Counters.Value
			if err != nil || len(rows) != 2 || v("hdfs.retriable_answers") != 1 || v("retries") != 1 || v("throttles") != 0 {
				t.Errorf("%s: %q, %v, %s", c.answer.Exception, keys(rows), err, o.Report().Brief)
			}
			continue
		}
		if objhttp.Label(err) != c.label {
			t.Errorf("%d %s: %v (%s), want %s", c.answer.Status, c.answer.Exception, err, objhttp.Label(err), c.label)
		}
	}
}

// TestNameNodesUnread: NameNodes whose JMX does not answer leave the
// listing without roles or block pool, with a warning; it lists all the
// same.
func TestNameNodesUnread(t *testing.T) {
	ns := webhdfstest.New(t, 1)
	ns.Put("/x", webhdfstest.File(1))
	ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
		if r.Op == "JMX" {
			return &webhdfstest.Answer{Status: http.StatusForbidden}
		}
		return nil
	}
	var warned []string
	o, rows, err := list(t, ns, "hdfs://emu", "", Options{Warn: func(code, _ string) { warned = append(warned, code) }})
	if err != nil || len(rows) != 1 || !slices.Equal(warned, []string{source.WarnNameNodesUnread}) {
		t.Fatalf("%q, %v, warned %q", keys(rows), err, warned)
	}
	if id := o.Identity(); id.Fields[1] != (source.IdentityField{Name: "blockpool"}) {
		t.Fatalf("identity %+v", id)
	}
}

// TestRouting: reads go to the first observer when Probe finds no active
// NameNode, not to one that did not answer, and never to one that cannot
// be reached; an "active" NameNode that answers
// ObserverRetryOnActiveException has become an observer, and reads move
// on.
func TestRouting(t *testing.T) {
	served := func(ns *webhdfstest.Namespace) string {
		var s string
		for _, r := range ns.Requests() {
			if r.Op != "JMX" {
				s += fmt.Sprint(r.NameNode)
			}
		}
		return s
	}
	t.Run("no active", func(t *testing.T) {
		ns := webhdfstest.New(t, 3)
		ns.SetState(0, webhdfs.StateStandby)
		ns.SetState(1, webhdfs.StateActive)
		ns.SetState(2, webhdfs.StateObserver)
		ns.Put("/a/x", webhdfstest.File(1))
		ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
			if r.Op == "JMX" && r.NameNode == 1 {
				return &webhdfstest.Answer{Status: http.StatusInternalServerError}
			}
			return nil
		}
		_, rows, err := list(t, ns, "hdfs://emu", "", Options{Workers: 1})
		if err != nil || len(rows) != 2 || strings.Trim(served(ns), "2") != "" {
			t.Fatalf("%q, %v; NameNodes %s", keys(rows), err, served(ns))
		}
	})
	t.Run("unreachable first", func(t *testing.T) {
		ns := webhdfstest.New(t, 2)
		ns.SetDown(0, true)
		ns.SetState(1, webhdfs.StateObserver)
		ns.Put("/a/x", webhdfstest.File(1))
		o, rows, err := list(t, ns, "hdfs://emu", "", Options{Workers: 1})
		if err != nil || len(rows) != 2 {
			t.Fatalf("%q, %v", keys(rows), err)
		}
		if v := o.Report().Stats.(*Stats).Counters.Value; v("retries") != 0 || v("hdfs.failovers") != 0 {
			t.Fatalf("an unreachable NameNode was read: retries %d, failovers %d", v("retries"), v("hdfs.failovers"))
		}
	})
	t.Run("demoted", func(t *testing.T) {
		ns := webhdfstest.New(t, 2)
		ns.SetState(1, webhdfs.StateStandby)
		ns.Put("/a/x", webhdfstest.File(1))
		demoted := false
		ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
			if r.Op == "LISTSTATUS_BATCH" && r.Path == "/" && !demoted {
				demoted = true
				ns.SetState(0, webhdfs.StateObserver)
				ns.SetState(1, webhdfs.StateActive)
			}
			if r.Op != "JMX" && r.NameNode == 0 && demoted {
				return &webhdfstest.Answer{Status: http.StatusForbidden, Exception: "ObserverRetryOnActiveException"}
			}
			return nil
		}
		_, rows, err := list(t, ns, "hdfs://emu", "", Options{Workers: 1})
		if err != nil || len(rows) != 2 || served(ns) != "0011" {
			t.Fatalf("%q, %v; NameNodes %s", keys(rows), err, served(ns))
		}
	})
}

// TestLoneNameNode: the address of an observer alone lists through it,
// as an operator who wants reads off the active NameNode gives it; a
// standby alone, which can answer no read, is refused at open.
func TestLoneNameNode(t *testing.T) {
	ns := webhdfstest.New(t, 1)
	ns.Put("/a/x", webhdfstest.File(1))
	ns.SetState(0, webhdfs.StateObserver)
	if _, rows, err := list(t, ns, "hdfs://emu", "", Options{Workers: 1}); err != nil || len(rows) != 2 {
		t.Fatalf("an observer: %q, %v", keys(rows), err)
	}
	ns.SetState(0, webhdfs.StateStandby)
	before := len(ns.Requests())
	_, _, err := list(t, ns, "hdfs://emu", "", Options{Workers: 1})
	if !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), "standby") || len(ns.Requests()) != before+1 {
		t.Fatalf("a standby: %v after %d requests", err, len(ns.Requests())-before)
	}
}

// TestNotUTF8Order: a name that is not UTF-8, which WebHDFS writes with
// U+FFFD and so out of the NameNode's order, is refused as not UTF-8
// (unsupported), not as a page out of order (protocol).
func TestNotUTF8Order(t *testing.T) {
	ns := webhdfstest.New(t, 1)
	ns.Put("/d/\U00010000", webhdfstest.File(1)) // F0 90 80 80: before F8, signed
	ns.Put("/d/\xf8", webhdfstest.File(1))       // sent as U+FFFD (EF BF BD): before F0, signed
	_, _, err := list(t, ns, "hdfs://emu/d/", "", Options{})
	if !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), "not UTF-8") {
		t.Fatalf("%v", err)
	}
}

// TestLongKey: a key of MaxKey bytes, deeper than any path HDFS creates,
// which a rename of an ancestor can leave, is listed; a longer one fails
// the walk, unsupported, naming its inode and length, not the key.
func TestLongKey(t *testing.T) {
	ns := webhdfstest.New(t, 1)
	dir := strings.Repeat("/"+strings.Repeat("a", 1023), MaxKey/1024)
	ns.Put(dir, webhdfstest.Dir())
	_, rows, err := list(t, ns, "hdfs://emu", "", Options{Workers: 1})
	if err != nil || len(rows) != MaxKey/1024 || len(rows[len(rows)-1].Key) != MaxKey {
		t.Fatalf("%d rows, %v", len(rows), err)
	}
	f := webhdfstest.File(1)
	f.FileID = 99999
	ns.Put(dir+"/f", f)
	_, _, err = list(t, ns, "hdfs://emu", "", Options{Workers: 1})
	want := fmt.Sprintf("inode 99999: a key of %d bytes", MaxKey+1)
	if !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "aaa") {
		t.Fatalf("%v: want a key past MaxKey refused, saying %q", err, want)
	}
}

// TestOpenCanceled: a stop while the NameNodes are asked their roles ends
// Open with it, and warns of nothing.
func TestOpenCanceled(t *testing.T) {
	ns := webhdfstest.New(t, 1)
	ctx, cancel := context.WithCancel(t.Context())
	ns.Fault = func(webhdfstest.Request) *webhdfstest.Answer {
		cancel()
		return &webhdfstest.Answer{Status: http.StatusServiceUnavailable}
	}
	var warned []string
	_, err := Open(ctx, "hdfs://emu", Options{NameNodes: ns.URLs(), HTTPClient: ns.Client(), Warn: func(code, _ string) { warned = append(warned, code) }})
	if !errors.Is(err, context.Canceled) || len(warned) != 0 {
		t.Fatalf("%v, warned %q", err, warned)
	}
}

// TestIncompletePage: an answer that does not name a page's entries ([]
// for none) and how many remain, or says fewer than none remain, is no
// page: the walk fails rather than end the directory there.
func TestIncompletePage(t *testing.T) {
	for _, body := range []string{
		`{"DirectoryListing":{}}`,
		`{"DirectoryListing":{"partialListing":{"FileStatuses":{"FileStatus":null}},"remainingEntries":0}}`,
		`{"DirectoryListing":{"partialListing":{"FileStatuses":{"FileStatus":[]}}}}`,
		`{"DirectoryListing":{"partialListing":{"FileStatuses":{"FileStatus":[{"pathSuffix":"a","type":"FILE","permission":"644"}]}},"remainingEntries":-1}}`,
	} {
		t.Run(body, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ns := webhdfstest.New(t, 1)
				ns.Put("/d/x", webhdfstest.File(1))
				ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
					if r.Op == "LISTSTATUS_BATCH" && r.Path == "/d" {
						return &webhdfstest.Answer{Status: http.StatusOK, Body: body}
					}
					return nil
				}
				if _, rows, err := list(t, ns, "hdfs://emu", "", Options{Workers: 1}); !errors.Is(err, objhttp.ErrSyntax) {
					t.Errorf("%q, %v", keys(rows), err)
				}
			})
		})
	}
}

// TestMalformedThenEmpty: an answer whose body is not a page is asked
// again; a later answer without a page is not taken for an empty one,
// whatever the first left decoded.
func TestMalformedThenEmpty(t *testing.T) {
	ns := webhdfstest.New(t, 1)
	ns.Put("/d/x", webhdfstest.File(1))
	bodies := []string{`{"DirectoryListing":{"remainingEntries":"bad"}}`, `{}`}
	ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
		if r.Op == "LISTSTATUS_BATCH" && r.Path == "/d" && len(bodies) > 0 {
			a := &webhdfstest.Answer{Status: http.StatusOK, Body: bodies[0]}
			bodies = bodies[1:]
			return a
		}
		return nil
	}
	_, rows, err := list(t, ns, "hdfs://emu", "", Options{Workers: 1})
	if err != nil || !slices.Equal(keys(rows), []string{"d/", "d/x"}) {
		t.Fatalf("%q, %v", keys(rows), err)
	}
}
