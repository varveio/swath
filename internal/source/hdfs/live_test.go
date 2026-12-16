// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs/webhdfs"
	"github.com/varveio/swath/internal/source/hdfs/webhdfstest"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// openLive opens ns's namespace as a live source as user alice.
func openLive(t *testing.T, ns *webhdfstest.Namespace) (*Live, *live.Source) {
	t.Helper()
	l, err := OpenLive(t.Context(), "emu", Options{NameNodes: ns.URLs(), HTTPClient: ns.Client(), User: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	return l, live.NewBucketSource(l, nil)
}

// TestLivePages: a directory's pages, whatever their size, are its
// children in key order, each once, directories keyed with a "/", as the
// walk lists them; NameNode pages of two entries are read whole for each.
// A prefix that is no directory's key, a directory that is not there and
// a file are refused.
func TestLivePages(t *testing.T) {
	ns, want := namespace(t, 1)
	ns.LsLimit = 2
	_, src := openLive(t, ns)
	var children []string
	for _, k := range want {
		if rest, ok := strings.CutPrefix(k, "n/"); ok && rest != "" && !strings.Contains(strings.TrimSuffix(rest, "/"), "/") {
			children = append(children, k)
		}
	}
	for _, limit := range []int{1, 3, 1000} {
		var got []string
		req := listing.PageRequest{Prefix: []byte("n/"), Limit: limit}
		for {
			page, err := src.Page(t.Context(), req)
			if err != nil {
				t.Fatalf("limit %d: %v", limit, err)
			}
			for _, e := range page.Entries {
				got = append(got, string(e.Key))
				if (e.Kind == listing.KindDir) != strings.HasSuffix(string(e.Key), "/") || e.Inode == nil || e.LastModified == nil {
					t.Errorf("limit %d: entry %+v", limit, e)
				}
			}
			if page.Next == "" {
				break
			}
			req.Token = page.Next
		}
		if !slices.Equal(got, children) {
			t.Errorf("limit %d: %q, want %q", limit, got, children)
		}
	}
	for prefix, want := range map[string]error{"n/a": listing.ErrInvalidRequest, "n//": listing.ErrInvalidRequest, "none/": listing.ErrNotFound, "n/a/x/": listing.ErrNotDirectory, "n/link/": listing.ErrNotDirectory, "n/link/sub/": listing.ErrNotFound} {
		if _, err := src.Page(t.Context(), listing.PageRequest{Prefix: []byte(prefix), Limit: 10}); !errors.Is(err, want) {
			t.Errorf("prefix %q: %v, want %v", prefix, err, want)
		}
	}
}

// TestLiveLookup: a key names an entry of any kind, a key ending in "/" a
// directory only; a NameNode that cannot answer leaves it unknown. A
// symbolic link, dangling or not, is a symlink entry, and a key through
// one is absent: the NameNode resolves no link, and a listing names none
// below one.
func TestLiveLookup(t *testing.T) {
	ns, _ := namespace(t, 1)
	ns.Put("/n/dangling", webhdfstest.Symlink("/none"))
	_, src := openLive(t, ns)
	for _, c := range []struct {
		key, entry string
		state      listing.LookupState
	}{
		{"n/a", "n/a/", listing.LookupPresent},
		{"n/a/", "n/a/", listing.LookupPresent},
		{"n/a/x", "n/a/x", listing.LookupPresent},
		{"n/a/x/", "", listing.LookupAbsent},
		{"n/none", "", listing.LookupAbsent},
		{"n/�", "n/�", listing.LookupPresent},
		{"n/link", "n/link", listing.LookupPresent},
		{"n/dangling", "n/dangling", listing.LookupPresent},
		{"n/link/", "", listing.LookupAbsent},
		{"n/link/x", "", listing.LookupAbsent},
	} {
		r, err := src.Lookup(t.Context(), []byte(c.key))
		if err != nil || r.State != c.state || c.entry != "" && string(r.Entry.Key) != c.entry {
			t.Errorf("%q: %+v, %v", c.key, r, err)
		}
		if strings.Contains(c.entry, "link") || strings.Contains(c.entry, "dangling") {
			if r.Entry == nil || r.Entry.Kind != listing.KindSymlink {
				t.Errorf("%q: %+v, want a symlink", c.key, r.Entry)
			}
		}
	}
	ns.Fault = func(webhdfstest.Request) *webhdfstest.Answer {
		return &webhdfstest.Answer{Status: http.StatusForbidden, Exception: "AccessControlException"}
	}
	if r, err := src.Lookup(t.Context(), []byte("n/a")); err != nil || r.State != listing.LookupUnknown || !errors.Is(r.Reason, listing.ErrAuth) {
		t.Errorf("refused: %+v, %v", r, err)
	}
}

// TestLiveWalk: a walk of a directory hands on its own entry and then the
// rows a listing of it writes; a directory that is not there is refused.
func TestLiveWalk(t *testing.T) {
	ns, want := namespace(t, 1)
	ns.LsLimit = 2
	_, src := openLive(t, ns)
	var mu sync.Mutex
	var got []string
	_, err := src.Walk(t.Context(), listing.WalkRequest{Prefix: []byte("n/a/")}, func(b listing.WalkBatch) error {
		mu.Lock()
		defer mu.Unlock()
		for _, e := range b.Entries {
			got = append(got, string(e.Key))
		}
		return nil
	})
	slices.Sort(got)
	want = slices.DeleteFunc(want, func(k string) bool { return !strings.HasPrefix(k, "n/a/") })
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("%q, %v; want %q", got, err, want)
	}
	if _, err := src.Walk(t.Context(), listing.WalkRequest{Prefix: []byte("none/")}, func(listing.WalkBatch) error { return nil }); !errors.Is(err, listing.ErrNotFound) {
		t.Fatalf("a directory not there: %v", err)
	}
	if _, err := src.Walk(t.Context(), listing.WalkRequest{Prefix: []byte("n/link/")}, func(listing.WalkBatch) error { return nil }); !errors.Is(err, listing.ErrNotDirectory) {
		t.Fatalf("a symlink to a directory: %v", err)
	}
	if _, err := src.Walk(t.Context(), listing.WalkRequest{Prefix: []byte("n/link/sub/")}, func(listing.WalkBatch) error { return nil }); !errors.Is(err, listing.ErrNotFound) {
		t.Fatalf("a directory through a symlink: %v", err)
	}
}

// saved is the metadata of a live listing of hdfs://emu/scope through
// ns's NameNodes.
func saved(ns *webhdfstest.Namespace, scope string) reader.Metadata {
	str := func(s string) *string { return &s }
	m := reader.Metadata{SchemaID: reader.HDFSEntriesV1,
		Source:        &reader.SourceInfo{Kind: str("hdfs"), URI: str(Root("emu", scope)), Container: str("emu")},
		Scope:         &reader.Scope{Kind: str("whole")},
		HDFSNamespace: &reader.HDFSNamespace{BlockPoolID: str(ns.NameNode(0).BlockPool)}}
	if scope != "" {
		m.Scope = &reader.Scope{Kind: str("prefix"), Prefix: &scope}
	}
	return m
}

// TestOpenListing: the lister lists a directory as Open does, and its
// lookup reads one key; a directory that is not there lists nothing and
// looks up absent. It refuses a saved listing it does not restate.
func TestOpenListing(t *testing.T) {
	ns, want := namespace(t, 2)
	l, _ := openLive(t, ns)
	rows := func(as reader.Metadata, prefix string) ([]string, bind.Keyed, error) {
		lst, err := l.OpenListing(t.Context(), prefix, 2, as)
		if err != nil {
			return nil, nil, err
		}
		var got refSink
		_, err = lst.Run(t.Context(), bind.Env{Order: order.Options{Workers: 2, Budget: 1 << 20}}, bind.Output{Rows: &got})
		return got, lst.(bind.Keyed), err
	}

	got, keyed, err := rows(saved(ns, "n/"), "n/a/")
	if want := slices.DeleteFunc(slices.Clone(want), func(k string) bool { return !strings.HasPrefix(k, "n/a/") || k == "n/a/" }); err != nil || !slices.Equal(got, want) {
		t.Fatalf("%q, %v; want %q", got, err, want)
	}
	if f, err := keyed.Lookup(t.Context(), "n/a"); err != nil || f.State != listing.LookupPresent || f.Row.Key != "n/a/" {
		t.Fatalf("lookup %+v, %v", f, err)
	}
	if got, keyed, err := rows(saved(ns, ""), "none/"); err != nil || len(got) != 0 {
		t.Fatalf("a directory not there: %q, %v", got, err)
	} else if f, err := keyed.Lookup(t.Context(), "none"); err != nil || f.State != listing.LookupAbsent {
		t.Fatalf("lookup of a directory not there: %+v, %v", f, err)
	}

	str := func(s string) *string { return &s }
	imported := saved(ns, "")
	imported.HDFSNamespace = nil
	imported.Origin = json.RawMessage(`{"kind":"hdfs-fsimage","transaction_id":3,"blockpool_id":"` + ns.NameNode(0).BlockPool + `"}`)
	if _, err := l.OpenListing(t.Context(), "n/", 1, imported); err != nil {
		t.Fatalf("an import of the namespace: %v", err)
	}
	// The block pool names the namespace; the cluster is not compared.
	other := saved(ns, "")
	other.HDFSNamespace.ClusterID = str("CID-2")
	if _, err := l.OpenListing(t.Context(), "n/", 1, other); err != nil {
		t.Fatalf("another cluster ID: %v", err)
	}
	for _, c := range []struct {
		name string
		edit func(m *reader.Metadata)
	}{
		{"another schema", func(m *reader.Metadata) { m.SchemaID = reader.LocalV1 }},
		{"another kind", func(m *reader.Metadata) { m.Source.Kind = str("local") }},
		{"another nameservice", func(m *reader.Metadata) { m.Source.Container = str("other") }},
		{"another root", func(m *reader.Metadata) { m.Source.URI = str("hdfs://emu/n/") }},
		{"no block pool", func(m *reader.Metadata) { m.HDFSNamespace.BlockPoolID = nil }},
		{"another block pool", func(m *reader.Metadata) { m.HDFSNamespace.BlockPoolID = str("BP-2-127.0.0.1-1") }},
		{"an import without a block pool", func(m *reader.Metadata) {
			m.HDFSNamespace, m.Origin = nil, json.RawMessage(`{"kind":"hdfs-fsimage","transaction_id":3}`)
		}},
	} {
		m := saved(ns, "")
		c.edit(&m)
		if _, err := l.OpenListing(t.Context(), "n/", 1, m); !errors.Is(err, live.ErrNotAsListed) {
			t.Errorf("%s: %v, want live.ErrNotAsListed", c.name, err)
		}
	}

	// NameNodes that do not say their block pool restate nothing.
	ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
		if r.Op == "JMX" {
			return &webhdfstest.Answer{Status: http.StatusInternalServerError}
		}
		return nil
	}
	if _, err := l.OpenListing(t.Context(), "n/", 1, saved(ns, "")); !errors.Is(err, live.ErrNotAsListed) {
		t.Errorf("JMX unread: %v, want live.ErrNotAsListed", err)
	}
	ns.Fault = nil
	ns.SetState(1, webhdfs.StateObserver)
	ns.NameNode(1).BlockPool = "BP-2-127.0.0.1-1"
	if _, err := l.OpenListing(t.Context(), "n/", 1, saved(ns, "")); !errors.Is(err, listing.ErrUnsupported) {
		t.Errorf("NameNodes of two namespaces: %v, want listing.ErrUnsupported", err)
	}
}

// refSink collects the keys of erased rows.
type refSink []string

func (s *refSink) Write(_ context.Context, rows [][]schema.Row[schema.Ref]) error {
	for _, seg := range rows {
		for _, r := range seg {
			*s = append(*s, r.Key)
		}
	}
	return nil
}

// TestEntriesOwnSize: an entry's size is its own, not a pointer into the
// rows it was made from, which would hold the whole directory a level
// read for as long as one of its entries is kept.
func TestEntriesOwnSize(t *testing.T) {
	rows := []schema.Row[Entry]{{Key: "a", Data: Entry{Kind: KindFile, Size: 1}}}
	e := entries(rows)
	rows[0].Data.Size = 2
	if *e[0].Size != 1 {
		t.Errorf("size %d after the row changed, want 1", *e[0].Size)
	}
}

// TestLiveFolderBounds: a directory past the bounds is a scope the store
// cannot read whole, listing.ErrUnsupported, whether a level or a walk
// reads it.
func TestLiveFolderBounds(t *testing.T) {
	ns, _ := namespace(t, 1)
	l, err := OpenLive(t.Context(), "emu", Options{NameNodes: ns.URLs(), HTTPClient: ns.Client(), User: "alice", FolderBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	src := live.NewBucketSource(l, nil)
	if _, err := src.Page(t.Context(), listing.PageRequest{Prefix: []byte("n/"), Limit: 10}); !errors.Is(err, listing.ErrUnsupported) {
		t.Errorf("page: %v, want listing.ErrUnsupported", err)
	}
	if _, err := src.Walk(t.Context(), listing.WalkRequest{Prefix: []byte("n/")}, func(listing.WalkBatch) error { return nil }); !errors.Is(err, listing.ErrUnsupported) {
		t.Errorf("walk: %v, want listing.ErrUnsupported", err)
	}
}

// TestLiveFolderRowBytes: a level's bound counts each row's own size, not
// only its strings: 64 files of one-letter names and no owner or group
// hold a few hundred bytes of strings but several KiB of rows, past a
// 4 KiB bound.
func TestLiveFolderRowBytes(t *testing.T) {
	ns := webhdfstest.New(t, 1)
	for i := range 64 {
		st := webhdfstest.File(1)
		st.Owner, st.Group = "", ""
		ns.Put(fmt.Sprintf("/d/%c%c", 'a'+i/26, 'a'+i%26), st)
	}
	l, err := OpenLive(t.Context(), "emu", Options{NameNodes: ns.URLs(), HTTPClient: ns.Client(), FolderBytes: 4 << 10})
	if err != nil {
		t.Fatal(err)
	}
	_, err = live.NewBucketSource(l, nil).Page(t.Context(), listing.PageRequest{Prefix: []byte("d/"), Limit: 1000})
	if !errors.Is(err, listing.ErrUnsupported) {
		t.Errorf("page: %v, want listing.ErrUnsupported", err)
	}
}

// TestHostilePages: a page no NameNode sends is refused as a protocol
// violation by the walk and by a one-level listing alike, after a bounded
// number of requests: one that says entries remain but holds none, and
// one naming an entry "", ".", "..", or with a '/' or NUL in its name,
// which would key a row outside its directory or twice.
func TestHostilePages(t *testing.T) {
	page := func(remaining int, names ...string) string {
		sts := []webhdfs.FileStatus{}
		for i, n := range names {
			st := webhdfstest.Dir()
			st.PathSuffix, st.FileID = n, int64(100+i)
			sts = append(sts, st)
		}
		b, _ := json.Marshal(map[string]any{"DirectoryListing": map[string]any{
			"partialListing": map[string]any{"FileStatuses": map[string]any{"FileStatus": sts}}, "remainingEntries": remaining}})
		return string(b)
	}
	for _, c := range []struct{ name, body string }{
		{"empty page, entries remaining", page(1)},
		{"empty name", page(0, "")},
		{"dot", page(0, ".")},
		{"dot dot", page(0, "..")},
		{"slash", page(0, "a/b")},
		{"NUL", page(0, "a\x00b")},
		{"escaping U+FFFD", page(0, "../�")},
	} {
		t.Run(c.name, func(t *testing.T) {
			ns := webhdfstest.New(t, 1)
			ns.Put("/d/x", webhdfstest.File(1))
			var mu sync.Mutex
			asked := 0
			ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
				if r.Op != "LISTSTATUS_BATCH" || r.Path != "/d" {
					return nil
				}
				mu.Lock()
				defer mu.Unlock()
				if asked++; asked > 20 {
					return &webhdfstest.Answer{Status: http.StatusForbidden, Exception: "AccessControlException", Message: "asked too often"}
				}
				return &webhdfstest.Answer{Status: http.StatusOK, Body: c.body}
			}
			_, _, err := list(t, ns, "hdfs://emu/d/", "", Options{Workers: 1})
			if !errors.Is(err, source.ErrProtocol) || asked > 1 {
				t.Errorf("walk: %v after %d pages", err, asked)
			}
			asked = 0
			_, src := openLive(t, ns)
			_, err = src.Page(t.Context(), listing.PageRequest{Prefix: []byte("d/"), Limit: 10})
			if !errors.Is(err, listing.ErrInvalidPage) || asked > 1 {
				t.Errorf("level: %v after %d pages", err, asked)
			}
		})
	}
}

// TestLiveCanceled: a stop while the NameNodes are asked their roles ends
// OpenLive and OpenListing with it, not with a namespace no NameNode said.
func TestLiveCanceled(t *testing.T) {
	ns, _ := namespace(t, 1)
	l, _ := openLive(t, ns)
	ctx, cancel := context.WithCancel(t.Context())
	ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
		cancel()
		return &webhdfstest.Answer{Status: http.StatusServiceUnavailable}
	}
	if _, err := OpenLive(ctx, "emu", Options{NameNodes: ns.URLs(), HTTPClient: ns.Client()}); !errors.Is(err, context.Canceled) {
		t.Errorf("OpenLive: %v", err)
	}
	if _, err := l.OpenListing(ctx, "n/", 1, saved(ns, "")); !errors.Is(err, context.Canceled) {
		t.Errorf("OpenListing: %v", err)
	}
}

// TestLiveProbeKeepsRouting: a later probe whose NameNodes do not answer
// (OpenListing's, failing) leaves reads on the active NameNode the first
// found, rather than sending them back to the first address, a standby.
func TestLiveProbeKeepsRouting(t *testing.T) {
	ns, _ := namespace(t, 2)
	ns.SetState(0, webhdfs.StateStandby)
	ns.SetState(1, webhdfs.StateActive)
	l, src := openLive(t, ns)
	ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
		if r.Op == "JMX" {
			return &webhdfstest.Answer{Status: http.StatusInternalServerError}
		}
		return nil
	}
	if _, err := l.OpenListing(t.Context(), "n/", 1, saved(ns, "")); !errors.Is(err, live.ErrNotAsListed) {
		t.Fatalf("OpenListing without roles: %v", err)
	}
	before := len(ns.Requests())
	if _, err := src.Page(t.Context(), listing.PageRequest{Prefix: []byte("n/"), Limit: 10}); err != nil {
		t.Fatal(err)
	}
	for _, r := range ns.Requests()[before:] {
		if r.NameNode != 1 {
			t.Fatalf("%s %s asked of NameNode %d", r.Op, r.Path, r.NameNode)
		}
	}
}

// TestOpenListingCounters: the WebHDFS client's counters in a refresh's
// report are its own, as the request counters are.
func TestOpenListingCounters(t *testing.T) {
	ns, _ := namespace(t, 2)
	l, _ := openLive(t, ns)
	once := false
	ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
		if r.Op == "LISTSTATUS_BATCH" && !once {
			once = true
			return &webhdfstest.Answer{Status: http.StatusForbidden, Exception: "StandbyException"}
		}
		return nil
	}
	lst, err := l.OpenListing(t.Context(), "n/", 1, saved(ns, ""))
	if err != nil {
		t.Fatal(err)
	}
	var got refSink
	if _, err := lst.Run(t.Context(), bind.Env{Order: order.Options{Workers: 1, Budget: 1 << 20}}, bind.Output{Rows: &got}); err != nil {
		t.Fatal(err)
	}
	v := lst.Report().Stats.(*Stats).Counters.Value
	if v("hdfs.standby_answers") == 0 || v("hdfs.failovers") == 0 {
		t.Fatalf("standby answers %d, failovers %d", v("hdfs.standby_answers"), v("hdfs.failovers"))
	}
}
