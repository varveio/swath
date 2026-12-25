// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package hdfstest fakes an HDFS namespace's NameNodes over HTTP for tests
// (test support; nothing in the tool imports it): the WebHDFS operations a
// listing sends, answered as Hadoop 3.4 answers them.
package hdfstest

import (
	"bytes"
	"cmp"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
)

// Status is a FileStatus as WebHDFS writes it.
type Status struct {
	PathSuffix       string `json:"pathSuffix"`
	Type             string `json:"type"` // FILE, DIRECTORY or SYMLINK
	Length           int64  `json:"length"`
	ModificationTime int64  `json:"modificationTime"`
	AccessTime       int64  `json:"accessTime"`
	Permission       string `json:"permission"`
	Owner            string `json:"owner"`
	Group            string `json:"group"`
	Replication      uint32 `json:"replication"`
	FileID           int64  `json:"fileId"`
	Symlink          string `json:"symlink,omitempty"`
	ECBit            bool   `json:"ecBit,omitempty"`
}

// Request is one a NameNode received, decoded.
type Request struct {
	NameNode   int
	Op, Path   string
	StartAfter string // sent as startAfter, the spelling NameNodes and HttpFS both read
	Query      url.Values
}

// Namespace is what the NameNodes serve.
type Namespace struct {
	// Limit is a page's most entries (dfs.ls.limit); 0: 1,000.
	Limit int
	// Fault, if set, sees each request first; it answers by returning true.
	// It may change the namespace.
	Fault func(w http.ResponseWriter, r Request) bool

	mu       sync.Mutex
	entries  map[string]Status // by path, "/" the root
	requests []Request
}

// New is a namespace of an empty root.
func New() *Namespace {
	n := &Namespace{entries: map[string]Status{}}
	n.Put("/", Status{Type: "DIRECTORY"})
	return n
}

// Put sets the entry at path, whose parents must be there; an owner, a
// permission and a file ID it lacks are filled in.
func (n *Namespace) Put(path string, s Status) {
	n.mu.Lock()
	defer n.mu.Unlock()
	s.Permission, s.Owner, s.Group = cmp.Or(s.Permission, "755"), cmp.Or(s.Owner, "hadoop"), cmp.Or(s.Group, "supergroup")
	s.FileID = cmp.Or(s.FileID, int64(16385+len(n.entries)))
	n.entries[path] = s
}

// Add puts paths: directories where they end in '/', files elsewhere.
func (n *Namespace) Add(paths ...string) {
	for _, p := range paths {
		if dir, ok := strings.CutSuffix(p, "/"); ok {
			n.Put(dir, Status{Type: "DIRECTORY", ModificationTime: 1700000000000})
		} else {
			n.Put(p, Status{Type: "FILE", Length: int64(len(p)), ModificationTime: 1700000000001, AccessTime: 1700000000002, Replication: 3})
		}
	}
}

// Remove deletes path and what is below it.
func (n *Namespace) Remove(path string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for p := range n.entries {
		if p == path || strings.HasPrefix(p, path+"/") {
			delete(n.entries, p)
		}
	}
}

// Requests are those received so far.
func (n *Namespace) Requests() []Request {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Clone(n.requests)
}

// NameNode starts the i-th NameNode, one that serves reads.
func (n *Namespace) NameNode(t testing.TB, i int) *httptest.Server {
	s := httptest.NewServer(n.handler(i))
	t.Cleanup(s.Close)
	return s
}

// TLSNameNode is NameNode over https.
func (n *Namespace) TLSNameNode(t testing.TB, i int) *httptest.Server {
	s := httptest.NewTLSServer(n.handler(i))
	t.Cleanup(s.Close)
	return s
}

func (n *Namespace) handler(i int) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		req := Request{NameNode: i, Op: q.Get("op"), Path: cmp.Or(strings.TrimPrefix(r.URL.Path, "/webhdfs/v1"), "/"), StartAfter: q.Get("startAfter"), Query: q}
		n.mu.Lock()
		n.requests = append(n.requests, req)
		n.mu.Unlock()
		if n.Fault != nil && n.Fault(w, req) {
			return
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		e, ok := n.entries[req.Path]
		switch {
		case !ok:
			Exception(w, http.StatusNotFound, "FileNotFoundException", "File "+req.Path+" does not exist.")
		case e.Type == "SYMLINK":
			Exception(w, http.StatusForbidden, "UnresolvedPathException", e.Symlink)
		case req.Op == "GETFILESTATUS":
			write(w, map[string]any{"FileStatus": e})
		case req.Op != "LISTSTATUS_BATCH":
			Exception(w, http.StatusBadRequest, "IllegalArgumentException", `Invalid value for webhdfs parameter "op"`)
		case e.Type == "FILE":
			Page(w, 0, e)
		default:
			page, left := n.page(req.Path, req.StartAfter)
			Page(w, left, page...)
		}
	})
}

// page is the children of dir after the name after, in the NameNode's
// order: that of their names' bytes, signed.
func (n *Namespace) page(dir, after string) (page []Status, left int) {
	for p, s := range n.entries {
		if name, ok := strings.CutPrefix(p, strings.TrimSuffix(dir, "/")+"/"); ok && name != "" && !strings.Contains(name, "/") && signed(name, after) > 0 {
			s.PathSuffix = name
			page = append(page, s)
		}
	}
	slices.SortFunc(page, func(a, b Status) int { return signed(a.PathSuffix, b.PathSuffix) })
	limit := min(cmp.Or(n.Limit, 1000), len(page))
	return page[:limit], len(page) - limit
}

func signed(a, b string) int {
	return slices.CompareFunc([]byte(a), []byte(b), func(x, y byte) int { return cmp.Compare(int8(x), int8(y)) })
}

// Page answers a LISTSTATUS_BATCH with entries and the number left.
func Page(w http.ResponseWriter, left int, entries ...Status) {
	if entries == nil {
		entries = []Status{}
	}
	write(w, map[string]any{"DirectoryListing": map[string]any{
		"partialListing": map[string]any{"FileStatuses": map[string]any{"FileStatus": entries}}, "remainingEntries": left}})
}

// Exception answers with a RemoteException.
func Exception(w http.ResponseWriter, status int, name, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	write(w, map[string]any{"RemoteException": map[string]any{"exception": name, "javaClassName": "org.apache.hadoop." + name, "message": message}})
}

func write(w http.ResponseWriter, v any) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		panic(err)
	}
	_, _ = w.Write(b.Bytes())
}
