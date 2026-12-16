// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package webhdfstest serves a fake HDFS namespace through fake NameNodes
// (test support): WebHDFS LISTSTATUS_BATCH, GETFILESTATUS and
// GETFILELINKSTATUS as Hadoop 3 answers them (a path at or through a
// symbolic link is UnresolvedPathException, but for GETFILELINKSTATUS at
// one), children in the NameNode's order (their names' bytes,
// signed) and paged dfs.ls.limit at a time, the NameNodes' JMX roles, and
// faults per request. The NameNodes answer in process, through the
// transport of Namespace.Client: no network, so a test of retries can run
// in a synctest bubble.
package webhdfstest

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/varveio/swath/internal/source/hdfs/webhdfs"
)

// BlockPool is every fake namespace's block pool unless Namespace.BlockPool
// of a NameNode says otherwise.
const BlockPool = "BP-1-127.0.0.1-1"

// Request is one request a NameNode received.
type Request struct {
	NameNode   int    // its index
	Op         string // a WebHDFS op, or "JMX"
	Path       string // decoded
	StartAfter string // decoded
	User       string // user.name, "" when absent
}

// Answer is a fault's answer in place of the namespace's.
type Answer struct {
	Status     int
	Exception  string // a RemoteException's simple class name; "" sends Body
	Message    string
	RetryAfter string
	Body       string
}

// Namespace is a namespace its NameNodes serve.
type Namespace struct {
	t testing.TB
	// LsLimit is the most entries a LISTSTATUS_BATCH page holds
	// (dfs.ls.limit); zero is 1,000.
	LsLimit int
	// Fault, if set, is asked first about every request; a non-nil Answer
	// is sent instead. It may change the namespace.
	Fault func(r Request) *Answer
	// Unsigned pages children in unsigned byte order, as no NameNode does.
	Unsigned bool

	mu        sync.Mutex
	root      *inode
	nextID    int64
	requests  []Request
	nameNodes []*NameNode
}

// NameNode is one fake NameNode: the i-th (from 0) is at
// http://nn{i+1}.example.com:9870.
type NameNode struct {
	ns        *Namespace
	i         int
	BlockPool string // change it before the first request
	state     string // its HA state, as JMX says it; a standby answers every read StandbyException
	down      bool   // its connections are refused
}

type inode struct {
	st   webhdfs.FileStatus
	kids map[string]*inode
}

// New is an empty namespace served by n NameNodes, the first active and
// the others standby.
func New(t testing.TB, n int) *Namespace {
	ns := &Namespace{t: t, nextID: 16385}
	ns.root = ns.node(webhdfs.TypeDirectory)
	for i := range n {
		nn := &NameNode{ns: ns, i: i, state: webhdfs.StateStandby, BlockPool: BlockPool}
		if i == 0 {
			nn.state = webhdfs.StateActive
		}
		ns.nameNodes = append(ns.nameNodes, nn)
	}
	return ns
}

// NameNode is the i-th NameNode.
func (ns *Namespace) NameNode(i int) *NameNode { return ns.nameNodes[i] }

// SetState makes NameNode i active, standby or observer.
func (ns *Namespace) SetState(i int, state string) {
	ns.mu.Lock()
	defer ns.mu.Unlock()
	ns.nameNodes[i].state = state
}

// SetDown makes NameNode i refuse connections, or take them again.
func (ns *Namespace) SetDown(i int, down bool) {
	ns.mu.Lock()
	defer ns.mu.Unlock()
	ns.nameNodes[i].down = down
}

// URLs are the NameNodes' addresses.
func (ns *Namespace) URLs() []string {
	var u []string
	for i := range ns.nameNodes {
		u = append(u, fmt.Sprintf("http://nn%d.example.com:9870", i+1))
	}
	return u
}

// Client is an HTTP client whose requests the NameNodes answer.
func (ns *Namespace) Client() *http.Client {
	return &http.Client{Transport: transport{ns}}
}

type transport struct{ ns *Namespace }

func (t transport) RoundTrip(r *http.Request) (*http.Response, error) {
	var n int
	if _, err := fmt.Sscanf(r.URL.Host, "nn%d.example.com:9870", &n); err != nil || n < 1 || n > len(t.ns.nameNodes) {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Name: r.URL.Host, IsNotFound: true}}
	}
	nn := t.ns.nameNodes[n-1]
	t.ns.mu.Lock()
	down := nn.down
	t.ns.mu.Unlock()
	if down {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	}
	w := httptest.NewRecorder()
	nn.ServeHTTP(w, r)
	return w.Result(), nil
}

func (ns *Namespace) node(typ string) *inode {
	ns.nextID++
	n := &inode{st: webhdfs.FileStatus{Type: typ, FileID: ns.nextID, Permission: "755", Owner: "hadoop", Group: "supergroup",
		ModificationTime: 1797077919370 + ns.nextID}}
	if typ == webhdfs.TypeDirectory {
		n.kids = map[string]*inode{}
	}
	return n
}

// Put adds path (absolute), with its missing parents as directories, as
// an entry of st's type (PathSuffix and, when 0, FileID are filled in),
// replacing what was there.
func (ns *Namespace) Put(path string, st webhdfs.FileStatus) {
	ns.mu.Lock()
	defer ns.mu.Unlock()
	names := strings.Split(strings.Trim(path, "/"), "/")
	dir := ns.root
	for _, name := range names[:len(names)-1] {
		kid := dir.kids[name]
		if kid == nil {
			kid = ns.node(webhdfs.TypeDirectory)
			dir.kids[name] = kid
		}
		if kid.kids == nil {
			ns.t.Fatalf("webhdfstest: %s is below a file", path)
		}
		dir = kid
	}
	n := ns.node(st.Type)
	if st.FileID == 0 {
		st.FileID = n.st.FileID
	}
	n.st = st
	dir.kids[names[len(names)-1]] = n
}

// Change edits the status of path, which must be there.
func (ns *Namespace) Change(path string, edit func(*webhdfs.FileStatus)) {
	ns.mu.Lock()
	defer ns.mu.Unlock()
	n, _ := ns.lookup(path)
	edit(&n.st)
}

// Remove removes path and what is below it.
func (ns *Namespace) Remove(path string) {
	ns.mu.Lock()
	defer ns.mu.Unlock()
	dir, _ := ns.lookup(path[:strings.LastIndexByte(path, '/')])
	name := path[strings.LastIndexByte(path, '/')+1:]
	delete(dir.kids, name)
}

// Requests are the requests every NameNode received, in order.
func (ns *Namespace) Requests() []Request {
	ns.mu.Lock()
	defer ns.mu.Unlock()
	return slices.Clone(ns.requests)
}

// lookup is the inode at path, nil when there is none, and whether path
// goes through a symlink, which it then stops at. A path in a snapshot
// fails the test: a listing never asks one.
func (ns *Namespace) lookup(path string) (n *inode, through bool) {
	n = ns.root
	for name := range strings.SplitSeq(strings.Trim(path, "/"), "/") {
		switch {
		case name == "":
			continue
		case name == ".snapshot":
			ns.t.Errorf("webhdfstest: a request of %q, in a snapshot", path)
		case n.st.Type == webhdfs.TypeSymlink:
			return n, true
		case n.kids == nil:
			return nil, false
		}
		if n = n.kids[name]; n == nil {
			return nil, false
		}
	}
	return n, false
}

// signed orders names as the NameNode does: by their bytes, signed.
func signed(a, b string) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return cmp.Compare(int8(a[i]), int8(b[i]))
		}
	}
	return cmp.Compare(len(a), len(b))
}

func (nn *NameNode) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ns := nn.ns
	rq := Request{NameNode: nn.i, User: r.URL.Query().Get("user.name")}
	if r.URL.Path == "/jmx" {
		rq.Op = "JMX"
	} else {
		strict(ns.t, r.URL.RawQuery)
		path, err := url.PathUnescape(strict(ns.t, r.URL.EscapedPath()))
		var ok bool
		if rq.Path, ok = strings.CutPrefix(path, "/webhdfs/v1"); err != nil || !ok {
			ns.t.Errorf("webhdfstest: request of %s", r.URL)
		}
		v := r.URL.Query()
		rq.Op, rq.StartAfter = v.Get("op"), v.Get("startAfter")
	}
	ns.mu.Lock()
	ns.requests = append(ns.requests, rq)
	ns.mu.Unlock()
	if ns.Fault != nil {
		if a := ns.Fault(rq); a != nil {
			answer(w, a)
			return
		}
	}
	ns.mu.Lock()
	defer ns.mu.Unlock()
	switch {
	case rq.Op == "JMX":
		writeJSON(w, map[string]any{"beans": []map[string]any{
			{"name": "Hadoop:service=NameNode,name=NameNodeStatus", "State": nn.state},
			{"name": "Hadoop:service=NameNode,name=NameNodeInfo", "ClusterId": "CID-1", "BlockPoolId": nn.BlockPool, "SoftwareVersion": "3.4.3"},
		}})
	case nn.state == webhdfs.StateStandby:
		answer(w, &Answer{Status: http.StatusForbidden, Exception: "StandbyException", Message: "Operation category READ is not supported in state standby"})
	case rq.Op == "GETFILESTATUS" || rq.Op == "GETFILELINKSTATUS" || rq.Op == "LISTSTATUS_BATCH":
		n, through := ns.lookup(rq.Path)
		switch {
		case n == nil:
			answer(w, &Answer{Status: http.StatusNotFound, Exception: "FileNotFoundException", Message: "File does not exist: " + rq.Path})
		case through || n.st.Type == webhdfs.TypeSymlink && rq.Op != "GETFILELINKSTATUS":
			// As a NameNode answers: it resolves no symbolic link for
			// WebHDFS, and names the link's target.
			answer(w, &Answer{Status: http.StatusForbidden, Exception: "UnresolvedPathException", Message: n.st.Symlink})
		case rq.Op == "LISTSTATUS_BATCH":
			writeJSON(w, map[string]any{"DirectoryListing": ns.page(n, rq.StartAfter)})
		default:
			writeJSON(w, map[string]any{"FileStatus": n.st})
		}
	default:
		answer(w, &Answer{Status: http.StatusBadRequest, Exception: "IllegalArgumentException",
			Message: fmt.Sprintf("Invalid value for webhdfs parameter \"op\": %s is not a valid GET operation.", rq.Op)})
	}
}

// page is the LISTSTATUS_BATCH page of n after startAfter: a file's own
// status, or at most LsLimit children.
func (ns *Namespace) page(n *inode, startAfter string) map[string]any {
	sts := []webhdfs.FileStatus{} // as a NameNode writes no entries: []
	if n.kids == nil {
		sts = append(sts, n.st)
	}
	order := signed
	if ns.Unsigned {
		order = strings.Compare
	}
	names := slices.SortedFunc(func(yield func(string) bool) {
		for name := range n.kids {
			if order(name, startAfter) > 0 && !yield(name) {
				return
			}
		}
	}, order)
	limit := cmp.Or(ns.LsLimit, 1000)
	for _, name := range names[:min(limit, len(names))] {
		st := n.kids[name].st
		st.PathSuffix = name
		sts = append(sts, st)
	}
	return map[string]any{"partialListing": map[string]any{"FileStatuses": map[string]any{"FileStatus": sts}},
		"remainingEntries": max(0, len(names)-limit)}
}

// strict is s, a request's path or query as sent, failing the test unless
// every byte but letters, digits, "-._~", '/' and the query's '=' and '&'
// is percent-encoded.
func strict(t testing.TB, s string) string {
	for i := 0; i < len(s); i++ {
		if c := s[i]; !('a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || strings.IndexByte("-._~/=&%", c) >= 0) {
			t.Errorf("webhdfstest: %q is sent unencoded in %q", c, s)
		}
	}
	return s
}

func answer(w http.ResponseWriter, a *Answer) {
	if a.RetryAfter != "" {
		w.Header().Set("Retry-After", a.RetryAfter)
	}
	if a.Exception == "" {
		w.WriteHeader(a.Status)
		_, _ = io.WriteString(w, a.Body)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(a.Status)
	_ = json.NewEncoder(w).Encode(map[string]any{"RemoteException": map[string]string{
		"exception": a.Exception, "javaClassName": "org.apache.hadoop." + a.Exception, "message": a.Message}})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// File is a file's status of length bytes.
func File(length int64) webhdfs.FileStatus {
	return webhdfs.FileStatus{Type: webhdfs.TypeFile, Length: length, Permission: "644", Owner: "hadoop", Group: "supergroup",
		Replication: 3, ModificationTime: 1797077919370, AccessTime: 1797077919000}
}

// Dir is a directory's status.
func Dir() webhdfs.FileStatus {
	return webhdfs.FileStatus{Type: webhdfs.TypeDirectory, Permission: "755", Owner: "hadoop", Group: "supergroup", ModificationTime: 1797077919370}
}

// Symlink is a symlink's status.
func Symlink(target string) webhdfs.FileStatus {
	return webhdfs.FileStatus{Type: webhdfs.TypeSymlink, Symlink: target, Permission: "777", Owner: "hadoop", Group: "supergroup", ModificationTime: 1797077919370}
}
