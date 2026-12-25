// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
)

// maxBody bounds an answer. A NameNode's page holds dfs.ls.limit entries
// (1,000 by default), a few hundred bytes each; an HttpFS gateway sends a
// directory whole.
const maxBody = 64 << 20

// The exceptions the listing acts on, by the simple class name WebHDFS
// sends. A NameNode answers most of them HTTP 403, and HttpFS HTTP 500, so
// the status alone says little.
const (
	standby        = "StandbyException"               // not the active NameNode
	observerRetry  = "ObserverRetryOnActiveException" // an observer that cannot serve the read
	retriable      = "RetriableException"             // busy or starting
	accessControl  = "AccessControlException"
	fileNotFound   = "FileNotFoundException"
	unresolvedPath = "UnresolvedPathException" // the path is, or goes through, a symbolic link
)

type clientConfig struct {
	objhttp.Retry
	nameNodes []*url.URL
	auth      credentials
	timeout   time.Duration // per attempt; 0: source.DefaultRequestTimeout
	trust     source.Trust
	workers   int
	counts    *counters.Set // reportCounters
}

// client reads directories through the WebHDFS API of one nameservice's
// NameNodes. Requests go to one of them until it says it is a standby or a
// connection to it fails, and then to the next.
type client struct {
	*objhttp.Meter
	http      []*http.Client
	next      atomic.Uint64 // round robin over http
	nameNodes []*url.URL
	active    atomic.Int64 // the index of the NameNode requests go to
	auth      string       // the query parameter every request ends in
	timeout   time.Duration
	counts    *counters.Set
}

func newClient(cfg clientConfig) (*client, error) {
	trust, err := cfg.trust.Config()
	if err != nil {
		return nil, err
	}
	if cfg.timeout <= 0 {
		cfg.timeout = source.DefaultRequestTimeout
	}
	c := &client{Meter: objhttp.NewMeter(cfg.Retry), nameNodes: cfg.nameNodes, timeout: cfg.timeout, counts: cfg.counts,
		auth: "&user.name=" + url.QueryEscape(cfg.auth.user)}
	if t := cfg.auth.token; t != "" {
		c.auth = "&delegation=" + url.QueryEscape(t)
	}
	c.http = objhttp.Pool(cfg.workers, nil, trust, func(rt http.RoundTripper) http.RoundTripper {
		return &objhttp.Guard{Next: discreet{rt, cfg.auth.token}, MaxBody: maxBody}
	})
	return c, nil
}

func (c *client) inc(id int) { c.counts.Inc(ownBase + counters.ID(id)) }

// discreet keeps the delegation token out of the errors of a transport and
// of its responses' bodies, which can quote what a server sent. It is under
// the Guard, which reads the bodies and tells the watch of the errors.
type discreet struct {
	http.RoundTripper
	token string
}

func (t discreet) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.RoundTripper.RoundTrip(r)
	if err != nil {
		return nil, t.redact(err)
	}
	resp.Header.Del("Location") // no redirect is followed, and net/http quotes one it cannot parse
	resp.Body = discreetBody{resp.Body, t}
	return resp, nil
}

// redact is err, or another error in its place when it quotes the token,
// as it is or as a request's query has it.
func (t discreet) redact(err error) error {
	if s := err.Error(); t.token != "" && (strings.Contains(s, t.token) || strings.Contains(s, url.QueryEscape(t.token))) {
		return errors.New("WebHDFS transport error (it quotes the delegation token)")
	}
	return err
}

type discreetBody struct {
	io.ReadCloser
	t discreet
}

func (b discreetBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		err = b.t.redact(err)
	}
	return n, err
}

// fileStatus is WebHDFS's FileStatus: the fields the listing reads.
type fileStatus struct {
	PathSuffix       string `json:"pathSuffix"` // the name; "" for a path's own status
	Type             string `json:"type"`       // FILE, DIRECTORY or SYMLINK
	Length           *int64 `json:"length"`
	ModificationTime *int64 `json:"modificationTime"` // epoch milliseconds
	AccessTime       int64  `json:"accessTime"`       // epoch milliseconds; 0 for a directory
	Permission       string `json:"permission"`       // octal
	Owner            string `json:"owner"`
	Group            string `json:"group"`
	Replication      uint32 `json:"replication"`
	FileID           int64  `json:"fileId"`
	Symlink          string `json:"symlink"` // a symlink's target
	ECBit            bool   `json:"ecBit"`   // erasure-coded: no replication
}

// list reads a page of the directory at path: the entries after the name
// after ("": the first), and whether more follow.
func (c *client) list(ctx context.Context, path, after string) (entries []fileStatus, more bool, _ error) {
	query := "op=LISTSTATUS_BATCH"
	if after != "" {
		// Spelled so: a NameNode ignores the case of a parameter's name,
		// and an HttpFS gateway does not.
		query += "&startAfter=" + url.QueryEscape(after)
	}
	type answer struct {
		DirectoryListing struct {
			PartialListing struct {
				FileStatuses struct{ FileStatus []fileStatus }
			} `json:"partialListing"`
			RemainingEntries *int64 `json:"remainingEntries"`
		}
	}
	page, err := call(ctx, c, path, query, func(a *answer) bool {
		return a.DirectoryListing.PartialListing.FileStatuses.FileStatus != nil && a.DirectoryListing.RemainingEntries != nil
	})
	if err != nil {
		return nil, false, err
	}
	left := *page.DirectoryListing.RemainingEntries
	if left < 0 {
		return nil, false, source.Violation(fmt.Errorf("hdfs: %+q: a page says %d entries remain", path, left))
	}
	return page.DirectoryListing.PartialListing.FileStatuses.FileStatus, left > 0, nil
}

// status reads the status of path.
func (c *client) status(ctx context.Context, path string) (fileStatus, error) {
	type answer struct{ FileStatus *fileStatus }
	a, err := call(ctx, c, path, "op=GETFILESTATUS", func(a *answer) bool { return a.FileStatus != nil })
	if err != nil {
		return fileStatus{}, err
	}
	return *a.FileStatus, nil
}

// call sends a GET of query on path, with retries, and decodes the answer.
// One valid refuses is no answer to query (a login page, a cut body): it is
// never a directory without entries.
func call[T any](ctx context.Context, c *client, path, query string, valid func(*T) bool) (*T, error) {
	// Everything but unreserved characters is escaped: a server may read
	// ';' in a path, or '+', as more than itself.
	target := "/webhdfs/v1" + strings.NewReplacer("+", "%20", "%2F", "/").Replace(url.QueryEscape(path)) + "?" + query + c.auth
	out, err := objhttp.Do(ctx, c.Retry, &c.Tally, func(ctx context.Context) (*T, error) {
		i := c.active.Load()
		nn := c.nameNodes[i]
		var out T
		body, err := c.get(ctx, nn.String()+target)
		if err == nil && (json.Unmarshal(body, &out) != nil || !valid(&out)) {
			err = fmt.Errorf("%w: WebHDFS at %s", objhttp.ErrSyntax, nn.Host)
		}
		if err == nil {
			return &out, nil
		}
		ex := exception(err)
		if ex == standby {
			c.inc(cStandby)
		}
		if ex == standby || ex == observerRetry || objhttp.Transport(objhttp.Normalize(err).Cause) {
			// Unless another request has moved on already.
			if next := (i + 1) % int64(len(c.nameNodes)); next != i && c.active.CompareAndSwap(i, next) {
				c.inc(cFailovers)
			}
		}
		return nil, err
	})
	if err != nil {
		return nil, fmt.Errorf("hdfs: %+q: %w", path, err)
	}
	return out, nil
}

// get sends one GET and returns a 200's body. Its errors do not hold target,
// whose query has the credentials.
func (c *client) get(ctx context.Context, target string) ([]byte, error) {
	actx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var capture objhttp.Capture
	req, err := http.NewRequestWithContext(objhttp.WithCapture(actx, &capture), http.MethodGet, target, nil)
	if err != nil {
		return nil, errors.New("cannot build a WebHDFS request")
	}
	req.Header.Set("User-Agent", buildinfo.UserAgent())
	h := c.http[(c.next.Add(1)-1)%uint64(len(c.http))]
	done := c.Tally.Attempt()
	resp, err := h.Do(req)
	done()
	if err != nil {
		if e, ok := errors.AsType[*url.Error](err); ok {
			err = &url.Error{Op: e.Op, URL: req.URL.Scheme + "://" + req.URL.Host, Err: e.Err}
		}
		return nil, objhttp.Timeout(actx, ctx, c.timeout, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body) // the Guard bounded and read it
		return nil, refusal(resp.StatusCode, body)
	}
	return capture.Body, nil
}

// answer is a WebHDFS answer other than 200. It holds none of the server's
// text but an exception's name: a message names the user.
type answer struct {
	failure objhttp.Failure
	hint    string
}

func (a *answer) Failure() objhttp.Failure { return a.failure }

func (a *answer) Error() string {
	s := fmt.Sprintf("WebHDFS returned HTTP %d", a.failure.Status)
	if a.failure.Code != "" {
		s += " (" + a.failure.Code + ")"
	}
	return s + a.hint
}

// exception names the exception WebHDFS answered with, or "".
func exception(err error) string {
	if a, ok := errors.AsType[*answer](err); ok {
		return a.failure.Code
	}
	return ""
}

// exceptionNames are the exceptions an error names. Another's name is a
// server's text, which could be anything a request held.
var exceptionNames = []string{
	standby, observerRetry, retriable, accessControl, fileNotFound, unresolvedPath,
	"InvalidToken", "SecurityException", "AuthenticationException", "AuthorizationException",
	"IOException", "IllegalArgumentException", "UnsupportedOperationException", "RemoteException",
	"SafeModeException", "PathIsNotDirectoryException", "ParentNotDirectoryException",
}

// refusal is the failure of an answer of status.
func refusal(status int, body []byte) error {
	var w struct {
		RemoteException struct{ Exception, Message string }
	}
	_ = json.Unmarshal(body, &w) // a proxy's answer has none
	a := &answer{failure: objhttp.Failure{Status: status}}
	f := &a.failure
	if ex := w.RemoteException.Exception; slices.Contains(exceptionNames, ex) {
		f.Code = ex
	}
	switch f.Code {
	case standby, observerRetry:
		f.Transient, a.hint = true, ": it is not the active NameNode; give the address of each"
		return a
	case retriable:
		f.Transient = true
		return a
	case accessControl:
		f.Class = objhttp.ClassAccessDenied
		return a
	case fileNotFound:
		f.Class = objhttp.ClassNotFound
		return a
	case unresolvedPath:
		f.Class, a.hint = objhttp.ClassUnsupported, ": the path is, or goes through, a symbolic link"
		return a
	case "InvalidToken", "SecurityException", "AuthenticationException", "AuthorizationException":
		f.Class = objhttp.ClassAuth
		return a
	}
	switch {
	case status == http.StatusTooManyRequests, status == http.StatusServiceUnavailable:
		f.Throttle, f.Transient = true, true
	case status >= 500:
		f.Transient = true
	case status == http.StatusUnauthorized:
		f.Class, a.hint = objhttp.ClassAuth, ": a cluster with Kerberos takes a delegation token, in "+TokenEnv
	case status == http.StatusForbidden:
		f.Class = objhttp.ClassAccessDenied
	case status == http.StatusBadRequest && strings.Contains(w.RemoteException.Message, "LISTSTATUS_BATCH"):
		f.Class, a.hint = objhttp.ClassUnsupported, ": a listing needs LISTSTATUS_BATCH, in Hadoop 2.9 and later"
	}
	return a
}
