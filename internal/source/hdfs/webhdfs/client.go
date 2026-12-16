// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package webhdfs reads an HDFS namespace through the NameNodes' WebHDFS
// REST API: directory pages, one path's status and each NameNode's role.
// Every read goes through the shared retry loop (objhttp.Do) to the
// NameNode Probe chose; a standby answer or a failed connection moves
// reads to the next NameNode.
package webhdfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
)

// MaxBodyBytes caps an answer's body. A page holds dfs.ls.limit entries
// (1,000 by default), a few hundred bytes each.
const MaxBodyBytes = 32 << 20

// Config configures a Client.
type Config struct {
	objhttp.Retry
	// NameNodes are every NameNode of the nameservice, in any role, each
	// http(s)://host:port.
	NameNodes []*url.URL
	// User is every request's user.name (simple authentication); "" sends
	// none, which the NameNode serves as its static web user.
	User           string
	RequestTimeout time.Duration // per attempt; default source.DefaultRequestTimeout
	Trust          source.Trust
	Workers        int
	HTTPClient     *http.Client // transport injection for tests
}

// Counters are the client's own counters, which StoreCounters copies into
// the caller's table.
var Counters = []counters.Def{
	{Key: "hdfs.standby_answers", Kind: counters.Count, Unit: "requests", Help: "attempts answered StandbyException: the NameNode asked is not the active one, and the request is asked again of the next"},
	{Key: "hdfs.failovers", Kind: counters.Count, Unit: "switches", Help: "reads moved to the next NameNode after a standby answer or a failed connection"},
	{Key: "hdfs.retriable_answers", Kind: counters.Count, Unit: "requests", Help: "attempts answered RetriableException (a busy or starting NameNode): asked again after a backoff, without a limiter cut"},
}

const (
	cStandby = iota
	cFailovers
	cRetriable
)

// Client is a WebHDFS client of one nameservice's NameNodes.
type Client struct {
	*objhttp.Meter
	http    []*http.Client
	next    atomic.Uint64 // round robin over http
	nn      []*url.URL
	user    string
	timeout time.Duration
	counts  *counters.Set // Counters, since New

	// active is the NameNode reads go to: Probe sets it, and it moves on
	// a standby answer or a failed connection (failover).
	active atomic.Int64
}

// New builds a client of cfg.NameNodes. Reads go to the first until Probe
// finds the active one.
func New(cfg Config) (*Client, error) {
	if len(cfg.NameNodes) == 0 {
		return nil, errors.New("webhdfs: no NameNode")
	}
	trust, err := cfg.Trust.Config()
	if err != nil {
		return nil, err
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = source.DefaultRequestTimeout
	}
	c := &Client{Meter: objhttp.NewMeter(cfg.Retry), nn: cfg.NameNodes, user: cfg.User, timeout: cfg.RequestTimeout,
		counts: counters.New(Counters)}
	c.http = objhttp.Pool(cfg.Workers, cfg.HTTPClient, trust, func(rt http.RoundTripper) http.RoundTripper {
		return &objhttp.Guard{Next: rt, MaxBody: MaxBodyBytes}
	})
	return c, nil
}

func (c *Client) inc(id int) { c.counts.Inc(counters.ID(id)) }

// StoreCounters writes the client's Counters, since New, into set at
// first, as objhttp.Activity.Store does its request counters.
func (c *Client) StoreCounters(set *counters.Set, first counters.ID) {
	for i := range Counters {
		set.Set(first+counters.ID(i), c.counts.Load(counters.ID(i)))
	}
}

// User is the user.name requests carry, "" for none.
func (c *Client) User() string { return c.user }

func (c *Client) CloseIdleConnections() {
	for _, h := range c.http {
		h.CloseIdleConnections()
	}
}

// ListBatch reads one page of directory dir (an absolute path) with
// LISTSTATUS_BATCH: the entries after the name startAfter ("" for the
// first page), at most dfs.ls.limit of them. LISTSTATUS, whose answer the
// NameNode builds whole in memory, is never sent.
func (c *Client) ListBatch(ctx context.Context, dir, startAfter string) (Batch, error) {
	q := "op=LISTSTATUS_BATCH"
	if startAfter != "" {
		q += "&startAfter=" + escape(startAfter, false)
	}
	return read(ctx, c, dir, q, func(body []byte) (Batch, bool) {
		var l struct {
			DirectoryListing struct {
				PartialListing struct {
					FileStatuses struct {
						FileStatus []FileStatus `json:"FileStatus"`
					} `json:"FileStatuses"`
				} `json:"partialListing"`
				RemainingEntries *int64 `json:"remainingEntries"`
			} `json:"DirectoryListing"`
		}
		// A page names its entries, [] for none, and how many remain.
		d := &l.DirectoryListing
		if json.Unmarshal(body, &l) != nil || d.PartialListing.FileStatuses.FileStatus == nil || d.RemainingEntries == nil || *d.RemainingEntries < 0 {
			return Batch{}, false
		}
		return Batch{Statuses: d.PartialListing.FileStatuses.FileStatus, Remaining: *d.RemainingEntries}, true
	})
}

// Status reads the status of path (an absolute path) with GETFILESTATUS.
// A path at or through a symbolic link is ErrUnresolvedLink: the NameNode
// resolves no link for WebHDFS.
func (c *Client) Status(ctx context.Context, path string) (FileStatus, error) {
	return c.status(ctx, path, "op=GETFILESTATUS")
}

// LinkStatus reads the status of path with GETFILELINKSTATUS, which recent
// Hadoop 3 releases serve: a symbolic link's own at path, ErrUnresolvedLink
// through one.
func (c *Client) LinkStatus(ctx context.Context, path string) (FileStatus, error) {
	return c.status(ctx, path, "op=GETFILELINKSTATUS")
}

// Stat reads the status of path, a symbolic link's own at path
// (Status, else LinkStatus): ErrUnresolvedLink only for a path through a
// link.
func (c *Client) Stat(ctx context.Context, path string) (FileStatus, error) {
	st, err := c.Status(ctx, path)
	if errors.Is(err, ErrUnresolvedLink) {
		return c.LinkStatus(ctx, path)
	}
	return st, err
}

func (c *Client) status(ctx context.Context, path, q string) (FileStatus, error) {
	return read(ctx, c, path, q, func(body []byte) (FileStatus, bool) {
		var s struct {
			FileStatus *FileStatus `json:"FileStatus"`
		}
		if json.Unmarshal(body, &s) != nil || s.FileStatus == nil {
			return FileStatus{}, false
		}
		return *s.FileStatus, true
	})
}

// read asks a NameNode for op on path, retrying as objhttp.Do does, and
// returns a 200's body decoded by decode, which reports whether the body
// held the answer: one that did not is objhttp.ErrSyntax.
func read[T any](ctx context.Context, c *Client, path, query string, decode func([]byte) (T, bool)) (T, error) {
	target := "/webhdfs/v1" + escape(path, true) + "?" + query
	if c.user != "" {
		target += "&user.name=" + escape(c.user, false)
	}
	return objhttp.Do(ctx, c.Retry, &c.Tally, func(ctx context.Context) (T, error) {
		i := int(c.active.Load())
		body, err := c.get(ctx, c.nn[i], target)
		if err == nil {
			if v, ok := decode(body); ok {
				return v, nil
			}
			err = fmt.Errorf("%w: WebHDFS %s", objhttp.ErrSyntax, c.nn[i].Host)
		}
		ex := exception(err)
		switch ex {
		case standbyException:
			c.inc(cStandby)
		case retriableException:
			c.inc(cRetriable)
		}
		// An observer that cannot serve a read answers
		// ObserverRetryOnActiveException.
		if ex == standbyException || ex == observerRetryException || objhttp.Transport(objhttp.Normalize(err).Cause) {
			c.failover(i)
		}
		var zero T
		return zero, err
	})
}

// failover moves reads from NameNode from to the next, unless another
// attempt already moved them.
func (c *Client) failover(from int) {
	if to := (from + 1) % len(c.nn); to != from && c.active.CompareAndSwap(int64(from), int64(to)) {
		c.inc(cFailovers)
	}
}

// get sends one GET of target to NameNode nn and returns a 200's body.
func (c *Client) get(ctx context.Context, nn *url.URL, target string) ([]byte, error) {
	actx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var capture objhttp.Capture
	req, err := http.NewRequestWithContext(objhttp.WithCapture(actx, &capture), http.MethodGet, nn.String()+target, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", buildinfo.UserAgent())
	h := c.http[(c.next.Add(1)-1)%uint64(len(c.http))]
	done := c.Tally.Attempt()
	resp, err := h.Do(req)
	done()
	if err != nil {
		if tl, ok := errors.AsType[*objhttp.TooLargeError](err); ok {
			// Inside the GuardError, whose cause objhttp.Normalize keeps
			// (objhttp.Cause): the advice reaches the run's error.
			err = &objhttp.GuardError{Err: fmt.Errorf("%w: lower the NameNode's dfs.ls.limit", tl)}
		}
		return nil, objhttp.Timeout(actx, ctx, c.timeout, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body) // the Guard already bounded and read it
		return nil, responseFailure(resp, body, c.timeout)
	}
	return capture.Body, nil
}

// escape percent-encodes every byte of s but letters, digits, "-._~" and,
// in a path, '/': a name's bytes reach the NameNode as they are, whatever
// they are (';', '%', '+', '?', '#', a space).
func escape(s string, path bool) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		switch ch := s[i]; {
		case 'a' <= ch && ch <= 'z', 'A' <= ch && ch <= 'Z', '0' <= ch && ch <= '9', strings.IndexByte("-._~", ch) >= 0, path && ch == '/':
			b.WriteByte(ch)
		default:
			fmt.Fprintf(&b, "%%%02X", ch)
		}
	}
	return b.String()
}
