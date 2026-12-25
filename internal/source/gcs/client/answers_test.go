// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/source/objhttp"
)

func jsonError(status int, code int, reason string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		fmt.Fprintf(w, `{"error":{"code":%d,"message":"m","errors":[{"reason":%q}]}}`, code, reason)
	}
}

// cutError writes the status line, a Content-Length of 1,000 and the start
// of a JSON error body naming reason, then closes the connection: a real
// HTTP truncation of an error answer.
func cutError(status int, reason string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		conn, bw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		fmt.Fprintf(bw, "HTTP/1.1 %d %s\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n"+
			`{"error":{"code":%d,"message":"m","errors":[{"reason":%q`, status, http.StatusText(status), status, reason)
		bw.Flush()
	}
}

func body(status int, s string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		io.WriteString(w, s)
	}
}

// padded is a valid empty listing of exactly n bytes (trailing spaces).
func padded(n int) string {
	s := `{"kind":"storage#objects"}`
	return s + strings.Repeat(" ", n-len(s))
}

const maxBody = 16 << 20

// answer is the *Error an answer must surface: status, reason, message
// (a redirect's: "redirect to TARGET (not followed)", TARGET without its
// query, which a signed URL's credentials are).
type answer struct {
	status          int
	reason, message string
}

// The retry decision a row states: a retried failure takes all 3 attempts
// of TestAnswers' policy and ends exhausted; a final one takes 1.
const (
	retried = true
	final   = false
)

// empty is the page an objects envelope without items or prefixes reads as.
var empty = &Page{Items: []Object{}}

// TestAnswers: for each scripted answer, the client ends in the stated
// class with the stated retry decision under a 3-attempt policy (a
// retried failure is retried to exhaustion, a final one is not), and the
// counters that decision and class give (attempts and retries; throttles,
// timeouts or parse failures counted per attempt of that class); it
// surfaces the service's answer as an *Error by the HTTP status sent (the
// body's code ignored; a 400 names its query, exactly), reads exactly the
// stated page, and only from a 200 objects envelope, and follows no redirect.
// The rows are the contract the
// generated client does not give: it reads EOF, null, {} and an error
// member as an empty page, and any 2xx as success.
func TestAnswers(t *testing.T) {
	var target atomic.Int64
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { target.Add(1) }))
	defer other.Close()
	redirect := func(status int) func(http.ResponseWriter, *http.Request) {
		return func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, other.URL+"/storage/v1/b/b/o?X-Goog-Signature=secret", status)
		}
	}
	// esc is a backslash, spelled out so that the escaped fixtures below
	// (\u0065 for e) stay escaped in the source as on the wire
	const esc = `\`
	moved := "redirect to " + other.URL + "/storage/v1/b/b/o (not followed)"
	for _, c := range []struct {
		name  string
		serve func(http.ResponseWriter, *http.Request)
		class objhttp.Class // "" for a page
		retry bool
		page  *Page // the page read, for class ""
		*answer
	}{
		{"429 rateLimitExceeded", jsonError(429, 429, "rateLimitExceeded"), objhttp.ClassThrottle, retried, nil, &answer{429, "rateLimitExceeded", "m"}},
		{"503", jsonError(503, 503, "backendError"), objhttp.ClassOther, retried, nil, &answer{503, "backendError", "m"}},
		{"500", jsonError(500, 500, "internalError"), objhttp.ClassOther, retried, nil, &answer{500, "internalError", "m"}},
		{"408", jsonError(408, 408, ""), objhttp.ClassTimeout, retried, nil, &answer{408, "", "m"}},
		{"403 forbidden", jsonError(403, 403, "forbidden"), objhttp.ClassAccessDenied, final, nil, &answer{403, "forbidden", "m"}},
		{"403 rateLimitExceeded", jsonError(403, 403, "rateLimitExceeded"), objhttp.ClassThrottle, retried, nil, &answer{403, "rateLimitExceeded", "m"}},
		// A listing's 404 notFound is a missing bucket (a missing prefix
		// lists empty); a 404 without that reason (a wrong endpoint path, a
		// proxy) is not labeled.
		{"404", jsonError(404, 404, "notFound"), objhttp.ClassNotFound, final, nil, &answer{404, "notFound", "m"}},
		{"404 no reason", body(404, `{"error":{"code":404,"message":"no route"}}`), objhttp.ClassOther, final, nil, &answer{404, "", "no route"}},
		{"404 not JSON", body(404, `Not Found`), objhttp.ClassOther, final, nil, &answer{404, "", "Not Found for /storage/v1/b/b/o"}},
		{"404 another reason", jsonError(404, 404, "noSuchUpload"), objhttp.ClassOther, final, nil, &answer{404, "noSuchUpload", "m"}},
		// The Guard keeps a cut error answer's status and the bytes read:
		// the status decides, as for the complete answer (a body cut before
		// its reason gives none). An answer without an error envelope says
		// its status's text and the path asked for.
		{"403 connection cut mid-body", cutError(403, "forbidden"), objhttp.ClassAccessDenied, final, nil, &answer{403, "", "Forbidden for /storage/v1/b/b/o"}},
		{"503 connection cut mid-body", cutError(503, "backendError"), objhttp.ClassOther, retried, nil, &answer{503, "", "Service Unavailable for /storage/v1/b/b/o"}},
		{"400", jsonError(400, 400, "invalid"), objhttp.ClassOther, final, nil, &answer{400, "invalid", "m"}},
		{"401 not JSON", body(401, "denied"), objhttp.ClassAuth, final, nil, &answer{401, "", "Unauthorized for /storage/v1/b/b/o"}},
		// the HTTP status, not the body's code (googleapi.Error.Code)
		{"503 whose body says 400", jsonError(503, 400, "invalid"), objhttp.ClassOther, retried, nil, &answer{503, "invalid", "m"}},
		{"404 whose body says 429", jsonError(404, 429, "notFound"), objhttp.ClassNotFound, final, nil, &answer{404, "notFound", "m"}},
		{"301", redirect(301), objhttp.ClassOther, final, nil, &answer{301, "", moved}},
		{"302", redirect(302), objhttp.ClassOther, final, nil, &answer{302, "", moved}},
		{"307", redirect(307), objhttp.ClassOther, final, nil, &answer{307, "", moved}},
		{"200 error envelope", body(200, `{"error":{"code":503,"message":"backend"}}`), objhttp.ClassParse, retried, nil, nil},
		{"200 error null", body(200, `{"error":null}`), objhttp.ClassParse, retried, nil, nil},
		{"200 null", body(200, `null`), objhttp.ClassParse, retried, nil, nil},
		{"200 array", body(200, `[]`), objhttp.ClassParse, retried, nil, nil},
		{"200 empty", body(200, ``), objhttp.ClassParse, retried, nil, nil},
		{"200 trailing JSON", body(200, `{"kind":"storage#objects"} {}`), objhttp.ClassParse, retried, nil, nil},
		{"200 kind", body(200, `{"kind":"storage#objects"}`), "", final, empty, nil},
		// an objects envelope names its kind (the production selector asks for it)
		{"200 {} without kind", body(200, `{}`), objhttp.ClassParse, retried, nil, nil},
		{"200 kind with error member", body(200, `{"kind":"storage#objects","error":{"code":503}}`), objhttp.ClassParse, retried, nil, nil},
		{"200 kind with error null", body(200, `{"kind":"storage#objects","error":null}`), objhttp.ClassParse, retried, nil, nil},
		// the backslash branch of the pre-filter: no "error" in the bytes,
		// one in the decoded key
		{"200 kind with escaped error key", body(200, `{"kind":"storage#objects","`+esc+`u0065rror":{}}`), objhttp.ClassParse, retried, nil, nil},
		{"200 kind with ERROR key", body(200, `{"kind":"storage#objects","ERROR":1}`), objhttp.ClassParse, retried, nil, nil},
		{"200 error only in a name", body(200, `{"kind":"storage#objects","items":[{"name":"\"error\""}],"prefixes":["error/"],"nextPageToken":"t\"error\""}`), "", final,
			&Page{Items: []Object{{Name: `"error"`}}, Prefixes: []string{"error/"}, NextPageToken: `t"error"`}, nil},
		{"200 escaped name", body(200, `{"kind":"storage#objects","items":[{"name":"a`+esc+`u0062\\\"c","size":"3","generation":"7"}]}`), "", final,
			&Page{Items: []Object{{Name: `ab\"c`, Size: 3, Generation: 7}}}, nil},
		{"200 cut mid-object", body(200, `{"kind":"storage#objects","items":[{"na`), objhttp.ClassParse, retried, nil, nil},
		{"200 16 MiB", body(200, padded(maxBody)), "", final, empty, nil},
		{"200 16 MiB + 1", body(200, padded(maxBody+1)), objhttp.ClassOther, final, nil, nil},
		// any 2xx but 200 is not a listing: an answer, class other
		{"201", body(201, `{"kind":"storage#objects"}`), objhttp.ClassOther, final, nil, &answer{201, "", ""}},
		{"201 garbled", body(201, `{"kind":`), objhttp.ClassOther, final, nil, &answer{201, "", ""}},
		{"204", body(204, ``), objhttp.ClassOther, final, nil, &answer{204, "", ""}},
		{"201 throttle reason", jsonError(201, 201, "rateLimitExceeded"), objhttp.ClassThrottle, retried, nil, &answer{201, "rateLimitExceeded", "m"}},
		{"202 forbidden reason", jsonError(202, 202, "forbidden"), objhttp.ClassOther, final, nil, &answer{202, "forbidden", "m"}},
		{"202 not JSON", body(202, `accepted`), objhttp.ClassOther, final, nil, &answer{202, "", ""}},
		{"size over int64", body(200, `{"kind":"storage#objects","items":[{"name":"a","size":"9223372036854775808"}]}`), objhttp.ClassParse, retried, nil, nil},
		{"size not a number", body(200, `{"kind":"storage#objects","items":[{"name":"a","size":"x"}]}`), objhttp.ClassParse, retried, nil, nil},
		{"size negative", body(200, `{"kind":"storage#objects","items":[{"name":"a","size":"-1"}]}`), objhttp.ClassParse, retried, nil, nil},
		{"numeric size and generations", body(200, `{"kind":"storage#objects","items":[{"name":"a","size":42,"generation":7,"metageneration":2}]}`), "", final,
			&Page{Items: []Object{{Name: "a", Size: 42, Generation: 7, Metageneration: 2}}}, nil},
		{"numeric size over int64", body(200, `{"kind":"storage#objects","items":[{"name":"a","size":9223372036854775808}]}`), objhttp.ClassParse, retried, nil, nil},
		{"numeric size negative", body(200, `{"kind":"storage#objects","items":[{"name":"a","size":-1}]}`), objhttp.ClassParse, retried, nil, nil},
		{"numeric size float", body(200, `{"kind":"storage#objects","items":[{"name":"a","size":1.5}]}`), objhttp.ClassParse, retried, nil, nil},
		{"generation not a number", body(200, `{"kind":"storage#objects","items":[{"name":"a","generation":"x"}]}`), objhttp.ClassParse, retried, nil, nil},
		{"malformed updated", body(200, `{"kind":"storage#objects","items":[{"name":"a","updated":"2026-02-19"}]}`), objhttp.ClassParse, retried, nil, nil},
		{"malformed timeCreated", body(200, `{"kind":"storage#objects","items":[{"name":"a","timeCreated":"yesterday"}]}`), objhttp.ClassParse, retried, nil, nil},
		{"null item", body(200, `{"kind":"storage#objects","items":[null]}`), objhttp.ClassParse, retried, nil, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(c.serve))
			defer srv.Close()
			target.Store(0)
			cli, err := New(context.Background(), Config{Endpoint: srv.URL + "/storage/v1/", Anonymous: true, Retry: objhttp.Retry{MaxAttempts: 3, BaseBackoff: time.Microsecond, MaxBackoff: time.Microsecond},
				RequestTimeout: 5 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			p, err := cli.List(context.Background(), &ListInput{Bucket: "b", Prefix: "p"})
			if target.Load() != 0 {
				t.Errorf("a redirect was followed")
			}
			if cls := objhttp.Classify(err); cls != c.class {
				t.Fatalf("class %q, want %q (err %v)", cls, c.class, err)
			}
			if !reflect.DeepEqual(p, c.page) {
				t.Errorf("page %+v, want %+v", p, c.page)
			}
			attempts := int64(1)
			if c.retry {
				attempts = 3
			}
			per := func(class objhttp.Class) int64 {
				if c.class == class {
					return attempts
				}
				return 0
			}
			want := objhttp.Counts{Attempts: attempts, Retries: attempts - 1, Throttles: per(objhttp.ClassThrottle),
				Timeouts: per(objhttp.ClassTimeout), ParseFailures: per(objhttp.ClassParse)}
			if n := cli.Counters(); n.Attempts != want.Attempts || n.Retries != want.Retries || n.Throttles != want.Throttles ||
				n.Timeouts != want.Timeouts || n.ParseFailures != want.ParseFailures {
				t.Errorf("counters %+v, want %+v", n, want)
			}
			var exhausted *objhttp.ExhaustedError
			if errors.As(err, &exhausted) != c.retry {
				t.Errorf("retry %v, error %v", c.retry, err)
			}
			var e *Error
			if errors.As(err, &e) != (c.answer != nil) {
				t.Fatalf("answer %v, want %+v", err, c.answer)
			}
			if e == nil {
				return
			}
			if e.Status != c.status || e.Reason != c.reason || e.Message != c.message {
				t.Errorf("answer %+v, want %+v", e, *c.answer)
			}
			var query url.Values
			if c.status == http.StatusBadRequest {
				// the request's own query, as the client sent it
				query = url.Values{"alt": {"json"}, "prettyPrint": {"false"}, "projection": {"noAcl"}, "prefix": {"p"}}
			}
			got, perr := url.ParseQuery(e.Query)
			if perr != nil || (query == nil) != (e.Query == "") || query != nil && !reflect.DeepEqual(got, query) {
				t.Errorf("query %q, want %v", e.Query, query)
			}
		})
	}
}

// TestErrorPageThenValidPage: a 200 carrying an error member beside its
// kind is retried as a parse failure, and the retry's page is the answer.
func TestErrorPageThenValidPage(t *testing.T) {
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			io.WriteString(w, `{"kind":"storage#objects","error":{"code":503,"message":"backend"}}`)
			return
		}
		io.WriteString(w, `{"kind":"storage#objects","items":[{"name":"a","size":"1"}]}`)
	}))
	defer srv.Close()
	c, err := New(context.Background(), Config{Endpoint: srv.URL + "/storage/v1/", Anonymous: true, Retry: objhttp.Retry{MaxAttempts: 3, BaseBackoff: time.Microsecond, MaxBackoff: time.Microsecond}})
	if err != nil {
		t.Fatal(err)
	}
	p, err := c.List(context.Background(), &ListInput{Bucket: "b"})
	if err != nil || len(p.Items) != 1 || p.Items[0].Name != "a" {
		t.Fatalf("page %+v, err %v", p, err)
	}
	if got := c.Counters(); got.Attempts != 2 || got.Retries != 1 || got.ParseFailures != 1 {
		t.Fatalf("counters %+v", got)
	}
}

// TestBadRequestHidesPageToken: the text of a 400 shows what the listing
// asked for and not the page token it continues from, as the request log
// does, also where the service's message repeats the request.
func TestBadRequestHidesPageToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// the page token as it is, and the query as sent
		body(400, fmt.Sprintf(`{"error":{"message":"Invalid page token: %s in %s","errors":[{"reason":"invalid"}]}}`, r.URL.Query().Get("pageToken"), r.URL.RawQuery))(w, r)
	}))
	defer srv.Close()
	c, err := New(t.Context(), Config{Endpoint: srv.URL + "/storage/v1/", Anonymous: true, Retry: objhttp.Retry{MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.List(t.Context(), &ListInput{Bucket: "b", Prefix: "p/", PageToken: "CiCURSOR+/==", MaxResults: 7})
	if err == nil || strings.Contains(err.Error(), "CURSOR") || !strings.Contains(err.Error(), "maxResults=7&") || !strings.Contains(err.Error(), "prefix=p%2F") {
		t.Fatalf("%v, want the prefix and the page size without the page token", err)
	}
	if !strings.Contains(err.Error(), "Invalid page token: [redacted] in ") {
		t.Fatalf("%v, want the service's message without the page token", err)
	}
}

// TestTransportErrorHidesPageToken: a request that got no answer names its
// URL without the page token, and is still the transport's failure, asked
// again.
func TestTransportErrorHidesPageToken(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	c, err := New(t.Context(), Config{Endpoint: srv.URL + "/storage/v1/", Anonymous: true, Retry: objhttp.Retry{MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.List(t.Context(), &ListInput{Bucket: "b", Prefix: "p/", PageToken: "CiCURSOR+/==", MaxResults: 7})
	e, ok := errors.AsType[*url.Error](err)
	if !ok || e.Op != "Get" || !errors.As(err, new(*net.OpError)) || !objhttp.Requeue(err) {
		t.Fatalf("not a transport failure to ask again: %v", err)
	}
	if strings.Contains(err.Error(), "CURSOR") || !strings.Contains(e.URL, "/storage/v1/b/b/o?") || !strings.Contains(e.URL, "&maxResults=7&[redacted]&prefix=p%2F&") {
		t.Fatalf("the URL without the page token: %v", err)
	}
}
