// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package webhdfs

import (
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/varveio/swath/internal/source/objhttp"
)

// TestResponseFailure: an answer's decisions come from its status and its
// RemoteException's class name, which tells the 403s apart.
func TestResponseFailure(t *testing.T) {
	type want struct {
		transient, throttle bool
		class               objhttp.Class
		wait                time.Duration
		notFound            bool
	}
	for _, c := range []struct {
		status     int
		exception  string
		message    string
		retryAfter string
		want       want
	}{
		{429, "", "", "2", want{transient: true, throttle: true, class: objhttp.ClassThrottle, wait: 2 * time.Second}},
		{503, "", "", "999", want{transient: true, throttle: true, class: objhttp.ClassThrottle, wait: 30 * time.Second}},
		{503, "", "", "Fri, 31 Dec 2099 23:59:59 GMT", want{transient: true, throttle: true, class: objhttp.ClassThrottle, wait: 30 * time.Second}},
		{500, "", "", "", want{transient: true, class: objhttp.ClassOther}},
		{403, "StandbyException", "Operation category READ is not supported in state standby", "", want{transient: true, class: objhttp.ClassOther}},
		{403, "ObserverRetryOnActiveException", "", "", want{transient: true, class: objhttp.ClassOther}},
		{403, "RetriableException", "NameNode still not started", "", want{transient: true, class: objhttp.ClassOther}},
		{403, "AccessControlException", "Permission denied: user=bob", "", want{class: objhttp.ClassAccessDenied}},
		{403, "SecurityException", "", "", want{class: objhttp.ClassAuth}},
		{401, "", "", "", want{class: objhttp.ClassAuth}},
		{400, "IllegalArgumentException", `Invalid value for webhdfs parameter "op": LISTSTATUS_BATCH is not a valid GET operation.`, "", want{class: objhttp.ClassUnsupported}},
		{400, "IllegalArgumentException", "Invalid value for webhdfs parameter \"startAfter\"", "", want{class: objhttp.ClassOther}},
		{404, "FileNotFoundException", "File /x does not exist.", "", want{class: objhttp.ClassOther, notFound: true}},
		{404, "", "", "", want{class: objhttp.ClassOther}},
	} {
		body := ""
		if c.exception != "" {
			body = fmt.Sprintf(`{"RemoteException":{"exception":%q,"javaClassName":"x.%s","message":%q}}`, c.exception, c.exception, c.message)
		}
		resp := &http.Response{StatusCode: c.status, Header: http.Header{"Retry-After": {c.retryAfter}}}
		err := responseFailure(resp, []byte(body), 30*time.Second)
		f := objhttp.Normalize(err)
		got := want{f.Transient, f.Throttle, f.Class, f.Wait, errors.Is(err, ErrNotFound)}
		if got != c.want {
			t.Errorf("%d %s: %+v, want %+v (%v)", c.status, c.exception, got, c.want, err)
		}
	}
}

// TestEscape: every byte but letters, digits and "-._~" (and a path's '/')
// is percent-encoded.
func TestEscape(t *testing.T) {
	for _, c := range []struct {
		s    string
		path bool
		want string
	}{
		{"/a b/c;d%e+f?g#h", true, "/a%20b/c%3Bd%25e%2Bf%3Fg%23h"},
		{"a/b", false, "a%2Fb"},
		{"é\xff~-._", true, "%C3%A9%FF~-._"},
	} {
		if got := escape(c.s, c.path); got != c.want {
			t.Errorf("escape(%q, %t) = %q, want %q", c.s, c.path, got, c.want)
		}
	}
}
