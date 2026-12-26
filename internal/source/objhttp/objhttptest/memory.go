// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package objhttptest

import (
	"net/http"
	"net/http/httptest"
)

// InMemory is a client whose requests h answers without a connection, so
// that in a synctest bubble the time h takes is the bubble's. A handler that
// waits ends with its request's context, as one behind a server does; the
// request then fails, whatever h answered.
func InMemory(h http.HandlerFunc) *http.Client {
	return &http.Client{Transport: handler(h)}
}

type handler http.HandlerFunc

func (h handler) RoundTrip(r *http.Request) (*http.Response, error) {
	req := r.Clone(r.Context())
	if req.Body == nil {
		req.Body = http.NoBody
	}
	defer req.Body.Close() // a RoundTripper closes the body, on errors too
	rec := httptest.NewRecorder()
	h(rec, req)
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	resp := rec.Result()
	resp.Request = r
	return resp, nil
}
