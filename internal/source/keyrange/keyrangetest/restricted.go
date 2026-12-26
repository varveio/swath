// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package keyrangetest

import (
	"net/http"
	"slices"
	"strings"
	"sync"
)

// Restricted is a store's policy that allows listing only at and below its
// prefixes, and keeps the prefixes it refused.
type Restricted struct {
	mu               sync.Mutex
	allowed, refused []string
}

// NewRestricted allows prefixes.
func NewRestricted(prefixes ...string) *Restricted { return &Restricted{allowed: prefixes} }

// SetAllowed allows prefixes from now on, in place of the earlier ones; ""
// allows every prefix.
func (r *Restricted) SetAllowed(prefixes ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.allowed = prefixes
}

// Allows reports whether a listing of prefix is allowed.
func (r *Restricted) Allows(prefix string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if slices.ContainsFunc(r.allowed, func(a string) bool { return strings.HasPrefix(prefix, a) }) {
		return true
	}
	r.refused = append(r.refused, prefix)
	return false
}

// Refused is the prefixes refused since the last call, in request order.
func (r *Restricted) Refused() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.refused
	r.refused = nil
	return out
}

// Handler is h, an S3, Google Cloud Storage or Azure Blob fake, under the
// policy: a refused listing is answered 403 as that service answers it.
func (r *Restricted) Handler(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		q := req.URL.Query()
		var header, value, body string
		switch {
		case q.Has("list-type"):
			header, value = "Content-Type", "application/xml"
			body = `<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`
		case q.Get("comp") == "list":
			header, value = "x-ms-error-code", "AuthorizationPermissionMismatch"
		case strings.HasSuffix(req.URL.Path, "/o"):
			header, value = "Content-Type", "application/json"
			body = `{"error":{"code":403,"message":"no storage.objects.list access","errors":[{"reason":"forbidden"}]}}`
		default:
			h.ServeHTTP(w, req)
			return
		}
		if r.Allows(q.Get("prefix")) {
			h.ServeHTTP(w, req)
			return
		}
		w.Header().Set(header, value)
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(body))
	})
}
