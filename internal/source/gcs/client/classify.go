// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import "github.com/varveio/swath/internal/source/objhttp"

// Failure preserves reason-sensitive throttling, including a 403, and
// labels a missing bucket not_found.
func (e *Error) Failure() objhttp.Failure {
	f := objhttp.Failure{Status: e.Status, Code: e.Reason}
	f.Throttle = e.Status == 429 || e.Reason == "rateLimitExceeded" || e.Reason == "userRateLimitExceeded"
	f.Timeout = !f.Throttle && e.Status == 408
	f.Transient = f.Throttle || e.Status >= 500 || e.Status == 408
	if !f.Transient {
		switch e.Status {
		case 401:
			f.Class = objhttp.ClassAuth
		case 403:
			f.Class = objhttp.ClassAccessDenied
		case 404:
			// objects.list and buckets.get answer 404 notFound for a
			// missing bucket (a missing prefix lists empty); objects.get
			// answers it for a missing object or bucket alike, which a
			// lookup tells apart with buckets.get. A 404 without that
			// reason (a wrong endpoint path) is not labeled.
			if e.Reason == "notFound" {
				f.Class = objhttp.ClassNotFound
			}
		}
	}
	return f
}

// observer reports the client's attempts, their errors showing only exact
// reasons known to swath.
var observer = objhttp.AttemptObserver{
	Provider: "GCS",
	Codes: []string{
		"authError", "backendError", "forbidden", "invalid", "notFound", "rateLimitExceeded", "userRateLimitExceeded",
	},
}
