// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"

	"github.com/varveio/swath/internal/source/objhttp"
)

// The headers and values the client sends or reads.
const (
	headerErrorCode        = "x-ms-error-code"
	headerRetryAfter       = "Retry-After"
	headerHNSEnabled       = "x-ms-is-hns-enabled"
	headerNamespaceEnabled = "x-ms-namespace-enabled"
	headerVersion          = "x-ms-version"
	headerAuthorization    = "Authorization"
	headerUserAgent        = "User-Agent"
	headerLocation         = "Location"
	maxErrorBody           = 64 << 10 // an error body read for its code and message
)

// Error is a non-200 answer.
type Error struct {
	Status int
	// Code is x-ms-error-code, else the decoded XML Code or azcore's
	// body code (JSON included), scrubbed of the SAS and capped at 64 KiB.
	Code    string
	Message string
	Query   string // the request's query without the SAS, on a 400; Error shows it redacted (objhttp.ShownQuery)
	// Wait is the answer's Retry-After (0 when absent).
	Wait time.Duration
}

func (e *Error) Error() string {
	s := fmt.Sprintf("Azure Blob %d", e.Status)
	if e.Code != "" {
		s += " " + e.Code
	}
	if e.Message != "" {
		s += ": " + e.Message
	}
	if e.Query != "" {
		s += " (request ?" + objhttp.ShownQuery(e.Query) + ")"
	}
	return s
}

// retryAfter reads a Retry-After header: delay seconds or an HTTP date
// (relative to now); 0 when absent, malformed, negative or past.
func retryAfter(v string, now time.Time) time.Duration {
	if v == "" {
		return 0
	}
	if strings.Trim(v, "0123456789") == "" {
		// Delay seconds, saturating: a value past any Duration is the
		// largest one (the caller caps it at the request timeout).
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil || n > uint64(math.MaxInt64/time.Second) {
			return time.Duration(math.MaxInt64/time.Second) * time.Second
		}
		return time.Duration(n) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil && t.After(now) {
		return t.Sub(now) // saturates at the largest Duration
	}
	return 0
}

// Failure keeps Azure's code-sensitive 500 policy. A generic 500 (or 501)
// is terminal even though other providers retry it.
func (e *Error) Failure() objhttp.Failure {
	f := objhttp.Failure{Status: e.Status, Code: e.Code, Wait: e.Wait}
	switch e.Status {
	case 408, 429, 502, 503, 504:
		f.Transient = true
	case 500:
		f.Transient = e.Code == string(bloberror.OperationTimedOut) || e.Code == string(bloberror.InternalError)
	}
	switch bloberror.Code(e.Code) {
	case bloberror.NoAuthenticationInformation, bloberror.AuthenticationFailed, bloberror.InvalidAuthenticationInfo:
		f.Class = objhttp.ClassAuth
	case bloberror.AuthorizationFailure, bloberror.AuthorizationPermissionMismatch:
		f.Class = objhttp.ClassAccessDenied
	case bloberror.ServerBusy:
		f.Throttle = true
	case bloberror.OperationTimedOut:
		f.Timeout = true
	case bloberror.ContainerNotFound:
		// The container only: BlobNotFound and other 404 codes are not.
		f.Class = objhttp.ClassNotFound
	case bloberror.InternalError:
	default:
		switch e.Status {
		case 429:
			f.Throttle = true
		case 408:
			f.Timeout = true
		case 401:
			f.Class = objhttp.ClassAuth
		case 403:
			f.Class = objhttp.ClassAccessDenied
		}
	}
	return f
}

// observer reports the client's attempts, their errors showing only exact
// codes known to swath.
var observer = objhttp.AttemptObserver{
	Provider: "Azure Blob",
	Codes: []string{
		"AuthenticationFailed", "AuthorizationFailure", "AuthorizationPermissionMismatch", "BlobNotFound",
		"ContainerNotFound", "InternalError", "InvalidAuthenticationInfo", "NoAuthenticationInformation",
		"OperationTimedOut", "ServerBusy",
	},
}
