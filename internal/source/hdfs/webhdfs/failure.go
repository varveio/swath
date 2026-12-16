// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package webhdfs

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/varveio/swath/internal/source/objhttp"
)

var (
	// ErrNotFound: the path does not exist (FileNotFoundException).
	ErrNotFound = errors.New("no such file or directory")
	// ErrUnresolvedLink: the path is at or goes through a symbolic link
	// (UnresolvedPathException).
	ErrUnresolvedLink = errors.New("a symbolic link on the path")
)

// The exceptions the client acts on, by the simple class name WebHDFS
// sends. The NameNode answers every IOException with 403, so a standby,
// a busy NameNode and a refused permission differ only by name.
const (
	standbyException       = "StandbyException"               // not the active NameNode: ask the next
	observerRetryException = "ObserverRetryOnActiveException" // an observer that cannot serve this read
	retriableException     = "RetriableException"             // busy or starting: ask again later
)

// answer is a WebHDFS answer other than 200.
type answer struct {
	failure objhttp.Failure
	message string // the exception's message, as the NameNode wrote it
}

func (a *answer) Failure() objhttp.Failure { return a.failure }

func (a *answer) Error() string {
	f := a.failure
	s := fmt.Sprintf("WebHDFS answered HTTP %d", f.Status)
	if f.Code != "" {
		s += " (" + f.Code + ")"
	}
	if a.message != "" {
		s += ": " + a.message
	}
	if f.Class == objhttp.ClassUnsupported && strings.Contains(a.message, "LISTSTATUS_BATCH") {
		s += ": listing needs LISTSTATUS_BATCH, in Hadoop 2.8 and later"
	}
	return s
}

func (a *answer) Unwrap() error {
	switch {
	case a.failure.Status == http.StatusNotFound && a.failure.Code == "FileNotFoundException":
		return ErrNotFound
	case a.failure.Code == "UnresolvedPathException":
		return ErrUnresolvedLink
	}
	return nil
}

// exception names a's exception ("" when err is no answer or has none).
func exception(err error) string {
	if a, ok := errors.AsType[*answer](err); ok {
		return a.failure.Code
	}
	return ""
}

// responseFailure reads a failed answer's RemoteException (a proxy's
// answer has none) into its retry and class decisions.
func responseFailure(resp *http.Response, body []byte, timeout time.Duration) error {
	var w struct {
		RemoteException struct {
			Exception string `json:"exception"`
			Message   string `json:"message"`
		} `json:"RemoteException"`
	}
	_ = json.Unmarshal(body, &w)
	ex := w.RemoteException
	f := objhttp.Failure{Status: resp.StatusCode, Code: ex.Exception}
	switch {
	case f.Status == http.StatusTooManyRequests || f.Status == http.StatusServiceUnavailable:
		f.Throttle, f.Transient = true, true
		f.Wait = retryAfter(resp.Header.Get("Retry-After"), time.Now(), timeout)
	case f.Status >= 500:
		f.Transient = true
	case ex.Exception == standbyException, ex.Exception == observerRetryException, ex.Exception == retriableException:
		// Transient but no throttle: the limiter is not cut for a failover
		// or a NameNode that is starting.
		f.Transient = true
	case f.Status == http.StatusUnauthorized, ex.Exception == "SecurityException", ex.Exception == "AuthorizationException":
		f.Class = objhttp.ClassAuth
	case ex.Exception == "AccessControlException":
		f.Class = objhttp.ClassAccessDenied
	case f.Status == http.StatusBadRequest && strings.HasPrefix(ex.Message, `Invalid value for webhdfs parameter "op"`):
		f.Class = objhttp.ClassUnsupported
	}
	return &answer{failure: f, message: ex.Message}
}

// retryAfter is a Retry-After value (seconds or an HTTP date) as a wait,
// at most limit.
func retryAfter(value string, now time.Time, limit time.Duration) time.Duration {
	value = strings.TrimSpace(value)
	if value != "" && strings.Trim(value, "0123456789") == "" {
		// Digits only, so not negative; a value past int64 is past any limit.
		seconds, err := strconv.ParseInt(value, 10, 64)
		if err != nil || seconds > int64(limit/time.Second) {
			return limit
		}
		return time.Duration(seconds) * time.Second
	}
	when, err := http.ParseTime(value)
	if err != nil {
		return 0
	}
	return min(max(0, when.Sub(now)), limit)
}
