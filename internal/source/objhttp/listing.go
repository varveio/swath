// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package objhttp

import (
	"errors"
	"fmt"
	"net"
	"net/http"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/reader/listing"
)

// ListingClass is the class of the listing contract (reader/listing) that
// a client's failure err falls in. It reads the failure as Label does for
// the command's outcome, so a library call and the command class one
// failure alike:
//
//   - a source refused before listing (source.ErrUnsupported, exit 2 in
//     the command) and a class unsupported are ErrUnsupported;
//   - a broken listing contract (source.ErrProtocol, ErrInvalidPage) is
//     ErrInvalidPage;
//   - auth and access_denied are ErrAuth;
//   - not_found is ErrNotFound: the bucket is not there;
//   - region_redirect is ErrInvalidRequest: the bucket is there, and the
//     source is configured with another region than its own;
//   - an answer outside 2xx that is not transient and has no class of its
//     own, such as a 400, is ErrUnsupported: asking again changes nothing;
//   - anything else, a failure that outlasted the retries (throttle,
//     timeout, parse, a server error, a transport failure, unreachable) or
//     one that does not pass (a certificate refused), is ErrUnavailable.
//
// The caller tells its context's own end apart first: it is no class.
func ListingClass(err error) error {
	switch {
	case errors.Is(err, source.ErrUnsupported):
		return listing.ErrUnsupported
	case errors.Is(err, source.ErrProtocol), errors.Is(err, ErrInvalidPage):
		return listing.ErrInvalidPage
	}

	f := Normalize(err)
	switch f.Class {
	case ClassAuth, ClassAccessDenied:
		return listing.ErrAuth
	case ClassThrottle:
		return listing.ErrUnavailable
	case ClassNotFound:
		return listing.ErrNotFound
	case ClassRegionRedirect:
		return listing.ErrInvalidRequest
	case ClassUnsupported:
		return listing.ErrUnsupported
	}
	if !f.Transient && f.Status >= 400 && f.Status < 500 {
		return listing.ErrUnsupported
	}
	return listing.ErrUnavailable
}

// Classed is err wrapped in its class (ListingClass): errors.Is matches
// both, and its message is the class's, then err's.
func Classed(err error) error {
	return fmt.Errorf("%w: %w", ListingClass(err), err)
}

// PlacementError keeps a placement failure's classification, numeric status,
// and DNS flags without exposing untrusted provider diagnostics in the error chain.
func PlacementError(err error, provider string) error {
	return boundedError(err, provider, true)
}

// AttemptError bounds the error handed to a request observer.
func AttemptError(err error, provider string) error {
	return boundedError(err, provider, false)
}

func boundedError(err error, provider string, placement bool) error {
	if err == nil {
		return nil
	}
	f := *Normalize(err)
	class := ListingClass(err)
	if placement {
		switch f.Status {
		case http.StatusNotFound:
			class = listing.ErrNotFound
		case http.StatusUnauthorized, http.StatusForbidden:
			class = listing.ErrAuth
		}
		if class != listing.ErrNotFound && class != listing.ErrAuth {
			class = listing.ErrUnavailable
		}
		f.Code = ""
	} else {
		if f.Status == 0 {
			var status interface{ HTTPStatusCode() int }
			if errors.As(err, &status) {
				f.Status = status.HTTPStatusCode()
				switch f.Status {
				case http.StatusUnauthorized, http.StatusForbidden:
					class = listing.ErrAuth
				case http.StatusNotFound:
					class = listing.ErrNotFound
				}
			}
		}
		f.Code = attemptCode(provider, f.Code)
		f.Wait = 0
	}
	f.Cause = class
	if f.Status != 0 {
		detail := fmt.Sprint(f.Status)
		if provider != "" {
			detail = provider + " " + detail
		}
		if f.Code != "" {
			detail += " " + f.Code
		}
		f.Cause = fmt.Errorf("%w: %s", class, detail)
	} else if placement {
		var dns *net.DNSError
		if errors.As(err, &dns) {
			f.Cause = placementDNSCause{
				class: class,
				dns: &net.DNSError{
					IsNotFound:  dns.IsNotFound,
					IsTemporary: dns.IsTemporary,
					IsTimeout:   dns.IsTimeout,
				},
			}
		}
	}
	f.placement = placement
	return &f
}

func init() {
	source.PlacementOf = func(node error) (int, string, bool, bool) {
		f, ok := node.(*Failure)
		if !ok || !f.placement {
			return 0, "", false, false
		}
		return f.Status, string(f.Class), f.Transient, true
	}
}

// attemptCode admits only exact provider codes and reasons known to Swath.
func attemptCode(provider, code string) string {
	switch provider {
	case "S3":
		switch code {
		case "AccessDenied", "AllAccessDisabled", "AuthorizationHeaderMalformed", "ExpiredToken",
			"ExpiredTokenException", "InternalError", "InvalidAccessKeyId", "InvalidToken",
			"NoSuchBucket", "NoSuchKey", "PermanentRedirect", "RequestLimitExceeded",
			"RequestThrottled", "RequestTimeout", "ServiceUnavailable", "SignatureDoesNotMatch",
			"SlowDown", "Throttling", "ThrottlingException", "TokenRefreshRequired", "TooManyRequestsException":
			return code
		}
	case "GCS":
		switch code {
		case "authError", "backendError", "forbidden", "invalid", "notFound", "rateLimitExceeded", "userRateLimitExceeded":
			return code
		}
	case "Azure Blob":
		switch code {
		case "AuthenticationFailed", "AuthorizationFailure", "AuthorizationPermissionMismatch", "BlobNotFound",
			"ContainerNotFound", "InternalError", "InvalidAuthenticationInfo", "NoAuthenticationInformation",
			"OperationTimedOut", "ServerBusy":
			return code
		}
	}
	return ""
}

type placementDNSCause struct {
	class error
	dns   *net.DNSError
}

func (c placementDNSCause) Error() string {
	return c.class.Error()
}

func (c placementDNSCause) Unwrap() []error {
	return []error{c.class, c.dns}
}
