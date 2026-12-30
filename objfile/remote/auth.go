// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package remote

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"cloud.google.com/go/auth"
)

const (
	defaultUniverseDomain = "googleapis.com"
	quotaProjectHeader    = "X-Goog-User-Project"
)

// gcsAuthTransport authorizes HTTP requests with Google credentials, attaching
// a cached token and any credential-derived quota project header, and rejecting
// credentials configured for another universe domain.
type gcsAuthTransport struct {
	base         http.RoundTripper
	creds        *auth.Credentials
	quotaProject string
}

func newGCSAuthTransport(ctx context.Context, base http.RoundTripper, creds *auth.Credentials) (*gcsAuthTransport, error) {
	if base == nil {
		base = http.DefaultTransport
	}
	qp, err := creds.QuotaProjectID(ctx)
	if err != nil {
		return nil, err
	}
	creds.TokenProvider = auth.NewCachedTokenProvider(creds.TokenProvider, nil)
	return &gcsAuthTransport{
		base:         base,
		creds:        creds,
		quotaProject: qp,
	}, nil
}

func (t *gcsAuthTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	reqBodyClosed := false
	if req.Body != nil {
		defer func() {
			if !reqBodyClosed {
				_ = req.Body.Close()
			}
		}()
	}
	tok, err := t.creds.Token(req.Context())
	if err != nil {
		return nil, err
	}
	if tok == nil {
		return nil, errors.New("remote: token provider returned nil token")
	}
	if tok.MetadataString("auth.google.tokenSource") != "compute-metadata" {
		ud, err := t.creds.UniverseDomain(req.Context())
		if err != nil {
			return nil, err
		}
		if ud != "" && ud != defaultUniverseDomain {
			return nil, fmt.Errorf("remote: credentials universe domain %q does not match %q", ud, defaultUniverseDomain)
		}
	}
	req2 := req.Clone(req.Context())
	if req2.Header == nil {
		req2.Header = make(http.Header)
	}
	tokType := tok.Type
	if tokType == "" {
		tokType = "Bearer"
	}
	req2.Header.Set("Authorization", tokType+" "+tok.Value)
	if t.quotaProject != "" && req2.Header.Get(quotaProjectHeader) == "" {
		req2.Header.Set(quotaProjectHeader, t.quotaProject)
	}
	reqBodyClosed = true
	return t.base.RoundTrip(req2)
}

// CloseIdleConnections closes the idle connections of the base transport.
func (t *gcsAuthTransport) CloseIdleConnections() {
	if c, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

// billedTo has every request billed to project: userProject is the JSON API's
// parameter for a requester-pays bucket, and the header keeps the
// credentials' own quota project from being named beside it.
type billedTo struct {
	next    http.RoundTripper
	project string
}

func (t billedTo) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	q := req.URL.Query()
	q.Set("userProject", t.project)
	req.URL.RawQuery = q.Encode()
	req.Header.Set(quotaProjectHeader, t.project)
	return t.next.RoundTrip(req)
}
