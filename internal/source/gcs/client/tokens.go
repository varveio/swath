// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"errors"
	"net/http"
	"os"
	"time"

	"cloud.google.com/go/compute/metadata"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"

	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/tokensource"
)

// Tokens are the OAuth2 tokens of one set of Google credentials, shared by
// a client's requests.
type Tokens struct {
	shared *tokensource.Shared
	source string // where the credentials came from (never the secret)
	// discovered: the credentials are Application Default Credentials'
	// (objhttp.CredentialError.Discovered), not a configured file.
	discovered bool
}

// FindTokens loads the credentials of another Google API's client as New
// loads a listing's: file's, or with "" Application Default Credentials,
// for scope; ones that cannot be found or loaded are a
// *objhttp.CredentialError. Token exchanges go through hc, and outlive ctx.
func FindTokens(ctx context.Context, file, scope string, hc *http.Client) (*Tokens, error) {
	life := context.WithValue(context.WithoutCancel(ctx), oauth2.HTTPClient, hc)
	return findTokens(life, file, scope, google.FindDefaultCredentials)
}

// credentialFinder finds the credentials of a client given none: the
// client library's Application Default Credentials search, or in
// tests a fixed answer, so what the client does with each outcome does not
// depend on the host (on Google Cloud the real search finds the metadata
// server).
type credentialFinder func(ctx context.Context, scopes ...string) (*google.Credentials, error)

// findTokens is FindTokens with its search given; every refresh runs under
// life.
func findTokens(life context.Context, file, scope string, finder credentialFinder) (*Tokens, error) {
	if file == "" {
		const source = "application default credentials"
		creds, err := finder(life, scope)
		if err != nil {
			return nil, &objhttp.CredentialError{Source: source, Discovered: true, Err: err}
		}
		return &Tokens{shared: tokensource.NewShared(creds.TokenSource), source: source, discovered: true}, nil
	}
	source := "file " + file
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, &objhttp.CredentialError{Source: source, Err: err}
	}
	creds, err := google.CredentialsFromJSON(life, b, scope)
	if err != nil {
		return nil, &objhttp.CredentialError{Source: source, Err: err}
	}
	return &Tokens{shared: tokensource.NewShared(creds.TokenSource), source: source}, nil
}

// Wait is the token of a request, waited for under the attempt's deadline
// (objhttp.WaitToken); nil Tokens need none.
func (t *Tokens) Wait(ctx context.Context, timeout time.Duration) (*oauth2.Token, error) {
	if t == nil {
		return nil, nil
	}
	return objhttp.WaitToken(ctx, t.shared, t.source, t.discovered, timeout, transientToken)
}

// transientToken: the token endpoint's or the metadata server's 5xx, 408
// and 429, transport failures and a token exchange's own timeout may pass;
// a refused grant (400, 401) and unusable credentials will not.
func transientToken(err error) bool {
	var re *oauth2.RetrieveError
	var me *metadata.Error
	switch {
	case errors.As(err, &re):
		return re.Response != nil && objhttp.TransientStatus(re.Response.StatusCode)
	case errors.As(err, &me):
		return objhttp.TransientStatus(me.Code)
	}
	return objhttp.Transport(err) || errors.Is(err, context.DeadlineExceeded)
}
