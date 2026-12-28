// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
)

// B2AuthorizeURL is Backblaze's b2_authorize_account; a test replaces it.
var B2AuthorizeURL = "https://api.backblazeb2.com/b2api/v3/b2_authorize_account"

// B2EndpointLookup is B2Endpoint; a test replaces it to inspect the Config
// built for a lookup.
var B2EndpointLookup = B2Endpoint

// b2KeyID is the form of an application key's id. The account's master key
// has 12 digits, and B2's S3 API does not take it.
var b2KeyID = regexp.MustCompile(`^[0-9a-f]{25}$`)

// B2Endpoint asks Backblaze for the S3 endpoint of the account that cfg's
// credentials belong to: an account is in one region, which B2's S3 API does
// not tell. Unlike a signed request, this one carries the secret. So it is
// sent only for a key that looks like Backblaze's, to a verified server, and
// follows no redirect. cfg.Retry admits and repeats its attempts, 4 unless it
// gives a number.
func B2Endpoint(ctx context.Context, cfg Config) (string, error) {
	cfg.defaults()
	if cfg.Trust.NoVerify {
		return "", source.Unsupported(errors.New("looking up the B2 region sends your key's secret, which needs a verified server: remove --no-verify-ssl, or give --s3-region"))
	}
	trust, err := cfg.Trust.Config()
	if err != nil {
		return "", err
	}
	a, err := loadAuth(ctx, cfg)
	if err != nil {
		return "", err
	}
	if a.credentials == nil {
		return "", source.Unsupported(errors.New("looking up the B2 region needs an application key: give --s3-region"))
	}
	_, key, _, err := a.ready(ctx)
	if err != nil {
		return "", err
	}
	if !b2KeyID.MatchString(key.AccessKeyID) || key.SessionToken != "" {
		return "", &objhttp.CredentialError{Source: a.source, Err: errors.New("this is not a Backblaze application key, so it was not sent: " +
			"set one in the profile, or in AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY (the master key does not work)")}
	}

	hc := objhttp.Pool(1, cfg.HTTPClient, trust, nil)[0]
	r := cfg.Retry
	if r.MaxAttempts <= 0 {
		r.MaxAttempts = 4
	}
	m := objhttp.NewMeter(r)
	endpoint, err := objhttp.Do(ctx, m.Retry, &m.Tally, func(ctx context.Context) (string, error) {
		actx, cancel := context.WithTimeout(ctx, cfg.RequestTimeout)
		defer cancel()
		req, err := http.NewRequestWithContext(actx, http.MethodGet, B2AuthorizeURL, nil)
		if err != nil {
			return "", err
		}
		req.SetBasicAuth(key.AccessKeyID, key.SecretAccessKey)
		req.Header.Set("User-Agent", buildinfo.UserAgent())
		endpoint, err := b2Authorize(hc, req)
		return endpoint, objhttp.Timeout(actx, ctx, cfg.RequestTimeout, err)
	})
	var refused *Error
	switch {
	case ctx.Err() != nil:
		return "", context.Cause(ctx)
	case errors.As(err, &refused) && refused.Status == http.StatusUnauthorized:
		return "", &objhttp.CredentialError{Source: a.source, Err: errors.New("Backblaze does not know this application key")}
	case err != nil:
		return "", fmt.Errorf("look up the Backblaze B2 region (--s3-region skips this): %w", err)
	}
	return endpoint, nil
}

// b2Authorize sends req and returns the S3 endpoint the answer names, which
// must be one of Backblaze's: the listing's requests go there.
func b2Authorize(hc *http.Client, req *http.Request) (string, error) {
	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		var e struct{ Code string }
		_ = json.Unmarshal(body, &e) // cut short or not, the status says enough
		return "", &Error{Status: resp.StatusCode, Code: e.Code}
	}
	if err != nil {
		return "", err
	}
	var out struct {
		APIInfo struct {
			StorageAPI struct {
				S3APIURL string `json:"s3ApiUrl"`
			} `json:"storageApi"`
		} `json:"apiInfo"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", fmt.Errorf("%w: b2_authorize_account: not JSON", objhttp.ErrSyntax)
	}
	endpoint := strings.TrimSuffix(out.APIInfo.StorageAPI.S3APIURL, "/")
	if endpoint == "" || source.BackblazeEndpoint(source.BackblazeRegion(endpoint)) != endpoint {
		return "", errors.New("Backblaze returned an invalid S3 endpoint")
	}
	return endpoint, nil
}
