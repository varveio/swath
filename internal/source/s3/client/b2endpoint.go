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
	"os"
	"regexp"
	"strings"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
)

// B2AuthorizeURL is Backblaze's b2_authorize_account, whose answer names the
// S3 endpoint of the account's region. A test replaces it.
var B2AuthorizeURL = "https://api.backblazeb2.com/b2api/v3/b2_authorize_account"

// b2KeyID is an application key's id: 25 hexadecimal digits. The account's
// master key has 12, and B2's S3 API does not take it.
var b2KeyID = regexp.MustCompile(`^[0-9a-f]{25}$`)

// B2Endpoint asks Backblaze for the S3 endpoint of the account cfg's
// credentials belong to (New's rules for them). A B2 account is in one
// region, and no answer of its S3 API names it. The request carries the
// secret (HTTP Basic, as b2_authorize_account asks for it), where a signed
// one would not: so it goes to Backblaze alone, no redirect is followed, and
// credentials that are not of the form of Backblaze's are refused unsent.
func B2Endpoint(ctx context.Context, cfg Config) (string, error) {
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = source.DefaultRequestTimeout
	}
	if cfg.Trust.CABundle == "" {
		cfg.Trust.CABundle = os.Getenv("AWS_CA_BUNDLE")
	}
	if cfg.Trust.NoVerify {
		return "", source.Unsupported(errors.New("b2:// asks Backblaze for the region with the key's secret, which --no-verify-ssl would show to anyone on the network path: give --s3-region"))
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
		return "", source.Unsupported(errors.New("b2:// asks Backblaze for the region with an access key: without one, give --s3-region"))
	}
	key, err := a.credentials.Retrieve(ctx)
	if err != nil {
		return "", &objhttp.CredentialError{Source: a.source, Err: err}
	}
	if !b2KeyID.MatchString(key.AccessKeyID) || key.SessionToken != "" {
		return "", &objhttp.CredentialError{Source: a.source, Err: errors.New("this is not a Backblaze application key, so it was not sent: " +
			"give one (a profile, or AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY), not the account's master key")}
	}

	hc := objhttp.Pool(1, cfg.HTTPClient, trust, nil)[0]
	m := objhttp.NewMeter(objhttp.Retry{MaxAttempts: 4})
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
		return "", fmt.Errorf("ask Backblaze for the bucket's region (--s3-region gives it): %w", err)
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
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		var e struct{ Code string }
		_ = json.Unmarshal(body, &e) // the status alone says enough
		return "", &Error{Status: resp.StatusCode, Code: e.Code}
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
		return "", errors.New("b2_authorize_account names no S3 endpoint of Backblaze's")
	}
	return endpoint, nil
}
