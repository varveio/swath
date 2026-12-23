// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/logging"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/tokensource"
	objs3 "github.com/varveio/swath/objfile/s3"
)

// Credentials come from the AWS SDK's config module: its default chain
// (environment, shared config and credentials files and profiles, SSO, web
// identity, credential processes, assume-role through stscreds, container
// credentials, IMDSv2). The SDK's service client signs with them (SigV4).
// objs3.RefreshAhead, shared with a bucket destination, refreshes them
// ahead of their expiry (by the smaller of 5 minutes and a quarter of their
// lifetime) under the SDK's cache. An expired-token answer to credentials
// that can expire renews them, once for every request refused for the same
// generation, and the request is retried once (auth.expired).

// credentialWait bounds the first credential lookup: a slow token exchange
// is waited for, never taken for absence.
const credentialWait = 30 * time.Second

// auth is the resolved region and credentials a client signs with.
type auth struct {
	credentials objs3.RenewableCredentials // nil: anonymous or bearer
	source      string                     // where the credentials come from (never the secret)
	region      string                     // the signing region
	anonymous   bool
	bearer      *tokensource.Shared // --s3-bearer-token-command: sent instead of a signature
	note        string              // a one-time warning for the user, or ""
	tigris      bool                // the endpoint is Tigris's (foreign)
	discovered  bool                // the chain found the credentials on its own (discovers)
}

// loadAuth resolves the region and credentials. With Anonymous (and only
// then) no credentials are looked up and requests go unsigned. Otherwise
// the SDK's default chain runs once, under credentialWait: credentials it
// cannot give (none configured, a refused grant, a token service that does
// not answer) are a *objhttp.CredentialError (class auth) and nothing is
// sent. Once a lookup has succeeded, each request's signing refreshes them,
// a transient refresh failure retried (then the range requeued).
func loadAuth(ctx context.Context, cfg Config, opts ...func(*config.LoadOptions) error) (*auth, error) {
	// The SDK's own log lines (an IMDS fallback warning on every host
	// without instance metadata) are not for swath's users.
	opts = append(opts, config.WithLogger(logging.Nop{}))
	if cfg.Profile != "" {
		opts = append(opts, config.WithSharedConfigProfile(cfg.Profile))
	}
	if cfg.CredentialsFile != "" {
		opts = append(opts, config.WithSharedCredentialsFiles([]string{cfg.CredentialsFile}))
	}
	// The trust the listing has (--ca-bundle over AWS_CA_BUNDLE,
	// --no-verify-ssl) is the credential chain's too: STS, SSO, web
	// identity.
	tc, err := cfg.Trust.Config()
	if err != nil {
		return nil, err
	}
	if tc != nil {
		opts = append(opts, config.WithHTTPClient(awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) { t.TLSClientConfig = tc })))
	}
	if cfg.Trust.CABundle != "" && !cfg.Trust.NoVerify {
		// Given, it replaces the SDK's own read of AWS_CA_BUNDLE.
		pem, err := os.ReadFile(cfg.Trust.CABundle)
		if err != nil {
			return nil, source.Unsupported(fmt.Errorf("CA bundle: %w", err))
		}
		opts = append(opts, config.WithCustomCABundle(bytes.NewReader(pem)))
	}
	// The bucket's region (--s3-region) is the signing region only. The
	// credential chain (STS for web identity and assumed roles) keeps the
	// environment's or the profile's region, else us-east-1, so a bucket in
	// another region never moves the STS endpoint.
	// The SDK's cache keeps no window of its own (it has 5 minutes for
	// container credentials): objs3.RefreshAhead refreshes ahead.
	opts = append(opts, config.WithDefaultRegion("us-east-1"),
		config.WithCredentialsCacheOptions(func(o *aws.CredentialsCacheOptions) { o.ExpiryWindow = 0 }))
	if cfg.Anonymous || cfg.Bearer != nil {
		opts = append(opts, config.WithCredentialsProvider(aws.AnonymousCredentials{}))
	} else if why := partialEnvCredentials(); why != "" {
		// Credential intent the SDK drops without a word (one key of a
		// pair, a role without its token) would leave another source of
		// the chain to sign: it is configured, and broken.
		return nil, &objhttp.CredentialError{Source: "environment", Err: errors.New(why)}
	}
	ac, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		// A profile that does not exist, a role without its token, a
		// setting that does not parse: the configuration names credentials
		// it cannot give (class auth), which no search found.
		return nil, &objhttp.CredentialError{Source: "AWS configuration", Err: err}
	}
	a := &auth{region: cfg.Region, note: anonymousNote(cfg), discovered: discovers(cfg)}
	if a.region == "" {
		a.region = ac.Region // the environment's or the profile's, else us-east-1
	}
	switch {
	case cfg.Bearer != nil:
		// The token replaces the credential chain: nothing else is looked up.
		a.bearer, a.source = cfg.Bearer, "bearer token command"
		return a, nil
	case cfg.Anonymous:
		a.anonymous, a.source = true, "anonymous"
		return a, nil
	case ac.Credentials == nil:
		return nil, &objhttp.CredentialError{Source: "AWS configuration", Discovered: a.discovered, Err: errors.New("no credential provider")}
	}
	src, tf := "AWS default chain", tokenFile(ac)
	if cfg.Profile != "" {
		src = "profile " + cfg.Profile
	}
	if tf != "" {
		src += ", web identity"
	}
	lookup, cancel := context.WithTimeout(ctx, credentialWait)
	defer cancel()
	creds := objs3.RefreshAhead(ac.Credentials)
	c, err := retrieve(lookup, creds, tf)
	switch {
	case ctx.Err() != nil:
		// The caller gave up (a signal, its deadline): not a verdict on
		// the credentials.
		return nil, context.Cause(ctx)
	case err != nil:
		return nil, &objhttp.CredentialError{Source: src, Discovered: a.discovered, Err: err}
	}
	a.tigris = source.Tigris(cfg.Endpoint)
	if err := a.foreign(src, c); err != nil {
		return nil, err
	}
	a.credentials, a.source = creds, c.Source
	return a, nil
}

// foreign refuses Amazon's keys at Tigris's endpoint, before a request
// carries their id there: the first ones, and any a refresh returns (ready).
func (a *auth) foreign(src string, c aws.Credentials) error {
	if !a.tigris || !awsKey(c.AccessKeyID) {
		return nil
	}
	return &objhttp.CredentialError{Source: src, Err: errForeignKeys}
}

var errForeignKeys = errors.New("these are Amazon's keys, which Tigris does not take, so they were not sent: " +
	"give an access key of Tigris's own (a profile, or AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY)")

// KeysFor is p for an SDK client that signs for endpoint itself: at
// Tigris's it refuses Amazon's keys, as New's client does (auth.foreign).
func KeysFor(endpoint string, p aws.CredentialsProvider) aws.CredentialsProvider {
	if p == nil || !source.Tigris(endpoint) {
		return p
	}
	return aws.CredentialsProviderFunc(func(ctx context.Context) (aws.Credentials, error) {
		c, err := p.Retrieve(ctx)
		if err == nil && awsKey(c.AccessKeyID) {
			return aws.Credentials{}, errForeignKeys
		}
		return c, err
	})
}

// awsKey reports whether id is an access key id Amazon issued: AKIA for a
// user's, ASIA for a temporary one (IAM identifiers, unique ID prefixes).
func awsKey(id string) bool { return strings.HasPrefix(id, "AKIA") || strings.HasPrefix(id, "ASIA") }

// ConfiguredEndpoint is the S3 endpoint the AWS settings give a source for
// which no flag does, and what gives it (for a refusal): AWS_ENDPOINT_URL_S3,
// else AWS_ENDPOINT_URL, else the profile's endpoint_url (profileEndpoint).
// It is "" with AWS_IGNORE_CONFIGURED_ENDPOINT_URLS true, or where that is
// not set the profile's ignore_configured_endpoint_urls.
func ConfiguredEndpoint(ctx context.Context, profile string) (endpoint, from string, err error) {
	const ignore = "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"
	if strings.EqualFold(os.Getenv(ignore), "true") {
		return "", "", nil
	}
	own, ignored, err := profileEndpoint(ctx, profile)
	if err != nil || ignored && os.Getenv(ignore) == "" {
		return "", "", err
	}
	for _, v := range []string{"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"} {
		if e := os.Getenv(v); e != "" {
			return e, v, nil
		}
	}
	if own == "" {
		return "", "", nil
	}
	return own, "the profile's endpoint_url", nil
}

// profileEndpoint is the S3 endpoint the shared configuration sets for
// profile ("": AWS_PROFILE's, else default), as the AWS CLI reads it:
// endpoint_url under s3 in the profile's services section, else the
// profile's own; "" when it sets none, or the profile is not there (New
// then fails, where one was named). ignored is the profile's
// ignore_configured_endpoint_urls. A configuration that does not load is a
// *objhttp.CredentialError, as New has it, never an absent endpoint: the
// listing would go to Amazon. It reads the files alone, not a CA bundle or
// a credential, and sends nothing.
func profileEndpoint(ctx context.Context, profile string) (endpoint string, ignored bool, err error) {
	env, err := config.NewEnvConfig()
	if err != nil {
		return "", false, &objhttp.CredentialError{Source: "AWS configuration", Err: err}
	}
	profile = cmp.Or(profile, env.SharedConfigProfile, config.DefaultSharedConfigProfile)
	load := func(opts ...func(*config.LoadSharedConfigOptions)) (config.SharedConfig, error) {
		c, err := config.LoadSharedConfigProfile(ctx, profile, append(opts, func(o *config.LoadSharedConfigOptions) {
			o.Logger = logging.Nop{}
			if env.SharedConfigFile != "" && o.ConfigFiles == nil {
				o.ConfigFiles = []string{env.SharedConfigFile}
			}
			if env.SharedCredentialsFile != "" {
				o.CredentialsFiles = []string{env.SharedCredentialsFile}
			}
		})...)
		if missing := (config.SharedConfigProfileNotExistError{}); errors.As(err, &missing) {
			return config.SharedConfig{}, nil
		}
		return c, err
	}
	c, err := load()
	if err != nil {
		return "", false, &objhttp.CredentialError{Source: "AWS configuration", Err: err}
	}
	if endpoint, _, _ = c.GetServiceBaseEndpoint(ctx, awss3.ServiceID); endpoint == "" {
		endpoint = c.BaseEndpoint
	}
	if endpoint == "" || c.IgnoreConfiguredEndpoints == nil {
		// Where both files hold the profile, the SDK (config v1.34.1) drops
		// the credentials file's endpoint settings as it merges them. Read
		// alone, that file need not load: a role's source_profile may be in
		// the other one.
		if f, err := load(func(o *config.LoadSharedConfigOptions) { o.ConfigFiles = []string{} }); err == nil {
			endpoint = cmp.Or(endpoint, f.BaseEndpoint)
			c.IgnoreConfiguredEndpoints = cmp.Or(c.IgnoreConfiguredEndpoints, f.IgnoreConfiguredEndpoints)
		}
	}
	return endpoint, aws.ToBool(c.IgnoreConfiguredEndpoints), nil
}

// retrieve is the first lookup. A web-identity token file that is not
// there yet (mounted after the process started) is waited for until ctx
// ends, then looked up once more. Whether the file is there is read
// before the lookup, not after a failed one: a file that appears between
// the two would otherwise make its own absence the final answer.
func retrieve(ctx context.Context, p aws.CredentialsProvider, tokenFile string) (aws.Credentials, error) {
	for {
		present := tokenFile == ""
		if !present {
			_, serr := os.Stat(tokenFile)
			present = !errors.Is(serr, fs.ErrNotExist)
		}
		c, err := p.Retrieve(ctx)
		if err == nil || present {
			return c, err
		}
		select {
		case <-ctx.Done():
			return c, err
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// tokenFile is the web-identity token file the environment or the shared
// config names ("" for none): the first lookup waits for it (retrieve).
func tokenFile(ac aws.Config) string {
	for _, s := range ac.ConfigSources {
		var f string
		switch v := s.(type) {
		case config.EnvConfig:
			f = v.WebIdentityTokenFilePath
		case *config.EnvConfig:
			f = v.WebIdentityTokenFilePath
		case config.SharedConfig:
			f = v.WebIdentityTokenFile
		case *config.SharedConfig:
			f = v.WebIdentityTokenFile
		}
		if f != "" {
			return f
		}
	}
	return ""
}

// partialEnvCredentials names credential intent in the environment that
// the SDK's chain ignores ("" when there is none): an access key without
// its secret or the reverse (either spelling), a session token without
// both keys, a role ARN without a web-identity token file. The SDK keeps
// environment keys only as a pair, and builds web identity only from both
// variables; the rest of the chain then sees nothing.
func partialEnvCredentials() string {
	get := func(names ...string) string {
		for _, n := range names {
			if v := os.Getenv(n); v != "" {
				return v
			}
		}
		return ""
	}
	id, secret := get("AWS_ACCESS_KEY_ID", "AWS_ACCESS_KEY"), get("AWS_SECRET_ACCESS_KEY", "AWS_SECRET_KEY")
	switch {
	case id != "" && secret == "":
		return "AWS_ACCESS_KEY_ID is set without AWS_SECRET_ACCESS_KEY"
	case id == "" && secret != "":
		return "AWS_SECRET_ACCESS_KEY is set without AWS_ACCESS_KEY_ID"
	case id == "" && os.Getenv("AWS_SESSION_TOKEN") != "":
		return "AWS_SESSION_TOKEN is set without AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"
	case os.Getenv("AWS_ROLE_ARN") != "" && os.Getenv("AWS_WEB_IDENTITY_TOKEN_FILE") == "":
		return "AWS_ROLE_ARN is set without AWS_WEB_IDENTITY_TOKEN_FILE"
	}
	return ""
}

// discovers reports that the default chain searches for credentials on its
// own (objhttp.CredentialError.Discovered): no bearer token command, no
// profile (--s3-profile, AWS_PROFILE, AWS_DEFAULT_PROFILE), no credentials
// file given and no keys in the environment.
func discovers(cfg Config) bool {
	if cfg.Bearer != nil || cfg.Profile != "" || cfg.CredentialsFile != "" {
		return false
	}
	for _, v := range []string{"AWS_PROFILE", "AWS_DEFAULT_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY",
		"AWS_SECRET_KEY", "AWS_SESSION_TOKEN"} {
		if os.Getenv(v) != "" {
			return false
		}
	}
	return true
}

// credentialVars are the environment variables that give the AWS SDK's
// chain a credential: Anonymous ignores them (anonymousNote).
var credentialVars = []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE",
	"AWS_ROLE_ARN", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_CONTAINER_CREDENTIALS_FULL_URI"}

// anonymousNote warns once when Anonymous hides credentials the
// environment holds.
func anonymousNote(cfg Config) string {
	if !cfg.Anonymous {
		return ""
	}
	return source.AnonymousNote("S3", credentialVars...)
}

// ready fetches what a request needs before it is sent: the bearer token
// (token), or the credentials and their generation (refreshed ahead of
// their expiry; the zero value when anonymous). A failure is a
// *objhttp.CredentialError: a request is never sent without them.
func (a *auth) ready(ctx context.Context) (token string, creds aws.Credentials, gen uint64, err error) {
	switch {
	case a.bearer != nil:
		tok, err := a.bearer.Token(ctx)
		if err != nil {
			return "", creds, 0, &objhttp.CredentialError{Source: "--s3-bearer-token-command", Err: err}
		}
		return tok.AccessToken, creds, 0, nil
	case a.anonymous:
		return "", creds, 0, nil
	}
	creds, gen, err = a.credentials.Get(ctx)
	if err != nil {
		return "", creds, 0, a.refreshError(err)
	}
	if err := a.foreign(a.source, creds); err != nil {
		return "", aws.Credentials{}, 0, err
	}
	return "", creds, gen, nil
}

// refreshError is a failed lookup's *objhttp.CredentialError.
func (a *auth) refreshError(err error) error {
	return &objhttp.CredentialError{Source: a.source, Discovered: a.discovered, Transient: transientRefresh(err),
		Timeout: errors.Is(err, context.DeadlineExceeded), Err: err}
}

// expiredToken: S3 (and an S3-compatible store) answered that the
// request's session token had expired.
func expiredToken(code string) bool {
	switch code {
	case "ExpiredToken", "ExpiredTokenException", "TokenRefreshRequired":
		return true
	}
	return false
}

// expired qualifies an attempt's failure err, the answer to a request
// signed with signed, of generation gen. An expired-token answer to
// credentials that can expire renews them (once for every request refused
// for gen) and is retried, once per call (*renewed): they may have expired
// on the request's way, or by a server clock ahead of this host's. A
// renewal that fails is the attempt's credential failure. To credentials
// that do not refresh (keys in the environment or a profile, a session
// token included), or a second time in one call, the answer stays an auth
// failure, with a note saying which.
func (a *auth) expired(ctx context.Context, err error, signed aws.Credentials, gen uint64, renewed *bool) error {
	var e *Error
	if a.credentials == nil || !errors.As(err, &e) || !expiredToken(e.Code) {
		return err
	}
	switch {
	case !signed.CanExpire:
		e.Note = "the credentials from " + a.source + " do not refresh: renew them"
	case *renewed:
		e.Note = "refused again after the credentials from " + a.source + " were refreshed"
	default:
		*renewed, e.Renewed = true, true
		if rerr := a.credentials.Renew(ctx, gen); rerr != nil {
			return a.refreshError(rerr)
		}
	}
	return err
}

// transientRefresh: a credential service's (STS, IMDS, SSO, container
// endpoint) 5xx, 408 and 429 or throttling codes, transport failures and a
// refresh past its deadline may pass and are retried, then requeued; a
// refused or expired grant, a missing role or an unusable profile will not.
func transientRefresh(err error) bool {
	var hs interface{ HTTPStatusCode() int }
	if errors.As(err, &hs) {
		if objhttp.TransientStatus(hs.HTTPStatusCode()) {
			return true
		}
	}
	var ae smithy.APIError
	if errors.As(err, &ae) {
		switch ae.ErrorCode() {
		case "Throttling", "ThrottlingException", "RequestLimitExceeded", "TooManyRequestsException",
			"IDPCommunicationError", "InternalError", "InternalFailure", "ServiceUnavailable":
			return true
		}
		return false
	}
	return objhttp.Transport(err) || errors.Is(err, context.DeadlineExceeded)
}
