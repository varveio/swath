// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package plains3 is the plain S3 access of the tools that fill a bucket and
// check swath against it (bench/s3fill, bench/fieldtest): the
// AWS SDK's client with its requests counted and capped, a parallel writer,
// and a serial listing that follows continuation tokens and nothing else.
// The listing is what swath's is compared with, so the package imports none
// of swath's code (TestIndependent).
package plains3

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// ErrRequestCap is the failure of a request that Options.MaxRequests
// refused; it was not sent.
var ErrRequestCap = errors.New("the request cap is reached")

// Options says which store a Client talks to, and how.
type Options struct {
	Endpoint string // "": the provider's own for Region, addressed by host name; else path-style
	Region   string
	// Credentials signs the requests; nil: the SDK's default chain.
	Credentials aws.CredentialsProvider
	// MaxRequests is the most HTTP requests the client sends, retries
	// included; 0: no cap. The abort of a failed upload is counted but never
	// refused: an upload left behind is billed until someone finds it. So
	// Client.Sent can pass MaxRequests by one for each upload in flight.
	MaxRequests int64
	// NoRetries turns the SDK's retries off: each call is one attempt, and
	// its caller decides what a failure means.
	NoRetries bool
}

// Client is an S3 client that counts the requests it sends.
type Client struct {
	S3   *s3.Client
	sent *counter
}

// New is a client for o, which follows no redirect. With explicit Credentials it reads nothing of the
// host's AWS configuration.
func New(ctx context.Context, o Options) (*Client, error) {
	cfg := aws.Config{Region: o.Region, Credentials: o.Credentials}
	if o.Credentials == nil {
		var err error
		if cfg, err = config.LoadDefaultConfig(ctx, config.WithRegion(o.Region)); err != nil {
			return nil, err
		}
	}
	// A pool per client: the default transport keeps two idle connections a
	// host, which has a parallel fill open a connection per object.
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 64
	c := &Client{sent: &counter{next: tr, max: o.MaxRequests}}
	c.S3 = s3.NewFromConfig(cfg, func(so *s3.Options) {
		if o.Endpoint != "" {
			so.BaseEndpoint, so.UsePathStyle = aws.String(o.Endpoint), true
		}
		// A redirect is an answer, and an error to the SDK: followed, a PUT
		// would become a GET whose success passes for the write's.
		so.HTTPClient = &http.Client{Transport: c.sent, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		if o.NoRetries {
			so.Retryer = aws.NopRetryer{}
		}
	})
	return c, nil
}

// Sent is how many HTTP requests the client has sent, retries included.
func (c *Client) Sent() int64 { return c.sent.n.Load() }

// uncapped marks the context of a request that the cap does not refuse.
type uncapped struct{}

// counter counts the requests it sends and refuses those past max.
type counter struct {
	next http.RoundTripper
	max  int64
	n    atomic.Int64
}

func (c *counter) RoundTrip(r *http.Request) (*http.Response, error) {
	if !c.take(r.Context().Value(uncapped{}) != nil) {
		if r.Body != nil {
			r.Body.Close()
		}
		return nil, ErrRequestCap
	}
	return c.next.RoundTrip(r)
}

// take counts one request, unless the cap refuses it: a refused one is never
// in the count, not even for a moment.
func (c *counter) take(always bool) bool {
	for {
		n := c.n.Load()
		if c.max > 0 && n >= c.max && !always {
			return false
		}
		if c.n.CompareAndSwap(n, n+1) {
			return true
		}
	}
}
