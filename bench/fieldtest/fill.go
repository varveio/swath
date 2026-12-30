// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	s3sdk "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/logging"
	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/objfile/azblob"
	"github.com/varveio/swath/objfile/gcs"
	"github.com/varveio/swath/objfile/remote"
	"github.com/varveio/swath/objfile/s3"
)

// bucket is a site's bucket or container, its objects named by their whole
// keys.
type bucket struct {
	objfile.Opener
	w       objfile.Writer
	retried func(op string, err error) // of a read
	time    time.Duration              // for a read
	close   func()
}

// open is the site's bucket, with the credentials of the provider's standard
// environment. retried is told of each request sent again: a write, or the
// read of an object that stands there.
func (s site) open(ctx context.Context, retried func(op string, err error)) (*bucket, error) {
	at := s.at
	at.Prefix = ""
	if s.scheme == "s3" {
		return s.openS3(ctx, retried)
	}
	o := remote.Options{Endpoint: s.endpoint, SAS: os.Getenv(sasVariable), RequestTimeout: s.caps.answerTime,
		GCSWrite: gcs.WriteOptions{Retried: retried}, AzureWrite: azblob.WriteOptions{Retried: retried}}
	if s.scheme == "gs" && o.Endpoint == "" {
		o.Endpoint = gcs.DefaultEndpoint // and not an emulator that the environment names
	}
	d, err := remote.OpenDestination(ctx, at.String(), o)
	if err != nil {
		return nil, err
	}
	// The destination reads too, but only a Store tells of its client's retries.
	r, err := remote.OpenWith(ctx, at.String(), o)
	if err != nil {
		d.Close()
		return nil, err
	}
	return &bucket{Opener: r, w: d.Writer(), retried: retried, time: s.caps.readTime, close: func() { r.Close(); d.Close() }}, nil
}

// maxReadTries bounds the attempts at one read, whatever its client would do:
// the read-only client of GCS tries until its context ends.
const maxReadTries = s3.DefaultMaxAttempts

// openS3 is open for S3. It is not remote's destination, which refuses the
// keys that are no path (markers, empty and dot segments, control characters),
// but its client is configured as that one's is (createS3 in objfile/remote):
// the region is the S3 client's alone, since the token service that the
// credentials may come from has its own; nothing but the options names an
// endpoint; and it logs nothing.
func (s site) openS3(ctx context.Context, retried func(op string, err error)) (*bucket, error) {
	hc := awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) {
		t.ResponseHeaderTimeout, t.MaxIdleConnsPerHost = s.caps.answerTime, s.caps.fillWorkers
	})
	cfg, err := config.LoadDefaultConfig(ctx, config.WithHTTPClient(hc), config.WithLogger(logging.Nop{}), config.WithDefaultRegion("us-east-1"),
		config.WithCredentialsCacheOptions(func(o *aws.CredentialsCacheOptions) { o.ExpiryWindow = 0 })) // RefreshAhead keeps one
	if err != nil {
		return nil, err
	}
	if s.ownHost {
		cfg.Credentials = notAmazons{cfg.Credentials}
	}
	cfg.Credentials = s3.RefreshAhead(cfg.Credentials)
	var frozen *http.Client // what the client sends through, so that its pool can be closed
	client := s3sdk.NewFromConfig(cfg, func(o *s3sdk.Options) {
		if bc, ok := o.HTTPClient.(*awshttp.BuildableClient); ok {
			if c, ok := bc.Freeze().(*http.Client); ok {
				o.HTTPClient, frozen = c, c
			}
		}
		o.Region = cmp.Or(s.region, cfg.Region)
		o.BaseEndpoint, o.UsePathStyle = nil, false
		if s.endpoint != "" {
			o.BaseEndpoint, o.UsePathStyle = aws.String(s.endpoint), true
		}
		o.EndpointOptions.UseFIPSEndpoint = aws.FIPSEndpointStateDisabled
		o.EndpointOptions.UseDualStackEndpoint = aws.DualStackEndpointStateDisabled
	})
	w, err := s3.NewWriter(client, s.at.Container, s3.WriteOptions{Retried: retried})
	if err != nil {
		return nil, err
	}
	reads := s3sdk.New(client.Options(), func(o *s3sdk.Options) {
		o.RetryMaxAttempts = 0 // the environment's, which would replace this one
		o.Retryer = toldRetryer{retry.AddWithMaxAttempts(o.Retryer, maxReadTries).(aws.RetryerV2), retried}
	})
	return &bucket{Opener: s3.New(reads, s.at.Container), w: w, retried: retried, time: s.caps.readTime, close: func() {
		if frozen != nil {
			frozen.CloseIdleConnections()
		}
	}}, nil
}

// notAmazons are credentials for a store that issues its own: Amazon's are
// refused before a request carries their ID there, as swath refuses them.
type notAmazons struct{ aws.CredentialsProvider }

func (p notAmazons) Retrieve(ctx context.Context) (aws.Credentials, error) {
	c, err := p.CredentialsProvider.Retrieve(ctx)
	if strings.HasPrefix(c.AccessKeyID, "AKIA") || strings.HasPrefix(c.AccessKeyID, "ASIA") {
		return aws.Credentials{}, errors.New("these are Amazon's keys, so they were not sent to a store that issues its own")
	}
	return c, err
}

// toldRetryer tells retried of each retry of a read: the SDK takes a token
// once it has decided to send another.
type toldRetryer struct {
	aws.RetryerV2
	retried func(op string, err error)
}

func (r toldRetryer) GetRetryToken(ctx context.Context, err error) (func(error) error, error) {
	release, terr := r.RetryerV2.GetRetryToken(ctx, err)
	if terr != nil {
		return release, terr
	}
	if one, ok := objfile.ObserverFromContext(ctx).(*read); ok { // which sees none of the SDK's own attempts
		one.failed(objfile.RedactError(err))
	}
	r.retried("GetObject", err)
	if ctx.Err() != nil { // which retried may have seen to
		_ = release(nil)
		return nil, context.Cause(ctx)
	}
	return release, nil
}

// read is the objfile.Observer of one read. It tells retried of each request
// that is sent again, and stops the read where it would pass maxReadTries.
type read struct {
	retried func(op string, err error)
	stop    context.CancelCauseFunc
	again   int             // one request at a time: an object is read whole
	time    context.Context // what ends it
	last    error
}

// failed notes an attempt's failure, but for the one that the end of the read
// makes.
func (r *read) failed(err error) {
	if r.time.Err() == nil {
		r.last = err
	}
}

func (r *read) Begin(q objfile.Request) func(objfile.RequestResult) {
	if q.Retry {
		if r.again++; r.again >= maxReadTries {
			r.stop(fmt.Errorf("%d attempts, the last: %w", maxReadTries, r.last))
		} else {
			r.retried("read", r.last)
		}
	}
	return func(res objfile.RequestResult) { r.failed(res.Err) }
}
func (*read) BatchPlanned(_, _, _ int64) {}
func (*read) CacheHit(int64)             {}

// errNoAnswer ends a read in which no request failed, as none was sent or the
// first is still out. GCS's client keeps a token's failure to itself.
var errNoAnswer = errors.New("no request was answered, or no token could be had for one")

// put creates o. An object that stands at its key already and holds the same
// bytes is o, kept: an earlier fill's, or this write's own whose answer was
// lost. Nothing is ever written over.
func (b *bucket) put(ctx context.Context, o object) (kept bool, err error) {
	body := o.body()
	if _, err := b.w.PutIfAbsent(ctx, o.key, body); !errors.Is(err, objfile.ErrExists) {
		return false, err
	}
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	// A read whose token cannot be had sends no request for read to count.
	timed, cancel := context.WithTimeout(ctx, b.time)
	defer cancel()
	one := &read{retried: b.retried, stop: stop, time: timed}
	got, _, err := objfile.ReadObject(objfile.WithObserver(timed, one), b, o.key, maxSize)
	if err != nil {
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		} else if timed.Err() != nil {
			err = fmt.Errorf("given up after %v: %w", b.time, cmp.Or(one.last, errNoAnswer))
		}
		return false, fmt.Errorf("an object stands there, and could not be read to compare it: %w", err)
	}
	if !bytes.Equal(got, body) {
		return false, errors.New("another object stands there")
	}
	return true, nil
}

// errRetries ends a fill that the store keeps turning away.
var errRetries = errors.New("the fill's retries are spent")

// fill writes the corpus under the site's prefix, each object created and
// none replaced. The first write that fails for good stops it; the same
// command then goes on from there. The caller caps its time (timed).
func fill(ctx context.Context, s site, out io.Writer) error {
	objects := s.objects()
	if n := size(objects); n > s.caps.fillBytes {
		return fmt.Errorf("the corpus is %d bytes, over the cap of %d", n, s.caps.fillBytes)
	}
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	var written, kept, retries atomic.Int64
	retried := func(_ string, err error) {
		if retries.Add(1) > s.caps.fillRetries {
			stop(fmt.Errorf("%w: %d, the last after %w", errRetries, s.caps.fillRetries, objfile.RedactError(err)))
		}
	}
	b, err := s.open(ctx, retried)
	if err != nil {
		if ctx.Err() != nil {
			err = fmt.Errorf("%w: %w", context.Cause(ctx), err)
		}
		return err
	}
	defer b.close()

	when := window{from: time.Now().Add(-clockSkew)}
	var writes errgroup.Group
	writes.SetLimit(s.caps.fillWorkers)
	for _, o := range objects {
		writes.Go(func() error {
			if ctx.Err() != nil {
				return nil // stopped while this one waited for its turn
			}
			switch found, err := b.put(ctx, o); {
			case err != nil:
				stop(fmt.Errorf("write %q: %w", o.key, err)) // the first cause stands
			case found:
				kept.Add(1)
			default:
				written.Add(1)
			}
			return nil
		})
	}
	writes.Wait()
	when.to = time.Now().Add(clockSkew)
	if ctx.Err() != nil {
		return fmt.Errorf("the fill stopped with %d of %d objects in place; the same command goes on from there: %w",
			written.Load()+kept.Load(), len(objects), context.Cause(ctx))
	}
	fmt.Fprintf(out, "%s: %d objects written, %d there already, %d retries\n", s.source(), written.Load(), kept.Load(), retries.Load())
	fmt.Fprintf(out, "check the times with -filled %s\n", when)
	if kept.Load() > 0 {
		fmt.Fprintln(out, "  (from the first fill's FROM, if an earlier one wrote the objects that were there)")
	}
	return nil
}

// timed is ctx with the time cap of a fill or a check of s, which holds from
// before the credentials are looked for.
func (s site) timed(ctx context.Context, command string) (context.Context, context.CancelFunc) {
	limit := s.caps.checkTime
	if command == "fill" {
		limit = s.caps.fillTime
	}
	return withTimeCap(ctx, limit, fmt.Errorf("the %s took longer than %s", command, limit))
}

// withTimeCap ends ctx, for the cause why, once limit has passed.
var withTimeCap = func(ctx context.Context, limit time.Duration, why error) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(ctx, limit, why)
}
