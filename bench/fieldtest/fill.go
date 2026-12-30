// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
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
	w     objfile.Writer
	close func() error
}

// open is the site's bucket, with the credentials of the provider's standard
// environment. retried is told of each write sent again.
func (s site) open(ctx context.Context, retried func(op string, err error)) (*bucket, error) {
	at := s.at
	at.Prefix = ""
	if s.scheme == "s3" {
		return s.openS3(ctx, retried)
	}
	o := remote.Options{Endpoint: s.endpoint, SAS: os.Getenv("AZURE_STORAGE_SAS_TOKEN"),
		GCSWrite: gcs.WriteOptions{Retried: retried}, AzureWrite: azblob.WriteOptions{Retried: retried}}
	if s.scheme == "gs" && o.Endpoint == "" {
		o.Endpoint = gcs.DefaultEndpoint // and not an emulator that the environment names
	}
	d, err := remote.OpenDestination(ctx, at.String(), o)
	if err != nil {
		return nil, err
	}
	return &bucket{Opener: d, w: d.Writer(), close: d.Close}, nil
}

// openS3 is open for S3. It is not remote's destination, which refuses the
// keys that are no path: markers, empty and dot segments, control characters.
func (s site) openS3(ctx context.Context, retried func(op string, err error)) (*bucket, error) {
	opts := []func(*config.LoadOptions) error{config.WithDefaultRegion("us-east-1"), config.WithLogger(logging.Nop{})}
	if s.region != "" {
		opts = append(opts, config.WithRegion(s.region))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, err
	}
	client := s3sdk.NewFromConfig(cfg, func(o *s3sdk.Options) {
		// Never an endpoint of the environment's, which swath is kept from too.
		if o.BaseEndpoint = nil; s.endpoint != "" {
			o.BaseEndpoint, o.UsePathStyle = aws.String(s.endpoint), true
		}
	})
	w, err := s3.NewWriter(client, s.at.Container, s3.WriteOptions{Retried: retried})
	if err != nil {
		return nil, err
	}
	return &bucket{Opener: s3.New(client, s.at.Container), w: w, close: func() error { return nil }}, nil
}

// put creates o. An object that stands at its key already and holds the same
// bytes is o, kept: an earlier fill's, or this write's own whose answer was
// lost. Nothing is ever written over.
func (b *bucket) put(ctx context.Context, o object) (kept bool, err error) {
	body := o.body()
	if _, err := b.w.PutIfAbsent(ctx, o.key, body); !errors.Is(err, objfile.ErrExists) {
		return false, err
	}
	got, _, err := objfile.ReadObject(ctx, b, o.key, maxSize)
	if err != nil {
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
	b, err := s.open(ctx, func(_ string, err error) {
		if retries.Add(1) > s.caps.fillRetries {
			stop(fmt.Errorf("%w: %d, the last after %w", errRetries, s.caps.fillRetries, err))
		}
	})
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
		if ctx.Err() != nil {
			break
		}
		writes.Go(func() error {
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
