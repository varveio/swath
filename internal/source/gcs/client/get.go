// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"fmt"
	"net/url"

	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/objfile"
)

// objectFields and bucketFields are the partial-response selectors of
// objects.get and buckets.get on Google's endpoint: what Get reads of an
// object, and only the kind and name of a bucket, plus the kind every 200
// must name.
const (
	objectFields = "kind,name,size,updated,timeCreated,etag,generation,metageneration,storageClass,md5Hash,crc32c,contentType"
	bucketFields = "kind,name"
)

// Get sends one objects.get request per attempt for name's metadata, not
// its data, on List's path: the same credentials, admission, retries and
// classification. Each attempt is reported to ctx's objfile.Observer as a
// metadata request of name. A missing object and a missing bucket are both
// an *Error of status 404, which Bucket tells apart.
func (c *Client) Get(ctx context.Context, bucket, name string) (*Object, error) {
	r := &objfile.Request{Kind: objfile.MetadataRequest, Name: name}
	target := c.getURL(bucket, name)
	return objhttp.Do(ctx, c.Retry, &c.Tally, func(ctx context.Context) (*Object, error) {
		return exchange(c, ctx, r, target, resource)
	})
}

func (c *Client) getURL(bucket, name string) *url.URL {
	q := url.Values{
		"alt":         {"json"},
		"prettyPrint": {"false"},
		"projection":  {"noAcl"},
	}
	if c.endpoint == DefaultEndpoint {
		q.Set("fields", objectFields)
	}
	if p := c.cfg.UserProject; p != "" {
		q.Set("userProject", p)
	}
	return c.requestURL(q, "b", bucket, "o", name)
}

// Bucket sends one buckets.get request per attempt on List's path. It
// succeeds when the bucket exists and the credentials may read its
// metadata (storage.buckets.get); a missing bucket is an *Error of status
// 404. Each attempt is reported to ctx's objfile.Observer as a metadata
// request with an empty name.
func (c *Client) Bucket(ctx context.Context, bucket string) error {
	r := &objfile.Request{Kind: objfile.MetadataRequest}
	target := c.bucketURL(bucket)
	_, err := objhttp.Do(ctx, c.Retry, &c.Tally, func(ctx context.Context) (struct{}, error) {
		return exchange(c, ctx, r, target, bucketResource)
	})
	return err
}

func (c *Client) bucketURL(bucket string) *url.URL {
	q := url.Values{
		"alt":         {"json"},
		"prettyPrint": {"false"},
		"projection":  {"noAcl"},
	}
	if c.endpoint == DefaultEndpoint {
		q.Set("fields", bucketFields)
	}
	if p := c.cfg.UserProject; p != "" {
		q.Set("userProject", p)
	}
	return c.requestURL(q, "b", bucket)
}

// CloseIdleConnections closes the idle connections of every pooled
// transport. The client stays usable: a later request opens a new one.
func (c *Client) CloseIdleConnections() {
	for _, hc := range c.http {
		hc.CloseIdleConnections()
	}
}

// resource converts a decoded objects.get 200 strictly: an object resource
// (kind), as a listed item is converted.
func resource(o *wireObject) (*Object, error) {
	switch {
	case o == nil:
		return nil, fmt.Errorf("%w: a 200 whose body is null", objhttp.ErrSyntax)
	case o.Kind != "storage#object":
		return nil, fmt.Errorf("%w: a 200 that is not an object resource (kind %q)", objhttp.ErrSyntax, o.Kind)
	}
	x, err := item(o)
	if err != nil {
		return nil, err
	}
	return &x, nil
}

// bucketResource checks a decoded buckets.get 200: a bucket resource
// (kind).
func bucketResource(b *wireBucket) (struct{}, error) {
	if b == nil || b.Kind != "storage#bucket" {
		return struct{}{}, fmt.Errorf("%w: a 200 that is not a bucket resource", objhttp.ErrSyntax)
	}
	return struct{}{}, nil
}
