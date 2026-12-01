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

// Partial-response selectors for metadata reads on Google's endpoint.
const (
	objectFields   = "kind,name,size,updated,timeCreated,etag,generation,metageneration,storageClass,md5Hash,crc32c,contentType"
	bucketFields   = "kind,name"
	locationFields = "kind,location,locationType,customPlacementConfig/dataLocations"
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
		return exchange(c, ctx, r, target, false, resource)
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
	target := c.bucketURL(bucket, bucketFields)
	_, err := objhttp.Do(ctx, c.Retry, &c.Tally, func(ctx context.Context) (struct{}, error) {
		return exchange(c, ctx, r, target, false, bucketResource)
	})
	return err
}

// BucketPlacement holds the placement fields returned by buckets.get.
type BucketPlacement struct {
	Location              string `json:"location"`
	LocationType          string `json:"locationType"`
	CustomPlacementConfig struct {
		DataLocations []string `json:"dataLocations"`
	} `json:"customPlacementConfig"`
}

// BucketPlacement reads the placement fields in one attempt with the bucket probe's credentials.
func (c *Client) BucketPlacement(ctx context.Context, bucket string) (BucketPlacement, error) {
	r := &objfile.Request{Kind: objfile.MetadataRequest}
	target := c.bucketURL(bucket, locationFields)
	retry := c.Retry
	retry.MaxAttempts = 1
	return objhttp.Do(ctx, retry, &c.Tally, func(ctx context.Context) (BucketPlacement, error) {
		return exchange(c, ctx, r, target, true, locationResource)
	})
}

type wireLocation struct {
	wireBucket
	BucketPlacement
}

func locationResource(b *wireLocation) (BucketPlacement, error) {
	if b == nil {
		return BucketPlacement{}, fmt.Errorf("%w: a 200 that is not a bucket resource", objhttp.ErrSyntax)
	}
	// A partial bucket response can carry placement without a resource kind.
	if b.Kind == "" && (b.Location != "" || b.LocationType != "" || len(b.CustomPlacementConfig.DataLocations) != 0) {
		return b.BucketPlacement, nil
	}
	if _, err := bucketResource(&b.wireBucket); err != nil {
		return BucketPlacement{}, err
	}
	return b.BucketPlacement, nil
}

func (c *Client) bucketURL(bucket, fields string) *url.URL {
	q := url.Values{
		"alt":         {"json"},
		"prettyPrint": {"false"},
		"projection":  {"noAcl"},
	}
	if c.endpoint == DefaultEndpoint {
		q.Set("fields", fields)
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
