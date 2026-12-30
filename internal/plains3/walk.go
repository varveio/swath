// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package plains3

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// Entry is one object as the store lists it.
type Entry struct {
	Key      string
	Size     int64
	ETag     string // without its quotes
	Class    string
	Modified time.Time
}

// Walk is a listing of one prefix: one ListObjectsV2 request after another,
// with encoding-type=url.
type Walk struct {
	Client *Client
	Bucket string
	// Owner, if set, is the account the bucket must belong to.
	Owner      string
	Prefix     string
	StartAfter string // list the keys after this one
	MaxKeys    int    // of each request; 0: the store's default
}

// Page is one answer of a walk.
type Page struct {
	Entries []Entry
	Raw     bool // not URL-encoded although asked to be
	Last    bool // the store says nothing follows
	Latency time.Duration
}

// Each calls f with each page in the order the store sends them, until the
// last. A page that does not say whether more follow, a truncated one without
// a token, and a token already followed are errors.
func (w Walk) Each(ctx context.Context, f func(Page) error) error {
	in := &s3.ListObjectsV2Input{Bucket: aws.String(w.Bucket), Prefix: aws.String(w.Prefix), EncodingType: types.EncodingTypeUrl}
	if w.Owner != "" {
		in.ExpectedBucketOwner = aws.String(w.Owner)
	}
	if w.MaxKeys > 0 {
		in.MaxKeys = aws.Int32(int32(w.MaxKeys))
	}
	if w.StartAfter != "" {
		in.StartAfter = aws.String(w.StartAfter)
	}
	seen := map[string]bool{} // the continuation tokens followed
	for n := 1; ; n++ {
		start := time.Now()
		out, err := w.Client.S3.ListObjectsV2(ctx, in)
		if err != nil {
			return fmt.Errorf("page %d: %w", n, err)
		}
		if out.IsTruncated == nil {
			// The SDK takes an empty body, or another document, for a listing
			// of nothing.
			return fmt.Errorf("page %d is no listing: it has no IsTruncated", n)
		}
		p := Page{Latency: time.Since(start), Raw: out.EncodingType != types.EncodingTypeUrl, Last: !*out.IsTruncated}
		for _, o := range out.Contents {
			k := aws.ToString(o.Key)
			if !p.Raw {
				if k, err = url.QueryUnescape(k); err != nil {
					return fmt.Errorf("page %d: key %q: %w", n, aws.ToString(o.Key), err)
				}
			}
			p.Entries = append(p.Entries, Entry{Key: k, Size: aws.ToInt64(o.Size), ETag: Unquote(aws.ToString(o.ETag)),
				Class: string(o.StorageClass), Modified: aws.ToTime(o.LastModified)})
		}
		if err := f(p); err != nil || p.Last {
			return err
		}
		next := aws.ToString(out.NextContinuationToken)
		if next == "" {
			return errors.New("a truncated page without a continuation token")
		}
		if seen[next] {
			return fmt.Errorf("page %d returns a continuation token already followed", n)
		}
		seen[next] = true
		in.ContinuationToken = out.NextContinuationToken
	}
}

// All is every entry of the walk, in the order the store sent them.
func (w Walk) All(ctx context.Context) ([]Entry, error) {
	var all []Entry
	err := w.Each(ctx, func(p Page) error { all = append(all, p.Entries...); return nil })
	return all, err
}
