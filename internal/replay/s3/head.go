// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"bytes"
	"context"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/varveio/swath/internal/replay/store"
)

// errNoSuchKey is S3's answer to a HEAD of a key the bucket does not hold:
// a 404 that, being an answer to HEAD, carries no body.
var errNoSuchKey = &Error{Status: 404, Code: "NoSuchKey", Message: "The specified key does not exist."}

// ParseHead parses a HEAD on the S3 route (served with --head-object):
// path-style, the bucket the first segment of the path as sent (anything
// else is 404 NoSuchBucket, as a listing), the key everything after the
// slash that follows it, percent-decoded. A path that names only the
// bucket ("/bucket" or "/bucket/") is HeadBucket, and the key is nil. The
// query is not read: the replay holds one version of each object.
func ParseHead(path, bucket string) (key []byte, err error) {
	if b := bucketOf(path); b != bucket {
		if b == "" {
			return nil, errNoSuchBucket
		}
		if name, err := url.PathUnescape(b); err == nil {
			b = name
		}
		return nil, errNoSuchBucket.with(Detail{"BucketName", b})
	}
	_, rest, _ := strings.Cut(strings.TrimPrefix(path, "/"), "/")
	if rest == "" {
		return nil, nil
	}
	// The request target was checked before the route: no malformed
	// escape, encoded '/' or '%' reaches here.
	name, err := url.PathUnescape(rest)
	if err != nil {
		return nil, errNoSuchKey.with(Detail{"Key", rest})
	}
	return []byte(name), nil
}

// NoSuchKey is the 404 for a HEAD of key.
func NoSuchKey(key []byte) *Error {
	return errNoSuchKey.with(Detail{"Key", decodeText(key)})
}

// Head returns the object at key exactly, or nil when the fixture holds
// none, with the fields a listing of the same recording renders: through
// the store's Lookup where it has one (a sorted fixture, read without the
// window cache), otherwise one Rows read of at most one row, from key
// inclusive to the first key after it.
func (p *Pager) Head(ctx context.Context, key []byte) (*store.Object, error) {
	proj := store.Projection{Created: true}
	if l, ok := p.Store.(store.Lookuper); ok {
		return l.Lookup(ctx, key, proj)
	}
	upper := append(bytes.Clone(key), 0)
	rows, err := p.Store.Rows(ctx, key, true, upper, 1, proj)
	if err != nil || len(rows) == 0 || !bytes.Equal(rows[0].Key, key) {
		return nil, err
	}
	return &rows[0], nil
}

// HeadHeaders sets the headers S3 answers a HEAD of obj with: its size
// (Content-Length; a null size is 0, as a listing renders it), ETag in
// quotes, Last-Modified to the second in HTTP form (a null time is the
// epoch, as a listing renders it), Accept-Ranges, and its storage class
// when the fixture holds one other than STANDARD, which S3 does not send.
func HeadHeaders(h http.Header, obj *store.Object) {
	var size int64
	if obj.Size != nil {
		size = *obj.Size
	}
	modified := time.Unix(0, 0)
	if obj.LastModified != nil {
		modified = *obj.LastModified
	}
	h["Content-Length"] = []string{strconv.FormatInt(size, 10)}
	h["Last-Modified"] = []string{modified.UTC().Format(http.TimeFormat)}
	if obj.ETag != nil {
		h["ETag"] = []string{`"` + decodeString(*obj.ETag) + `"`}
	}
	h["Accept-Ranges"] = []string{"bytes"}
	if obj.StorageClass != nil && *obj.StorageClass != "" && *obj.StorageClass != "STANDARD" {
		h["x-amz-storage-class"] = []string{*obj.StorageClass}
	}
}

// HeadLatencyKey identifies a HEAD for latency jitter: the key's hash, so
// the same key always draws the same jitter.
func HeadLatencyKey(key []byte) int64 {
	return 31*1125899906842597 + int64(bytesHash(key))
}
