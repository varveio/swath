// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package plains3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// Object is one object to write.
type Object struct {
	Key  string
	Body []byte
	// Multipart writes the body as an upload of one part, which gives the
	// object an ETag of the form HEX-1.
	Multipart bool
}

// Writer writes objects to one bucket.
type Writer struct {
	Client *Client
	Bucket string
	// Owner, if set, is the account the bucket must belong to: the store
	// refuses the request otherwise.
	Owner string
	// Class is the storage class each request names; "": none is sent.
	Class types.StorageClass
	// CreateOnly has the store refuse a write over an existing object.
	CreateOnly bool
}

// UnabortedUpload is the failure of an upload that could not be aborted
// either: its parts may still be in the bucket, billed and in no listing of
// objects. It does not unwrap to the failure of the upload, so a caller that
// retries or expects that failure does not take this one for it.
type UnabortedUpload struct {
	Key, UploadID string
	Err           error // what ended the upload
	Abort         error // what ended its abort
}

func (e *UnabortedUpload) Error() string {
	return fmt.Sprintf("upload %s of %q failed and may still be in the bucket: %v; its abort: %v", e.UploadID, e.Key, e.Err, e.Abort)
}

// Put writes o with one attempt per request (or the client's retries) and
// returns the ETag the store answered, without its quotes. A multipart
// upload that fails is aborted; if that fails too, the error is an
// *UnabortedUpload.
func (w Writer) Put(ctx context.Context, o Object) (etag string, err error) {
	bucket, key := aws.String(w.Bucket), aws.String(o.Key)
	var owner, ifNone *string
	if w.Owner != "" {
		owner = aws.String(w.Owner)
	}
	if w.CreateOnly {
		ifNone = aws.String("*")
	}
	if !o.Multipart {
		out, err := w.Client.S3.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: key, ExpectedBucketOwner: owner,
			Body: bytes.NewReader(o.Body), StorageClass: w.Class, IfNoneMatch: ifNone})
		if err != nil {
			return "", err
		}
		return Unquote(aws.ToString(out.ETag)), nil
	}
	up, err := w.Client.S3.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: bucket, Key: key,
		ExpectedBucketOwner: owner, StorageClass: w.Class})
	if err != nil {
		return "", err
	}
	defer func() {
		if err != nil {
			// The caller's context may be what ended the upload.
			actx, cancel := context.WithTimeout(context.WithValue(context.WithoutCancel(ctx), uncapped{}, true), 30*time.Second)
			defer cancel()
			_, aerr := w.Client.S3.AbortMultipartUpload(actx, &s3.AbortMultipartUploadInput{
				Bucket: bucket, Key: key, UploadId: up.UploadId, ExpectedBucketOwner: owner})
			if aerr != nil {
				err = &UnabortedUpload{Key: o.Key, UploadID: aws.ToString(up.UploadId), Err: err, Abort: aerr}
			}
		}
	}()
	part, err := w.Client.S3.UploadPart(ctx, &s3.UploadPartInput{Bucket: bucket, Key: key, ExpectedBucketOwner: owner,
		UploadId: up.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader(o.Body)})
	if err != nil {
		return "", err
	}
	out, err := w.Client.S3.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: bucket, Key: key,
		ExpectedBucketOwner: owner, UploadId: up.UploadId, IfNoneMatch: ifNone,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{
			PartNumber: aws.Int32(1), ETag: part.ETag,
			ChecksumCRC32: part.ChecksumCRC32, ChecksumCRC32C: part.ChecksumCRC32C, ChecksumCRC64NVME: part.ChecksumCRC64NVME,
			ChecksumSHA1: part.ChecksumSHA1, ChecksumSHA256: part.ChecksumSHA256}}}})
	if err != nil {
		return "", err
	}
	return Unquote(aws.ToString(out.ETag)), nil
}

// Fill calls put for each object from up to workers goroutines, and stops at
// the first error put returns, which Fill then returns: put decides which
// failures of a write are fatal. An object whose put had not begun by then
// is not written; the requests in flight are canceled. Whatever ended the
// fill, its error also holds each *UnabortedUpload that a put returned.
func Fill(ctx context.Context, objects iter.Seq[Object], workers int, put func(context.Context, Object) error) error {
	if workers < 1 {
		return fmt.Errorf("%d workers write nothing", workers)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	work := make(chan Object)
	var mu sync.Mutex
	var left []*UnabortedUpload
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for o := range work {
				if ctx.Err() != nil {
					continue
				}
				if err := put(ctx, o); err != nil {
					cancel(err) // the first one stands
					var u *UnabortedUpload
					if errors.As(err, &u) {
						mu.Lock()
						left = append(left, u)
						mu.Unlock()
					}
				}
			}
		})
	}
	for o := range objects {
		select {
		case work <- o:
			continue
		case <-ctx.Done():
		}
		break
	}
	close(work)
	wg.Wait()
	err := context.Cause(ctx)
	for _, u := range left {
		if !errors.Is(err, u) {
			err = fmt.Errorf("%w; %w", err, u)
		}
	}
	return err
}

// Unquote is an ETag without the quotes S3 sends it in.
func Unquote(etag string) string { return strings.Trim(etag, `"`) }
