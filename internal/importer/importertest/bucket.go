// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importertest

import (
	"bytes"
	"context"
	"crypto/md5"
	"fmt"
	"io"
	"io/fs"

	"github.com/varveio/swath/objfile"
)

// Bucket is an objfile.Opener of its objects, by name, an object's Identity
// its bytes' MD5.
type Bucket map[string][]byte

func (b Bucket) Open(_ context.Context, name string) (objfile.Object, error) {
	data, ok := b[name]
	if !ok {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	return object{bytes.NewReader(data), fmt.Sprintf("%x", md5.Sum(data))}, nil
}

func (b Bucket) OpenSized(ctx context.Context, name string, _ int64) (objfile.Object, error) {
	return b.Open(ctx, name)
}

type object struct {
	*bytes.Reader
	id string
}

func (o object) Identity() string                        { return o.id }
func (o object) Close() error                            { return nil }
func (o object) WithContext(context.Context) io.ReaderAt { return o.Reader }
