// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"context"
	"errors"
	"io"
	"testing"
)

// canceling is a reader of n blocks that cancels at the first.
type canceling struct {
	cancel   context.CancelCauseFunc
	n, reads int
}

func (c *canceling) Read(p []byte) (int, error) {
	if c.reads == c.n {
		return 0, io.EOF
	}
	c.reads++
	c.cancel(errEnough)
	return len(p), nil
}

var errEnough = errors.New("enough")

// TestMD5Canceled: a file's check ends at the block it is canceled in.
func TestMD5Canceled(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	r := &canceling{cancel: cancel, n: 3}
	if _, err := md5Of(ctx, r); !errors.Is(err, errEnough) || r.reads != 1 {
		t.Errorf("%v after %d blocks, want %v after 1", err, r.reads, errEnough)
	}
}
