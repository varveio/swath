// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
)

// stuck is an upload that ends only with its context.
type stuck struct {
	ctx     context.Context
	started chan struct{}
	once    bool
}

func (u *stuck) Write([]byte) (int, error) {
	if !u.once {
		u.once = true
		close(u.started)
	}
	<-u.ctx.Done()
	return 0, context.Cause(u.ctx)
}
func (u *stuck) Sync() error      { return errors.New("never completes") }
func (u *stuck) Close() error     { return nil }
func (u *stuck) Name() string     { return "stuck" }
func (u *stuck) Identity() string { return "" }

// sent is an upload that completes.
type sent struct{ stuck }

func (*sent) Write(p []byte) (int, error) { return len(p), nil }
func (*sent) Sync() error                 { return nil }

// rowsThen gives a row of each batch, then calls end for the last answer.
type rowsThen struct {
	n   int
	end func() error
}

func (r *rowsThen) Read() ([]row, error) {
	if r.n--; r.n < 0 {
		return nil, r.end()
	}
	return []row{{Key: fmt.Sprintf("k%04d", 1000-r.n)}}, nil
}

// TestUploadsEnd: a run that fails, in the upload of another part or in what
// it reads, ends its uploads in flight, and says why.
func TestUploadsEnd(t *testing.T) {
	refused := errors.New("403 Forbidden")
	for name, c := range map[string]struct {
		third error // of the third part's upload; the second is stuck
		end   error
		want  error
	}{
		"another part":  {third: refused, end: io.EOF, want: refused},
		"what it reads": {end: errRead, want: errRead},
	} {
		t.Run(name, func(t *testing.T) {
			started := make(chan struct{})
			e := newEncoder(t)
			e.PartSize = 1
			e.Out = importer.Output{Create: func(ctx context.Context, run string, ordinal int) (dataset.Artifact, error) {
				switch ordinal {
				case 0:
					return &sent{}, nil
				case 1:
					return &stuck{ctx: ctx, started: started}, nil
				}
				<-started
				return &sent{}, c.third
			}}
			_, err := e.Encode(t.Context(), &rowsThen{n: 3, end: func() error { <-started; return c.end }}, 2)
			if !errors.Is(err, c.want) {
				t.Errorf("%v, want %v", err, c.want)
			}
		})
	}
}
