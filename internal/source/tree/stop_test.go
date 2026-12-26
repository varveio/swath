// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package tree

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange"
)

// heldPages fails every page with err once the context has ended.
type heldPages[P any] struct{ err error }

func (h heldPages[P]) ListFolder(ctx context.Context, _, _ string) (*FolderPage[P], error) {
	<-ctx.Done()
	return nil, h.err
}

func (h heldPages[P]) List(ctx context.Context, _ *DirQuery) (*DirPage[P], error) {
	<-ctx.Done()
	return nil, h.err
}

func (heldPages[P]) Lookup(context.Context, string, string) (Entry[P], bool, error) {
	return Entry[P]{}, false, errors.New("a lookup before any page")
}

// TestStopWhileRequestFails: in both walks, a deadline that ends the
// context before a failed page's error is looked at ends the walk with the
// deadline's cause, not with the page's failure, unless the page broke the
// listing contract.
func TestStopWhileRequestFails(t *testing.T) {
	stop := errors.New("the deadline's cause")
	exhausted := errors.New("the client's retries exhausted")
	violation := source.Violation(errors.New("an object without a size"))
	requeue := func(err error) bool { return errors.Is(err, exhausted) }
	for name, read := range map[string]func(context.Context, error) error{
		"delimited": func(ctx context.Context, failure error) error {
			d := NewDelimited(heldPages[int64]{failure}, DelimitedOptions[int64]{Requeue: requeue})
			return NewWalker(d.Root(), d, Options[int64]{}).Expand(ctx, d.Root(), nil)
		},
		"ordered": func(ctx context.Context, failure error) error {
			o, err := NewOrdered(heldPages[obj]{failure}, keyrange.Options{Workers: 1},
				keyrange.Description[obj]{Target: "hns", Listing: keyrange.Listing, Requeue: requeue})
			if err != nil {
				return err
			}
			return NewWalker[struct{}, keyrange.Range, obj](OrderedRange{}, o, Options[obj]{}).Expand(ctx, OrderedRange{}, nil)
		},
	} {
		for _, c := range []struct {
			name          string
			failure, want error
		}{{"exhausted", exhausted, stop}, {"violation", violation, source.ErrProtocol}} {
			t.Run(name+"/"+c.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithTimeoutCause(t.Context(), time.Second, stop)
					defer cancel()
					if err := read(ctx, c.failure); !errors.Is(err, c.want) {
						t.Fatalf("the walk ended with %v, want %v", err, c.want)
					}
				})
			})
		}
	}
}
