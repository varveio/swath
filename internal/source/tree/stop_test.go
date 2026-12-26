// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package tree

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/swath/internal/source/keyrange"
)

// heldPages fails every page once the context has ended.
type heldPages[P any] struct{}

var errHeld = errors.New("the client's retries exhausted")

func (heldPages[P]) ListFolder(ctx context.Context, _, _ string) (*FolderPage[P], error) {
	<-ctx.Done()
	return nil, errHeld
}

func (heldPages[P]) List(ctx context.Context, _ *DirQuery) (*DirPage[P], error) {
	<-ctx.Done()
	return nil, errHeld
}

func (heldPages[P]) Lookup(context.Context, string, string) (Entry[P], bool, error) {
	return Entry[P]{}, false, errors.New("a lookup before any page")
}

// TestStopWhileRequestFails: in both walks, a deadline that ends the
// context before a failed page's error is looked at ends the walk with the
// deadline's cause, not with the page's failure.
func TestStopWhileRequestFails(t *testing.T) {
	requeue := func(error) bool { return true }
	for name, read := range map[string]func(context.Context) error{
		"delimited": func(ctx context.Context) error {
			d := NewDelimited(heldPages[int64]{}, DelimitedOptions[int64]{Requeue: requeue})
			return NewWalker(d.Root(), d, Options[int64]{}).Expand(ctx, d.Root(), nil)
		},
		"ordered": func(ctx context.Context) error {
			o, err := NewOrdered(heldPages[obj]{}, keyrange.Options{Workers: 1},
				keyrange.Description[obj]{Target: "hns", Listing: keyrange.Listing, Requeue: requeue})
			if err != nil {
				return err
			}
			return NewWalker[struct{}, keyrange.Range, obj](OrderedRange{}, o, Options[obj]{}).Expand(ctx, OrderedRange{}, nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stop := errors.New("the deadline's cause")
				ctx, cancel := context.WithTimeoutCause(t.Context(), time.Second, stop)
				defer cancel()
				if err := read(ctx); !errors.Is(err, stop) {
					t.Fatalf("the walk ended with %v, want the deadline's cause", err)
				}
			})
		})
	}
}
