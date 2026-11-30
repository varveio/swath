// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package bind

import (
	"context"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/reader/listing"
)

// Listing is an opened listing with its rows' type erased: code that
// knows no provider lists it through the order stage into a sink it
// chooses, as the command lists the same provider into its own. It lists
// once.
type Listing interface {
	// Schema is the rows' schema, erased (schema.Erased).
	Schema() *schema.Schema[schema.Ref]
	// Run lists through the order stage into out, in key order
	// (Prepared.Run), with env's settings.
	Run(ctx context.Context, env Env, out Output) (order.Stats, error)
	// Report is the opened provider's report: once Run has returned, how
	// much of its scope the listing covered.
	Report() source.Report
	// Workers is the concurrency the provider was opened for: the order
	// stage's workers (order.Options.Workers).
	Workers() int
	// Below reports that the listing's scope is the keys below its prefix
	// alone: a tree listed from one of its directories, which lists no
	// row for that directory itself.
	Below() bool
}

// Output is where a Listing's Run sends what it lists.
type Output struct {
	// Rows takes the rows in key order, as an order stage's sink does.
	Rows order.Sink[schema.Ref]
	// Entries, if set, takes each segment's rows as the listing contract's
	// entries before Rows takes the rows: serially, from the goroutine
	// that called Run, the entries valid during the call. An error stops
	// the run, which returns it.
	Entries func([]listing.Entry) error
	// Unread, if set, is told each place the provider could not read and
	// went on past, concurrently from the listing's workers.
	Unread func(listing.Unread)
}

// Keyed is a Listing whose provider also reads the row at one key, as the
// listing writes it: a local tree's, whose directories have rows.
type Keyed interface {
	Listing
	// Lookup says what is at exactly key. It returns an error only for a
	// key of the wrong form, or once ctx has ended.
	Lookup(ctx context.Context, key string) (Found, error)
}

// Found is what a Keyed listing's Lookup found at one key.
type Found struct {
	// State is present, absent or unknown.
	State listing.LookupState
	// Row is the key's row and Entry the same row as the listing
	// contract's entry, when State is present.
	Row   schema.Row[schema.Ref]
	Entry listing.Entry
	// Reason says why the key was not reached, when State is unknown.
	Reason error
}

// Typed is what Erase takes of an opened listing besides its bound
// provider, in the provider's row type.
type Typed[P any] struct {
	// Entries makes rows the listing contract's entries, which may share
	// the rows' values.
	Entries func([]schema.Row[P]) []listing.Entry
	// Report is the opened provider's report.
	Report func() source.Report
	// Workers is the concurrency the provider was opened for.
	Workers int
	// Below: the listing lists no row at its prefix itself
	// (Listing.Below).
	Below bool
	// Lookup, if set, reads the row at one key (Keyed).
	Lookup func(ctx context.Context, key string) (Looked[P], error)
}

// Looked is what a provider's lookup found at one key (Typed.Lookup).
type Looked[P any] struct {
	State  listing.LookupState
	Row    schema.Row[P]
	Reason error
}

// Erase is the listing of b, an opened provider bound to its schema, with
// its rows' type erased. It is a Keyed when t has a Lookup.
func Erase[P any](b Bound[P], t Typed[P]) Listing {
	s, ref := schema.Erased(b.s)
	l := &erased[P]{b: b, t: t, s: s, ref: ref}
	if t.Lookup != nil {
		return keyed[P]{l}
	}
	return l
}

// erased is a bound provider as a Listing.
type erased[P any] struct {
	b   Bound[P]
	t   Typed[P]
	s   *schema.Schema[schema.Ref]
	ref func([]schema.Row[P]) []schema.Row[schema.Ref]
}

func (l *erased[P]) Schema() *schema.Schema[schema.Ref] { return l.s }

func (l *erased[P]) Report() source.Report { return l.t.Report() }

func (l *erased[P]) Workers() int { return l.t.Workers }

func (l *erased[P]) Below() bool { return l.t.Below }

func (l *erased[P]) Run(ctx context.Context, env Env, out Output) (order.Stats, error) {
	p, err := l.b.Prepare(env)
	if err != nil {
		return order.Stats{}, err
	}
	return p.Run(ctx, erasing[P]{l: l, out: out})
}

// erasing is an order stage's sink that hands a listing's rows, erased, to
// an Output.
type erasing[P any] struct {
	l   *erased[P]
	out Output
}

func (e erasing[P]) Write(ctx context.Context, segs [][]schema.Row[P]) error {
	refs := make([][]schema.Row[schema.Ref], 0, len(segs))
	for _, seg := range segs {
		if len(seg) == 0 {
			continue
		}
		if e.out.Entries != nil {
			if err := e.out.Entries(e.l.t.Entries(seg)); err != nil {
				return err
			}
		}
		refs = append(refs, e.l.ref(seg))
	}
	return e.out.Rows.Write(ctx, refs)
}

// Unread passes on a place the provider could not read (order.UnreadSink).
func (e erasing[P]) Unread(u listing.Unread) {
	if e.out.Unread != nil {
		e.out.Unread(u)
	}
}

// Recovers makes a panic in the provider the run's error
// (order.Recovering): an erased listing runs in a host program's process.
func (e erasing[P]) Recovers() bool { return true }

// keyed is an erased listing whose provider looks up one key.
type keyed[P any] struct {
	*erased[P]
}

func (l keyed[P]) Lookup(ctx context.Context, key string) (Found, error) {
	r, err := l.t.Lookup(ctx, key)
	if err != nil {
		return Found{}, err
	}
	f := Found{State: r.State, Reason: r.Reason}
	if r.State == listing.LookupPresent {
		rows := []schema.Row[P]{r.Row}
		f.Row, f.Entry = l.ref(rows)[0], l.t.Entries(rows)[0]
	}
	return f, nil
}
