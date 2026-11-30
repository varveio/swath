// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package schema

// Ref is a row's payload by reference, of a type its holder does not know
// (Erased).
type Ref struct {
	p any
}

// Erased is s for code that handles rows of a payload type it does not
// know: a schema of the same columns, encodings and values whose payload
// is a Ref, and ref, which makes rows of s rows of it. Each Ref points
// into the rows given, which stay unchanged for as long as the erased
// rows are used. The erased schema has no Codec, so its rows cannot be
// spilled: rows are erased once the order stage has handed them on.
func Erased[P any](s *Schema[P]) (erased *Schema[Ref], ref func([]Row[P]) []Row[Ref]) {
	data := func(r *Ref) *P { return r.p.(*P) }

	erased = &Schema[Ref]{
		Info:  s.Info,
		Bytes: func(r *Ref) int64 { return s.Bytes(data(r)) },
		Heap:  func(r *Ref) int64 { return s.Heap(data(r)) },
	}
	if s.Container != nil {
		erased.Container = func(r *Ref) bool { return s.Container(data(r)) }
	}
	for _, c := range s.Columns {
		e := Column[Ref]{Spec: c.Spec, Delta: c.Delta, Values: c.Values}
		switch {
		case c.Str != nil:
			e.Str = func(r *Ref) (string, bool) { return c.Str(data(r)) }
		case c.Int != nil:
			e.Int = func(r *Ref) (int64, bool) { return c.Int(data(r)) }
		case c.Bool != nil:
			e.Bool = func(r *Ref) (bool, bool) { return c.Bool(data(r)) }
		}
		erased.Columns = append(erased.Columns, e)
	}

	ref = func(rows []Row[P]) []Row[Ref] {
		refs := make([]Row[Ref], len(rows))
		for i := range rows {
			refs[i] = Row[Ref]{Key: rows[i].Key, Data: Ref{&rows[i].Data}}
		}
		return refs
	}
	return erased, ref
}
