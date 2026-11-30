// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package schema

// Ref is a payload by reference: the index of a row in the rows an erased
// schema reads (Erase).
type Ref struct {
	i int
}

// Erase is s, and rows of it, as a schema whose payload is a Ref into rows
// and the rows of that schema: the same columns, encodings and values, so
// a writer writes the same part from them, for code that writes rows of a
// payload type it does not know. The erased schema reads rows, which the
// caller keeps unchanged while it is used; it has no Codec, so its rows
// cannot be spilled.
func Erase[P any](s *Schema[P], rows []Row[P]) (*Schema[Ref], []Row[Ref]) {
	data := func(r *Ref) *P { return &rows[r.i].Data }

	out := &Schema[Ref]{
		Info:  s.Info,
		Bytes: func(r *Ref) int64 { return s.Bytes(data(r)) },
		Heap:  func(r *Ref) int64 { return s.Heap(data(r)) },
	}
	if s.Container != nil {
		out.Container = func(r *Ref) bool { return s.Container(data(r)) }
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
		out.Columns = append(out.Columns, e)
	}

	refs := make([]Row[Ref], len(rows))
	for i := range rows {
		refs[i] = Row[Ref]{Key: rows[i].Key, Data: Ref{i}}
	}
	return out, refs
}
