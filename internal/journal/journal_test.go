// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package journal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
)

func TestCheck(t *testing.T) {
	src := func(endpoint, canon string) []Field {
		return []Field{{Name: "source", Value: "s3://b/"}, {Name: "endpoint", Value: endpoint, Canonical: canon}, {Name: "region", Value: ""}}
	}
	base := Identity{Tool: "swath", Format: 1, SchemaID: "swath/canonical", Provider: "s3", Source: src("http://h:9000", "http://h:9000"), Writer: "w1", PartSize: 64 << 20}
	for _, c := range []struct {
		name  string
		edit  func(*Identity)
		field string
	}{
		{"same", func(*Identity) {}, ""},
		{"tool", func(i *Identity) { i.Tool = "other" }, "tool"},
		{"format", func(i *Identity) { i.Format = 2 }, "format"},
		{"schema", func(i *Identity) { i.SchemaID = "swath/local-entries/v0" }, "schema"},
		{"provider", func(i *Identity) { i.Provider = "gcs" }, "provider"},
		{"source", func(i *Identity) { i.Source = src("http://h:9000", ""); i.Source[0].Value = "s3://c/" }, "source"},
		{"writer", func(i *Identity) { i.Writer = "w2" }, "writer"},
		{"endpoint", func(i *Identity) { i.Source = src("http://other:9000", "http://other:9000") }, "endpoint"},
		{"endpoint spelling", func(i *Identity) { i.Source = src("HTTP://H:9000/", "http://h:9000") }, ""},
		{"region", func(i *Identity) { i.Source = src("http://h:9000", ""); i.Source[2].Value = "eu-west-1" }, "region"},
		{"field added", func(i *Identity) {
			i.Source = append(src("http://h:9000", ""), Field{Name: "fetch owner", Value: "true"})
		}, "fetch owner"},
		{"field dropped", func(i *Identity) { i.Source = src("http://h:9000", "")[:2] }, "region"},
		{"key cap", func(i *Identity) { i.KeyCap = 4096 }, "key cap"},
		{"part size", func(i *Identity) { i.PartSize = 1 }, "part size"},
	} {
		req := base
		c.edit(&req)
		err := Check(base, req)
		var mm *MismatchError
		switch {
		case c.field == "" && err != nil:
			t.Errorf("%s: %v", c.name, err)
		case c.field != "" && (!errors.As(err, &mm) || mm.Field != c.field):
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

// TestJournalRoundTripAndTornTail: records come back in order with their
// boundaries; a torn tail is ignored and truncated on reopen.
func TestJournalRoundTripAndTornTail(t *testing.T) {
	out := t.TempDir()
	id := Identity{Tool: "swath", Format: 1, Provider: "s3", Source: []Field{{Name: "source", Value: "s3://b/"}}}
	j, err := Create(out, id, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if err := j.Append(rec(i)); err != nil {
			t.Fatal(err)
		}
	}
	j.Close()
	f, _ := os.OpenFile(Path(out), os.O_APPEND|os.O_WRONLY, 0)
	f.Write([]byte{9, 0, 0, 0, 1, 2, 3}) // half a frame
	f.Close()
	st, err := Read(out)
	if err != nil {
		t.Fatal(err)
	}
	if Check(st.Header.Identity, id) != nil || len(st.Records) != 3 || st.Last().RowsTotal != 30 || st.TornBytes != 7 {
		t.Fatalf("%+v", st)
	}
	j, err = Reopen(out, st)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Append(rec(3)); err != nil {
		t.Fatal(err)
	}
	j.Close()
	if st, err = Read(out); err != nil || len(st.Records) != 4 || st.TornBytes != 0 {
		t.Fatalf("%+v %v", st, err)
	}
	// A whole last frame whose end never reached the disk (zeros) is torn.
	b, _ := os.ReadFile(Path(out))
	whole := len(b)
	unwritten := append(append([]byte{}, b...), 20, 0, 0, 0, 1, 2, 3, 4)
	unwritten = append(unwritten, make([]byte, 20)...)
	os.WriteFile(Path(out), unwritten, 0o644)
	if st, err = Read(out); err != nil || len(st.Records) != 4 || st.TornBytes != 28 {
		t.Fatalf("unwritten tail: %+v %v", st, err)
	}
	// Bit rot in a whole last frame, and a damaged length that overruns
	// the file over a whole frame, are an acknowledged record damaged:
	// refused, not taken for a torn tail.
	rot := append([]byte{}, b...)
	rot[len(rot)-3] ^= 0xff
	os.WriteFile(Path(out), rot, 0o644)
	if _, err = Read(out); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bit rot in the last frame: %v", err)
	}
	var offs []int
	for off := 0; off+8 <= whole; off += 8 + int(binary.LittleEndian.Uint32(b[off:off+4])) {
		offs = append(offs, off)
	}
	long := append([]byte{}, b...)
	last := offs[len(offs)-1]
	binary.LittleEndian.PutUint32(long[last:last+4], binary.LittleEndian.Uint32(b[last:last+4])+7)
	os.WriteFile(Path(out), long, 0o644)
	if _, err = Read(out); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("overrunning length of the last frame: %v", err)
	}
}

// TestZeroFilledTail: a file system that grows a file before its data
// reaches the disk (ext4 data=writeback, XFS) leaves a crashed append as
// zeros, a block or more of them past the last whole frame: a torn tail,
// cut on reopen, where it used to be ErrCorrupt and block the resume. A
// nonzero byte anywhere after the zeros is still corruption, and so are
// zeros with whole frames after them.
func TestZeroFilledTail(t *testing.T) {
	out := t.TempDir()
	j, err := Create(out, Identity{Tool: "swath"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if err := j.Append(rec(i)); err != nil {
			t.Fatal(err)
		}
	}
	j.Close()
	b, _ := os.ReadFile(Path(out))
	hl := 8 + int(binary.LittleEndian.Uint32(b[:4]))
	for _, n := range []int{9, 4096, 3*4096 + 17} {
		os.WriteFile(Path(out), append(bytes.Clone(b), make([]byte, n)...), 0o644)
		st, err := Read(out)
		if err != nil || len(st.Records) != 3 || st.TornBytes != int64(n) {
			t.Fatalf("%d zero bytes after the last frame: %+v %v", n, st, err)
		}
	}
	j, err = Reopen(out, st(t, out))
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Append(rec(3)); err != nil {
		t.Fatal(err)
	}
	j.Close()
	if st, err := Read(out); err != nil || len(st.Records) != 4 || st.TornBytes != 0 {
		t.Fatalf("appended after the cut: %+v %v", st, err)
	}
	for name, body := range map[string][]byte{
		"a nonzero last byte":         append(append(bytes.Clone(b), make([]byte, 4096)...), 1),
		"a nonzero byte in the zeros": append(append(append(bytes.Clone(b), make([]byte, 4000)...), 1), make([]byte, 100)...),
		"whole frames after zeros":    append(append(bytes.Clone(b[:hl]), make([]byte, 4096)...), b[hl:]...),
	} {
		os.WriteFile(Path(out), body, 0o644)
		if _, err := Read(out); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("%s: %v, want ErrCorrupt", name, err)
		}
	}
	// One append writes 8+maxFrame bytes at most and syncs before the next:
	// that many zeros are its torn tail, one more is not.
	for _, n := range []int{8 + maxFrame, 8 + maxFrame + 1} {
		os.WriteFile(Path(out), b, 0o644)
		if err := os.Truncate(Path(out), int64(len(b)+n)); err != nil {
			t.Fatal(err)
		}
		st, err := Read(out)
		if n > 8+maxFrame {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("%d zero bytes, past one append: %v, want ErrCorrupt", n, err)
			}
		} else if err != nil || len(st.Records) != 3 || st.TornBytes != int64(n) {
			t.Fatalf("%d zero bytes, one append's most: %+v %v", n, st, err)
		}
	}
	// Zeros from the start: the header never reached the disk.
	os.WriteFile(Path(out), make([]byte, 4096), 0o644)
	if _, err := Read(out); !errors.Is(err, ErrNoJournal) {
		t.Fatalf("a zero-filled journal, no parts: %v", err)
	}
}

// st is Read(out), which must succeed.
func st(t *testing.T, out string) *State {
	t.Helper()
	s, err := Read(out)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestNoAppendAfterFailure: an append whose write tore or whose sync failed
// leaves the journal refusing every later frame, record or unresumable
// mark, so the torn bytes stay the tail a resume reads past. A frame after
// them made the journal corrupt.
func TestNoAppendAfterFailure(t *testing.T) {
	injected := errors.New("injected I/O error")
	for _, op := range []string{"write", "sync"} {
		t.Run(op, func(t *testing.T) {
			out := t.TempDir()
			j, err := Create(out, Identity{Tool: "swath"}, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer j.Close()
			if err := j.Append(rec(0)); err != nil {
				t.Fatal(err)
			}
			fail := true
			defer faults.SetIO(func(o, name string, _ []byte) (int, error) {
				if o == op && name == Path(out) && fail {
					fail = false
					return 5, injected
				}
				return 0, nil
			})()
			if err := j.Append(rec(1)); !errors.Is(err, injected) {
				t.Fatalf("the failing append: %v", err)
			}
			failed, _ := os.ReadFile(Path(out))
			if err := j.Append(rec(1)); !errors.Is(err, injected) {
				t.Fatalf("an append after it: %v", err)
			}
			if err := j.MarkUnresumable("protocol", "x"); !errors.Is(err, injected) {
				t.Fatalf("the unresumable mark after it: %v", err)
			}
			// The failed frame stays the tail: torn (write), or whole but
			// never acknowledged (sync, its bytes in the page cache).
			if b, _ := os.ReadFile(Path(out)); !bytes.Equal(b, failed) {
				t.Fatalf("%d bytes written after the failure", len(b)-len(failed))
			}
			s, err := Read(out)
			if err != nil || len(s.Records) < 1 || s.Unresumable != nil {
				t.Fatalf("after the failure: %+v %v", s, err)
			}
		})
	}
}

// TestDamagedHeader: a header that never became durable (an empty or short
// file) is no journal only while no part exists; a header whose length was
// damaged over the records after it is corruption, never "no journal".
func TestDamagedHeader(t *testing.T) {
	out := t.TempDir()
	j, err := Create(out, Identity{Tool: "swath"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	j.Append(rec(0))
	j.Close()
	b, _ := os.ReadFile(Path(out))
	hl := binary.LittleEndian.Uint32(b[:4])
	short := b[:8+hl/2]
	os.WriteFile(Path(out), short, 0o644)
	if _, err := Read(out); !errors.Is(err, ErrNoJournal) {
		t.Fatalf("short header, no parts: %v", err)
	}
	os.WriteFile(Path(out), nil, 0o644)
	if _, err := Read(out); !errors.Is(err, ErrNoJournal) {
		t.Fatalf("empty journal, no parts: %v", err)
	}
	os.MkdirAll(filepath.Join(out, dataset.DataDir), 0o755)
	os.WriteFile(filepath.Join(out, dataset.DataDir, dataset.PartName(0)), []byte("p"), 0o644)
	os.WriteFile(Path(out), short, 0o644)
	if _, err := Read(out); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("short header with a part on disk: %v", err)
	}
	os.Remove(filepath.Join(out, dataset.DataDir, dataset.PartName(0)))
	// A part directory that cannot be listed (here a file in its place)
	// is an error, not proof that no part exists.
	os.Remove(filepath.Join(out, dataset.DataDir))
	os.WriteFile(filepath.Join(out, dataset.DataDir), []byte("x"), 0o644)
	if _, err := Read(out); err == nil || errors.Is(err, ErrNoJournal) || errors.Is(err, ErrCorrupt) {
		t.Fatalf("short header, part directory unlistable: %v", err)
	}
	os.Remove(filepath.Join(out, dataset.DataDir))
	long := append([]byte{}, b...)
	binary.LittleEndian.PutUint32(long[:4], uint32(len(b)))
	os.WriteFile(Path(out), long, 0o644)
	if _, err := Read(out); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("header length overrunning the records: %v", err)
	}
}

// TestInteriorCorruptionFailsClosed: a bad frame with frames after it is an
// error, not a torn tail; an unknown version is refused; a second process
// cannot take the lock.
func TestInteriorCorruptionFailsClosed(t *testing.T) {
	out := t.TempDir()
	j, err := Create(out, Identity{Tool: "swath"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	lock, err := TakeLock(out)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := TakeLock(out); !errors.Is(err, ErrLocked) {
		t.Fatalf("second owner: %v", err)
	}
	lock.Release()
	for i := range 3 {
		j.Append(rec(i))
	}
	j.Close()
	b, _ := os.ReadFile(Path(out))
	hdrLen := 8 + int(b[0]) | int(b[1])<<8
	b[hdrLen+10] ^= 0xff // inside the first record
	os.WriteFile(Path(out), b, 0o644)
	if _, err := Read(out); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("interior corruption: %v", err)
	}
	// Any other version is refused.
	for _, v := range []int{Version + 1, 0} {
		j, _ = Create(out, Identity{}, nil)
		j.Close()
		b, _ = os.ReadFile(Path(out))
		b2 := []byte(strings.Replace(string(b[8:]), fmt.Sprintf(`"version":%d`, Version), fmt.Sprintf(`"version":%d`, v), 1))
		binary.LittleEndian.PutUint32(b[0:4], uint32(len(b2)))
		binary.LittleEndian.PutUint32(b[4:8], frameCRC(b[:4], b2))
		os.WriteFile(Path(out), append(b[:8], b2...), 0o644)
		var ve *VersionError
		if _, err := Read(out); !errors.As(err, &ve) || ve.Found != v {
			t.Fatalf("version %d: %v", v, err)
		}
	}
}

// rec is a valid record i: 10 rows, keys "a"+i, chained after rec(i-1).
func rec(i int) Record {
	k := dataset.Key(string(rune('a' + i)))
	return Record{Ordinal: i, Part: dataset.PartInfo{Rows: 10, MinKey: k, MaxKey: k}, RowsTotal: int64(10 * (i + 1))}
}

// TestAppendRefusesNonAdjacentRecord: a record that does not follow the
// last one (a repeated or descending boundary key, a gap in the ordinals,
// a wrong row total, anything after the final part) is refused before it
// is written, also on a reopened journal (the resumed seam); a journal
// that already holds such a record (an earlier build wrote it) is corrupt
// to Read. Before, Append wrote any record and Read accepted it.
func TestAppendRefusesNonAdjacentRecord(t *testing.T) {
	out := t.TempDir()
	j, err := Create(out, Identity{Tool: "swath"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if err := j.Append(rec(i)); err != nil {
			t.Fatal(err)
		}
	}
	j.Close()
	st, err := Read(out)
	if err != nil {
		t.Fatal(err)
	}
	if j, err = Reopen(out, st); err != nil {
		t.Fatal(err)
	}
	repeat, descent, gap, total := rec(2), rec(2), rec(3), rec(2)
	repeat.Part.MinKey = "b"  // rec(1)'s max key
	descent.Part.MinKey = "a" // below it
	total.RowsTotal = 25      // not 20 + 10
	for name, r := range map[string]Record{"repeat": repeat, "descent": descent, "gap": gap, "total": total, "empty": {Ordinal: 2}} {
		var ie *dataset.InvariantError
		if err := j.Append(r); !errors.As(err, &ie) {
			t.Fatalf("%s: err = %v, want an invariant error", name, err)
		}
	}
	final := rec(2)
	final.Final = true
	if err := j.Append(final); err != nil {
		t.Fatal(err)
	}
	if err := j.Append(rec(3)); err == nil {
		t.Fatal("a record after the final part was accepted")
	}
	j.Close()
	if st, err = Read(out); err != nil || len(st.Records) != 3 {
		t.Fatalf("refused records reached the file: %+v %v", st, err)
	}
	// Written past the check (as an earlier build could): Read refuses.
	out2 := t.TempDir()
	j, _ = Create(out2, Identity{Tool: "swath"}, nil)
	j.Append(rec(0))
	j.append(Record{Type: "part", Ordinal: 1, Part: dataset.PartInfo{Rows: 10, MinKey: "a", MaxKey: "c"}, RowsTotal: 20})
	j.Close()
	if _, err := Read(out2); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("overlapping records read back: %v", err)
	}
}

// TestUnresumableMark: the terminal mark reads back after the records,
// refuses the resume (State.Resumable), refuses a later Append, and a
// frame after it is corruption.
func TestUnresumableMark(t *testing.T) {
	out := t.TempDir()
	j, err := Create(out, Identity{Tool: "swath"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if err := j.Append(rec(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := j.MarkUnresumable("protocol", "invalid page: out of order"); err != nil {
		t.Fatal(err)
	}
	if err := j.Append(rec(2)); err == nil {
		t.Fatal("a record appended after the unresumable mark")
	}
	j.Close()
	st, err := Read(out)
	if err != nil || len(st.Records) != 2 || st.Unresumable == nil || st.Unresumable.Cause != "protocol" {
		t.Fatalf("%+v %v", st, err)
	}
	var ue *UnresumableError
	if err := st.Resumable(); !errors.As(err, &ue) || ue.Mark.Reason != "invalid page: out of order" {
		t.Fatalf("Resumable: %v", err)
	}
	j, err = Reopen(out, &State{Header: st.Header, Records: st.Records})
	if err != nil {
		t.Fatal(err)
	}
	if err := j.append(rec(2)); err != nil {
		t.Fatal(err)
	}
	j.Close()
	if _, err := Read(out); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("a frame after the mark: %v", err)
	}
}

// TestFiltersAreIdentity: a resume with other filters, or none, is refused,
// and the filters change the identity's hash (args_hash); no filters keep
// the hash an unfiltered identity had.
func TestFiltersAreIdentity(t *testing.T) {
	a := Identity{Tool: "t", Provider: "s3", Filters: []string{"exclude=x"}}
	b := a
	b.Filters = []string{"exclude=y"}
	c := a
	c.Filters = nil
	if Check(a, a) != nil || Check(a, b) == nil || Check(a, c) == nil || Check(c, a) == nil {
		t.Fatal("filters not checked")
	}
	if a.Hash() == b.Hash() || a.Hash() == c.Hash() || c.Hash() != (Identity{Tool: "t", Provider: "s3"}).Hash() {
		t.Fatal("hash")
	}
}

// TestPartMaxRowsIsIdentity: the row bound fixes part boundaries, so a
// resume with another one is refused; 0 keeps an unbounded identity's hash.
func TestPartMaxRowsIsIdentity(t *testing.T) {
	a := Identity{Tool: "t", Provider: "s3", PartMaxRows: 1000}
	b := a
	b.PartMaxRows = 0
	if Check(a, a) != nil || Check(a, b) == nil || a.Hash() == b.Hash() || b.Hash() != (Identity{Tool: "t", Provider: "s3"}).Hash() {
		t.Fatal("part max rows not frozen")
	}
}

func TestEndpointMismatchSecrecy(t *testing.T) {
	for _, ep := range []string{"https://host/?sig=SECRET", "https://host/#SECRET", "https://user:SECRET@host"} {
		stored := Identity{Source: []Field{{Name: "endpoint", Value: ep}}}
		requested := Identity{Source: []Field{{Name: "endpoint", Value: "https://clean"}}}
		for _, pair := range [][2]Identity{{stored, requested}, {requested, stored}} {
			if err := Check(pair[0], pair[1]); err == nil || strings.Contains(err.Error(), "SECRET") {
				t.Errorf("Check error %v, want refusal without endpoint", err)
			}
		}
	}
}

func TestEndpointIdentityRedaction(t *testing.T) {
	const endpoint = "https://host/?sig=SECRET"
	original := Identity{Source: []Field{{Name: "endpoint", Value: endpoint, Canonical: endpoint}}}
	before := original.Hash()
	shown := original.Redacted()
	if strings.Contains(fmt.Sprint(shown), "SECRET") {
		t.Fatalf("credential in diagnostic identity: %+v", shown)
	}
	if original.Source[0].Value != endpoint || original.Source[0].Canonical != endpoint || original.Hash() != before {
		t.Fatal("diagnostic redaction changed the identity used for resume")
	}
}

func TestSourceMismatchSecrecy(t *testing.T) {
	err := Check(Identity{Source: []Field{{Name: "source", Value: "az://acct/c?sig=SECRET"}}}, Identity{Source: []Field{{Name: "source", Value: "az://acct/c"}}})
	if err == nil || strings.Contains(err.Error(), "SECRET") {
		t.Errorf("Check error %v, want refusal without root", err)
	}
}

func TestMismatchDiagnostics(t *testing.T) {
	for _, c := range []struct{ field, stored, requested, want string }{
		{"endpoint", "https://old:9000/a", "https://new:9000/b", "cannot resume: endpoint was https://old:9000/a, now https://new:9000/b"},
		{"source", "s3://old/p", "s3://new/p", "cannot resume: source was s3://old/p, now s3://new/p"},
		{"endpoint", "https://old/?sig=SECRET", "https://new/", "cannot resume: endpoint was [redacted], now https://new/"},
		{"endpoint", "https://old/", "https://user:SECRET@new/", "cannot resume: endpoint was https://old/, now [redacted]"},
		{"endpoint", "https://old/%3Fsig=SECRET%0A", "https://new/", "cannot resume: endpoint was [redacted], now https://new/"},
		{"source", "az://old/c?sig=SECRET", "az://new/c", "cannot resume: source was az://old/c?[redacted], now az://new/c"},
		{"source", "s3://old/p", "s3://user:SECRET@new/p", "cannot resume: source was s3://old/p, now s3://[redacted]"},
		{"source", "s3://old/p?literal#key", "s3://new/p?literal=100%", "cannot resume: source was s3://old/p?literal#key, now s3://new/p?literal=100%"},
		{"source", "az://old/c?sv=1&%73ig=SECRET", "az://new/c?SIG=SECRET", "cannot resume: source was az://old/c?[redacted], now az://new/c?[redacted]"},
		{"source", "az://old/c?%73ig=SECRET&x=100%", "az://new/c?%25252573ig=SECRET", "cannot resume: source was az://old/c?[redacted], now az://new/c?[redacted]"},
		{"source", "az://old/c?sig+=SECRET", "s3://new/p?mysig=1", "cannot resume: source was az://old/c?[redacted], now s3://new/p?mysig=1"},
		{"source", "https://old/p?sig=SECRET", "gs://new/p?x", "cannot resume: source was https://old/p?[redacted], now gs://new/p?x"},
		{"source", "az://old/c#SECRET", "gs://new/p#x", "cannot resume: source was az://old/c#[redacted], now gs://new/p#x"},
		{"endpoint", "https://old/%253Fsig=SECRET%25", "https://new/", "cannot resume: endpoint was [redacted], now https://new/"},
		{"container", "u:SECRET@b", "clean", "cannot resume: container was [redacted], now clean"},
		{"account", "acct", "u:SECRET@acct", "cannot resume: account was acct, now [redacted]"},
		{"region", "old", "new", "cannot resume: region was old, now new"},
	} {
		err := &MismatchError{Field: c.field, Stored: c.stored, Requested: c.requested}
		if got := err.Error(); got != c.want {
			t.Errorf("%s: %q, want %q", c.field, got, c.want)
		}
	}
}

// TestDestinationIdentity: a remote destination's provider, account,
// bucket, prefix, endpoint, region and layout are each frozen (compared
// and hashed); an Azure destination is shown with its account.
func TestDestinationIdentity(t *testing.T) {
	base := Destination{Provider: "s3", Bucket: "b", Prefix: "p/", Endpoint: "http://h", Region: "eu-west-3", Layout: "swath/remote-1"}
	id := Identity{Destination: &base}
	if err := Check(id, id); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		field  string
		change func(*Destination)
	}{
		{"destination", func(d *Destination) { d.Provider = "gs" }},
		{"destination", func(d *Destination) { d.Provider, d.Account = "az", "acct" }},
		{"endpoint", func(d *Destination) { d.Endpoint = "" }},
		{"destination region", func(d *Destination) { d.Region = "us-east-1" }},
		{"destination layout", func(d *Destination) { d.Layout = "x" }},
	} {
		d := base
		c.change(&d)
		other := Identity{Destination: &d}
		var m *MismatchError
		if err := Check(id, other); !errors.As(err, &m) || m.Field != c.field {
			t.Errorf("%+v: %v, want a %s mismatch", d, err, c.field)
		}
		if other.Hash() == id.Hash() {
			t.Errorf("%+v: same hash", d)
		}
	}
	az := Destination{Provider: "az", Account: "a1", Bucket: "c", Prefix: "p/", Layout: "swath/remote-1"}
	other := az
	other.Account = "a2"
	if err := Check(Identity{Destination: &az}, Identity{Destination: &other}); err == nil || !strings.Contains(err.Error(), "az://a1/c/p/") {
		t.Errorf("another account: %v", err)
	}
}
