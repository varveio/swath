// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package objfile

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strconv"
	"sync"
	"sync/atomic"
)

// ErrInvalidSnapshot reports a snapshot that Restore cannot take: malformed,
// of another version, or of another scope.
var ErrInvalidSnapshot = errors.New("objfile: invalid pin snapshot")

// snapshotVersion is the version of the snapshot format Snapshot writes and
// Restore reads.
const snapshotVersion = 1

// Pinned is an Opener's objects pinned across opens: the first Open of a name
// (or first read of an OpenSized Object, or ReadObject) records the object's
// size and Identity, and every later one of that name must find the same, or
// fails with ErrObjectChanged. A recorded pin is never
// replaced. Pinned re-proves the current object; it never reads an older
// version by its recorded identity. It is safe for concurrent use.
type Pinned struct {
	o      Opener
	scope  string
	sealed bool

	mu   sync.Mutex
	pins map[string]pin
}

type pin struct {
	Size     int64  `json:"size"`
	Identity string `json:"identity"`
}

// Pin pins the objects o opens. Scope names o's storage namespace (provider,
// bucket or account and container, custom endpoint, root prefix); a snapshot
// is restored only for the same scope.
func Pin(o Opener, scope string) *Pinned {
	return &Pinned{o: o, scope: scope, pins: map[string]pin{}}
}

// Restore returns the Pinned that snapshot records, sealed: it opens only the
// names the snapshot holds (the pins recorded when it was taken, see
// Snapshot: a sized open no read had confirmed is not among them), and any
// other name fails with an error wrapping fs.ErrNotExist without a request. A snapshot of another scope, of another
// version or malformed fails with ErrInvalidSnapshot.
func Restore(o Opener, scope string, snapshot []byte) (*Pinned, error) {
	pins, err := decodeSnapshot(snapshot, scope)
	if err != nil {
		return nil, err
	}
	return &Pinned{o: o, scope: scope, sealed: true, pins: pins}, nil
}

// ReportsIO is what the Opener it pins reports (IOReporter).
func (p *Pinned) ReportsIO() bool { return reportsIO(p.o) }

// Open opens name, a path CheckPath accepts, and checks it against its pin:
// the first successful Open records the object's size and Identity; a later
// one, or one that loses a race to record, must find the same, or it closes
// the object and fails with ErrObjectChanged. A recorded object that is gone
// also fails with ErrObjectChanged. An Object the wrapped Opener's Open
// returns unpinned (KnownSizes opens a name it knows the size of with
// OpenSized) is checked at its first read, as OpenSized's are.
func (p *Pinned) Open(ctx context.Context, name string) (Object, error) {
	if err := CheckPath(name); err != nil {
		return nil, err
	}
	p.mu.Lock()
	_, recorded := p.pins[name]
	p.mu.Unlock()
	if p.sealed && !recorded {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fmt.Errorf("%w: not in the pin snapshot", fs.ErrNotExist)}
	}
	f, err := p.o.Open(ctx, name)
	if err != nil {
		return nil, p.firstEvidence(name, "open", err)
	}
	if f.Identity() == "" {
		if f.Size() == 0 {
			// No read of it would reach the store: proved as OpenEmpty
			// says instead.
			f.Close()
			return p.OpenSized(ctx, name, 0)
		}
		// Pinned by its first read, as an OpenSized Object is (KnownSizes
		// below opens a name it knows the size of so): checked as
		// OpenSized's are, at that read.
		return p.lazy(name, f)
	}
	if err := p.check(name, "open", pin{Size: f.Size(), Identity: f.Identity()}); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// lazy wraps f, opened of name but not yet pinned, to be checked against
// the pin at its first read: a recorded pin of another size fails at once
// with ErrObjectChanged.
func (p *Pinned) lazy(name string, f Object) (Object, error) {
	p.mu.Lock()
	want, recorded := p.pins[name]
	p.mu.Unlock()
	if recorded && want.Size != f.Size() {
		f.Close()
		return nil, &fs.PathError{Op: "open", Path: name, Err: fmt.Errorf("%w: opened as %d bytes, pinned %d bytes at %q",
			ErrObjectChanged, f.Size(), want.Size, want.Identity)}
	}
	return &pinnedObject{Object: f, p: p, name: name}, nil
}

// OpenSized opens name, a path CheckPath accepts, of size bytes (for a
// positive size without a request, as Opener.OpenSized), and checks it
// against its pin at its first read: a recorded pin of another size fails at once with ErrObjectChanged;
// otherwise the first read that pins the Object records its size and
// Identity, or must find the recorded ones, else it fails with
// ErrObjectChanged and returns none of the bytes it read. Until then the
// Object's reads go to the store, so the current object is re-proved as
// Open re-proves it. A size other than the object's, found before any pin
// is recorded, is a *SizeMismatchError; after, ErrObjectChanged. Size 0,
// which no read reaches the store for, is proved at once, as OpenEmpty
// says: the store's metadata request (passed inwards as OpenSized(..., 0)),
// its size compared with 0, judged by the pin recorded when it ends, before
// a pin is recorded; a negative size is invalid.
func (p *Pinned) OpenSized(ctx context.Context, name string, size int64) (Object, error) {
	if err := CheckPath(name); err != nil {
		return nil, err
	}
	if size < 0 {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fmt.Errorf("%w: negative size %d", fs.ErrInvalid, size)}
	}
	p.mu.Lock()
	want, recorded := p.pins[name]
	p.mu.Unlock()
	if p.sealed && !recorded {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fmt.Errorf("%w: not in the pin snapshot", fs.ErrNotExist)}
	}
	if recorded && want.Size != size {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fmt.Errorf("%w: opened as %d bytes, pinned %d bytes at %q",
			ErrObjectChanged, size, want.Size, want.Identity)}
	}
	if size == 0 {
		// OpenEmpty's rule: the store's metadata request proves it (passed
		// inwards as OpenSized(..., 0), not Open, whose size a wrapper such
		// as KnownSizes may only hint), compared with 0 below, and judged
		// by the pin recorded when it ends, before anything is recorded.
		f, err := p.o.OpenSized(ctx, name, 0)
		if err != nil {
			return nil, p.firstEvidence(name, "open", err)
		}
		if err := p.check(name, "open", pin{Size: 0, Identity: f.Identity()}); err != nil {
			f.Close()
			return nil, err
		}
		return f, nil
	}
	f, err := p.o.OpenSized(ctx, name, size)
	if err != nil {
		return nil, err
	}
	return p.lazy(name, f)
}

// ReadObject reads name, a path CheckPath accepts, whole (ObjectReader)
// and checks it against its pin as Open does: the first read records the
// object's size and Identity, and a later one must find the same. An
// object over limit is ErrTooLarge, or ErrObjectChanged when its Identity
// is not the recorded one; it records nothing.
func (p *Pinned) ReadObject(ctx context.Context, name string, limit int64) ([]byte, string, error) {
	if err := CheckPath(name); err != nil {
		return nil, "", err
	}
	p.mu.Lock()
	_, recorded := p.pins[name]
	p.mu.Unlock()
	if p.sealed && !recorded {
		return nil, "", &fs.PathError{Op: "read", Path: name, Err: fmt.Errorf("%w: not in the pin snapshot", fs.ErrNotExist)}
	}
	b, id, err := ReadObject(ctx, p.o, name, limit)
	switch {
	case errors.Is(err, ErrTooLarge):
		p.mu.Lock()
		want, recorded := p.pins[name]
		p.mu.Unlock()
		if recorded && (id != want.Identity || want.Size <= limit) {
			return nil, "", &fs.PathError{Op: "read", Path: name, Err: fmt.Errorf("%w: more than %d bytes at %q, pinned %d bytes at %q",
				ErrObjectChanged, limit, id, want.Size, want.Identity)}
		}
		return nil, id, err
	case err != nil:
		return nil, "", p.firstEvidence(name, "read", err)
	}
	if err := p.check(name, "read", pin{Size: int64(len(b)), Identity: id}); err != nil {
		return nil, "", err
	}
	return b, id, nil
}

// firstEvidence judges the failure err of an open or read of name, which
// may be its first evidence (a metadata request, a whole read, a sized
// open's own check), by the pin recorded now: against a recorded pin, a
// missing object or another size is ErrObjectChanged; without one, err
// stands.
func (p *Pinned) firstEvidence(name, op string, err error) error {
	if changed, cerr := p.changed(name, op, err); changed {
		return cerr
	}
	return err
}

// changed reports whether err, judged as firstEvidence judges it, is a
// change of the recorded object, and the error to report then.
func (p *Pinned) changed(name, op string, err error) (bool, error) {
	p.mu.Lock()
	now, recorded := p.pins[name]
	p.mu.Unlock()
	if !recorded || err == nil {
		return false, nil
	}
	var sm *SizeMismatchError
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return true, fmt.Errorf("%w: %w", ErrObjectChanged, err)
	case errors.As(err, &sm):
		return true, &fs.PathError{Op: op, Path: name, Err: fmt.Errorf("%w: %d bytes, pinned %d bytes at %q",
			ErrObjectChanged, sm.Actual, now.Size, now.Identity)}
	}
	return false, nil
}

// check records got as name's pin when none is, and otherwise fails with
// ErrObjectChanged unless got is the recorded pin.
func (p *Pinned) check(name, op string, got pin) error {
	if got.Identity == "" {
		return &fs.PathError{Op: op, Path: name, Err: errors.New("the object has no identity to pin")}
	}
	p.mu.Lock()
	want, recorded := p.pins[name]
	if !recorded {
		p.pins[name] = got
		want = got
	}
	p.mu.Unlock()
	if got != want {
		return &fs.PathError{Op: op, Path: name, Err: fmt.Errorf("%w: %d bytes at %q, pinned %d bytes at %q",
			ErrObjectChanged, got.Size, got.Identity, want.Size, want.Identity)}
	}
	return nil
}

// pinnedObject is an Object of Pinned.OpenSized: its reads are checked
// against the pin until one has pinned the Object and matched it. Its
// Identity is "" until then: the wrapped Object's, which a read may have
// pinned to a version the check rejects, is only checked, never shown, so
// that a batch takes the Object for unpinned until the check has passed.
type pinnedObject struct {
	Object
	p       *Pinned
	name    string
	checked atomic.Bool
}

// confirm checks the Object against its pin once a read, which failed with
// err (or nil), has pinned it: it returns the error the read is to fail
// with instead, after whether there is one. A read that failed before pinning
// (Identity still "") is not checked: it returned no bytes. A missing object
// of a recorded pin is ErrObjectChanged, as is a size other than a recorded
// pin's (a *SizeMismatchError of the read, which is not kept).
func (f *pinnedObject) confirm(err error) (bool, error) {
	if f.checked.Load() {
		return false, nil
	}
	// The pin recorded now, by this handle's open or by another's read
	// since, is what a missing object or another size is judged against.
	if changed, cerr := f.p.changed(f.name, "read", err); changed {
		return true, cerr
	}
	id := f.Object.Identity()
	if id == "" {
		return false, nil
	}
	if cerr := f.p.check(f.name, "read", pin{Size: f.Size(), Identity: id}); cerr != nil {
		return true, cerr
	}
	f.checked.Store(true)
	return false, nil
}

// Identity is the pinned version once a read has passed the check, else "".
func (f *pinnedObject) Identity() string {
	if !f.checked.Load() {
		return ""
	}
	return f.Object.Identity()
}

func (f *pinnedObject) ReadAt(p []byte, off int64) (int, error) {
	return f.readAt(context.Background(), p, off)
}

func (f *pinnedObject) WithContext(ctx context.Context) io.ReaderAt {
	return readerFunc(func(p []byte, off int64) (int, error) { return f.readAt(ctx, p, off) })
}

func (f *pinnedObject) readAt(ctx context.Context, p []byte, off int64) (int, error) {
	n, err := f.Object.WithContext(ctx).ReadAt(p, off)
	if replaced, cerr := f.confirm(err); replaced {
		return 0, cerr
	}
	return n, err
}

// ReadRanges runs the batch through the Object's own checked reads, under
// the policy of the Object it wraps, so that every read is checked against
// the pin before its range counts as filled, and a mismatch found before one
// has passed stops the batch.
func (f *pinnedObject) ReadRanges(ctx context.Context, ranges []Range) error {
	return ReadRangesWith(ctx, f, ranges, policyOf(f.Object))
}

func (f *pinnedObject) ReportsIO() bool { return reportsIO(f.Object) }

func (f *pinnedObject) PinsConcurrently() bool { return pinsConcurrently(f.Object) }

func (f *pinnedObject) batchPolicy() BatchPolicy { return policyOf(f.Object) }

// Snapshot returns the pins recorded so far as versioned JSON,
// {"version":1,"scope":...,"objects":{name:{"size":n,"identity":s}}}, with
// members in a fixed order and names sorted, so that equal pins give equal
// bytes. It holds the pins recorded: an Open whose store asks for metadata
// (every store package's) records at the open; an OpenSized, a KnownSizes
// Open of a mapped size, records at its first read that reaches the store,
// so one only opened, sized (Size), read empty or at its end, or batched
// with no range, is not in it yet, and Restore of it refuses the name. An
// OpenSized(..., 0) records at the open (its metadata request proves it).
// It records objects, not which objects a dataset needs: that a snapshot
// holds every object a reader requires is established by the reader that
// opened, and read, them.
func (p *Pinned) Snapshot() ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return json.Marshal(struct {
		Version int            `json:"version"`
		Scope   string         `json:"scope"`
		Objects map[string]pin `json:"objects"`
	}{snapshotVersion, p.scope, p.pins})
}

// decodeSnapshot reads a snapshot strictly: exactly the members Snapshot
// writes, each once, names CheckPath accepts, sizes of at least 0 and
// identities non-empty without control characters.
func decodeSnapshot(b []byte, scope string) (map[string]pin, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var (
		version, gotScope bool
		pins              map[string]pin
	)
	err := members(d, func(key string) error {
		switch key {
		case "version":
			n, err := integer(d)
			if err != nil {
				return err
			}
			if n != snapshotVersion {
				return fmt.Errorf("version %d, want %d", n, snapshotVersion)
			}
			version = true
		case "scope":
			s, err := text(d)
			if err != nil {
				return err
			}
			if s != scope {
				return fmt.Errorf("scope %q, want %q", s, scope)
			}
			gotScope = true
		case "objects":
			pins = map[string]pin{}
			return members(d, func(name string) error {
				if err := CheckPath(name); err != nil {
					return err
				}
				pn, err := decodePin(d)
				if err != nil {
					return fmt.Errorf("%q: %w", name, err)
				}
				pins[name] = pn
				return nil
			})
		default:
			return fmt.Errorf("unknown member %q", key)
		}
		return nil
	})
	if err == nil {
		if _, end := d.Token(); end != io.EOF {
			err = errors.New("data after the snapshot")
		}
	}
	if err == nil && (!version || !gotScope || pins == nil) {
		err = errors.New("missing version, scope or objects")
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSnapshot, err)
	}
	return pins, nil
}

func decodePin(d *json.Decoder) (pin, error) {
	var (
		pn             pin
		size, identity bool
	)
	err := members(d, func(key string) error {
		var err error
		switch key {
		case "size":
			pn.Size, err = integer(d)
			size = err == nil
		case "identity":
			pn.Identity, err = text(d)
			identity = err == nil
		default:
			return fmt.Errorf("unknown member %q", key)
		}
		return err
	})
	switch {
	case err != nil:
		return pin{}, err
	case !size || !identity:
		return pin{}, errors.New("missing size or identity")
	case pn.Size < 0:
		return pin{}, fmt.Errorf("negative size %d", pn.Size)
	case pn.Identity == "":
		return pin{}, errors.New("empty identity")
	}
	for _, r := range pn.Identity {
		if r < 0x20 || r == 0x7f {
			return pin{}, errors.New("identity contains a control character")
		}
	}
	return pn, nil
}

// members reads a JSON object from d, calling member with each key, once
// per key, to read its value.
func members(d *json.Decoder, member func(key string) error) error {
	if t, err := d.Token(); err != nil {
		return err
	} else if t != json.Delim('{') {
		return fmt.Errorf("%v where an object was expected", t)
	}
	seen := map[string]bool{}
	for d.More() {
		t, err := d.Token()
		if err != nil {
			return err
		}
		key := t.(string) // the decoder reads only string keys in an object
		if seen[key] {
			return fmt.Errorf("duplicate member %q", key)
		}
		seen[key] = true
		if err := member(key); err != nil {
			return err
		}
	}
	_, err := d.Token() // the closing brace
	return err
}

func integer(d *json.Decoder) (int64, error) {
	t, err := d.Token()
	if err != nil {
		return 0, err
	}
	n, ok := t.(json.Number)
	if !ok {
		return 0, fmt.Errorf("%v where an integer was expected", t)
	}
	return strconv.ParseInt(string(n), 10, 64)
}

func text(d *json.Decoder) (string, error) {
	t, err := d.Token()
	if err != nil {
		return "", err
	}
	s, ok := t.(string)
	if !ok {
		return "", fmt.Errorf("%v where a string was expected", t)
	}
	return s, nil
}
