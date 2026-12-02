// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package dataset

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"time"

	"github.com/varveio/swath/internal/faults"
)

// Sentinel errors for CURRENT snapshot pointer management.
var (
	// ErrCurrentMismatch reports that CURRENT does not match the expected
	// snapshot digest (or already exists when absence was expected).
	ErrCurrentMismatch = errors.New("CURRENT does not match expected snapshot")
	// ErrInvalidCurrent reports that CURRENT is not a valid 65-byte
	// snapshot pointer (64 lowercase hex digits followed by a line feed).
	ErrInvalidCurrent = errors.New("CURRENT is not a valid snapshot pointer")
)

const (
	digestHexLen = sha256.Size * 2
	currentSize  = digestHexLen + 1 // 64 lowercase hex digits + '\n'
	lockRetryMin = time.Millisecond
	lockRetryMax = 25 * time.Millisecond
)

// onLockContended runs in Dir.Lock right before waiting on lock contention.
// Tests set it to synchronize cancellation deterministically.
var onLockContended func()

// DirLock holds the exclusive advisory lock (.swath/lock) on a dataset
// directory, mutually excluding concurrent snapshot commits and swath list
// --overwrite runs on the same directory.
type DirLock struct {
	dir  *Dir
	ws   *Sub
	file *os.File
	info fs.FileInfo
}

// Lock opens .swath (creating it if absent, refusing symlinks and junctions
// with ErrUnsafeLayout), opens .swath/lock as a regular file without
// following symlinks, and acquires an exclusive advisory OS lock. When
// contended, Lock retries with bounded backoff until acquired or ctx is
// done.
func (d *Dir) Lock(ctx context.Context) (*DirLock, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ws, err := d.Sub(Workspace, true)
	if err != nil {
		return nil, err
	}
	f, info, err := openLockFile(ws)
	if err != nil {
		_ = ws.Close()
		return nil, err
	}
	wait := lockRetryMin
	for {
		err := lockFile(f)
		if err == nil {
			// Verify .swath is still at its name in d and .swath/lock still
			// names the exact inode we locked (guards against the
			// unlinked-lock-file race).
			if err := ws.Held(); err != nil {
				unlockFile(f)
				_ = f.Close()
				_ = ws.Close()
				return nil, err
			}
			now, err := NeedIn(ws.root, LockName, false, false)
			if err == nil && os.SameFile(now, info) {
				return &DirLock{dir: d, ws: ws, file: f, info: info}, nil
			}
			unlockFile(f)
			_ = f.Close()
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				_ = ws.Close()
				return nil, fmt.Errorf("%s: %w", Workspace, err)
			}
			if err := ctx.Err(); err != nil {
				_ = ws.Close()
				return nil, err
			}
			f, info, err = openLockFile(ws)
			if err != nil {
				_ = ws.Close()
				return nil, err
			}
			wait = lockRetryMin
			continue
		}
		if !isLockContended(err) {
			_ = f.Close()
			_ = ws.Close()
			return nil, fmt.Errorf("lock %s/%s: %w", Workspace, LockName, err)
		}
		if hook := onLockContended; hook != nil {
			hook()
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			_ = f.Close()
			_ = ws.Close()
			return nil, ctx.Err()
		case <-timer.C:
		}
		wait = min(wait*2, lockRetryMax)
	}
}

// openLockFile opens or creates LockName inside ws without following
// symlinks and verifies that the opened descriptor is a regular file with
// the same inode as the directory entry.
func openLockFile(ws *Sub) (*os.File, fs.FileInfo, error) {
	before, err := NeedIn(ws.root, LockName, false, true)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", Workspace, err)
	}
	f, err := ws.root.OpenFile(LockName, os.O_CREATE|os.O_RDWR|openNonblock, 0o644)
	if err != nil {
		return nil, nil, fmt.Errorf("%s/%s: %w", Workspace, LockName, err)
	}
	got, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("%s/%s: %w", Workspace, LockName, err)
	}
	if !got.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, &LayoutError{Path: Workspace + "/" + LockName, Want: "a regular file", Got: kind(got.Mode())}
	}
	if before == nil {
		before, err = NeedIn(ws.root, LockName, false, false)
		if err != nil {
			_ = f.Close()
			return nil, nil, fmt.Errorf("%s: %w", Workspace, err)
		}
	}
	if !os.SameFile(before, got) {
		_ = f.Close()
		return nil, nil, &LayoutError{Path: Workspace + "/" + LockName, Want: "the regular file found there", Got: "another file once opened"}
	}
	return f, got, nil
}

// Verify checks that l is still held and that .swath and .swath/lock in
// the dataset directory still name the exact workspace and lock file
// acquired by Dir.Lock.
func (l *DirLock) Verify() error {
	if l == nil || l.file == nil {
		return errors.New("dataset lock is not held")
	}
	if err := l.ws.Held(); err != nil {
		return fmt.Errorf("verify dataset lock: %w", err)
	}
	now, err := NeedIn(l.ws.root, LockName, false, false)
	if err != nil {
		return fmt.Errorf("verify dataset lock %s/%s: %w", Workspace, LockName, err)
	}
	if !os.SameFile(now, l.info) {
		return fmt.Errorf("verify dataset lock: %s/%s was replaced", Workspace, LockName)
	}
	return nil
}

// Release unlocks the dataset directory and closes the lock file and
// workspace handle. Calling Release more than once is a no-op.
func (l *DirLock) Release() error {
	if l == nil || l.file == nil {
		return nil
	}
	f, ws := l.file, l.ws
	l.file, l.ws, l.info = nil, nil, nil
	unlockFile(f)
	return errors.Join(f.Close(), ws.Close())
}

// ReadCurrent reads CURRENT from d without following symlinks or blocking
// on a FIFO. If CURRENT is absent, it returns "", false, nil. If CURRENT is
// not a regular file, it returns "", true, and an error matching
// ErrUnsafeLayout. If CURRENT is a regular file whose bytes are not 64
// lowercase hexadecimal digits followed by '\n', it returns "", true, and
// an error matching ErrInvalidCurrent.
func (d *Dir) ReadCurrent() (digest string, exists bool, err error) {
	f, err := openCurrentNoFollow(d.root)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", false, nil
		}
		if errors.Is(err, ErrUnsafeLayout) {
			return "", true, err
		}
		return "", false, fmt.Errorf("open %s: %w", CurrentName, err)
	}
	defer f.Close()

	raw, err := io.ReadAll(io.LimitReader(f, currentSize+1))
	if err != nil {
		return "", true, fmt.Errorf("read %s: %w", CurrentName, err)
	}
	if len(raw) > currentSize {
		return "", true, fmt.Errorf("%w: %s is longer than %d bytes", ErrInvalidCurrent, CurrentName, currentSize)
	}
	if len(raw) < currentSize {
		return "", true, fmt.Errorf("%w: %s is %d bytes, want %d", ErrInvalidCurrent, CurrentName, len(raw), currentSize)
	}
	if raw[digestHexLen] != '\n' || !isDigest(raw[:digestHexLen]) {
		return "", true, fmt.Errorf("%w: %s must be 64 lowercase hexadecimal digits and a line feed", ErrInvalidCurrent, CurrentName)
	}
	return string(raw[:digestHexLen]), true, nil
}

// ReplaceCurrent atomically installs or updates CURRENT to digest while
// holding l (SNAPSHOT-5, SNAPSHOT-6). When expected is "", CURRENT must not
// exist (installed conditionally via hard link); otherwise CURRENT must
// currently hold expected (replaced atomically via rename). A malformed or
// non-regular CURRENT is always refused and never overwritten.
func (l *DirLock) ReplaceCurrent(digest, expected string) error {
	if err := l.Verify(); err != nil {
		return err
	}
	if !isDigest([]byte(digest)) {
		return fmt.Errorf("invalid target digest %q: want 64 lowercase hexadecimal digits", digest)
	}
	if expected != "" && !isDigest([]byte(expected)) {
		return fmt.Errorf("invalid expected digest %q: want empty or 64 lowercase hexadecimal digits", expected)
	}

	got, exists, err := l.dir.ReadCurrent()
	if err != nil {
		return err
	}
	if expected == "" {
		if exists {
			return fmt.Errorf("%w: %s already names %s", ErrCurrentMismatch, CurrentName, got)
		}
	} else {
		if !exists {
			return fmt.Errorf("%w: %s is absent, expected %s", ErrCurrentMismatch, CurrentName, expected)
		}
		if got != expected {
			return fmt.Errorf("%w: %s names %s, expected %s", ErrCurrentMismatch, CurrentName, got, expected)
		}
	}

	tmp, f, err := createCurrentTemp(l.dir.root)
	if err != nil {
		return fmt.Errorf("create temp %s: %w", CurrentName, err)
	}
	removeTmp := true
	defer func() {
		if removeTmp {
			_ = l.dir.root.Remove(tmp)
		}
	}()

	payload := []byte(digest + "\n")
	_, werr := faults.Write(f, payload)
	if werr == nil {
		werr = faults.Sync(f)
	}
	if err := errors.Join(werr, f.Close()); err != nil {
		return fmt.Errorf("write %s: %w", CurrentName, err)
	}

	if err := l.Verify(); err != nil {
		return err
	}

	var removeErr error
	if expected == "" {
		if err := l.dir.root.Link(tmp, CurrentName); err != nil {
			if errors.Is(err, fs.ErrExist) {
				return fmt.Errorf("%w: %s already exists", ErrCurrentMismatch, CurrentName)
			}
			return fmt.Errorf("install %s: %w", CurrentName, err)
		}
		removeTmp = false
		if rerr := l.dir.root.Remove(tmp); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			removeErr = fmt.Errorf("remove temp %s: %w", tmp, rerr)
		}
	} else {
		if err := renameInRoot(l.dir.root, tmp, CurrentName); err != nil {
			return fmt.Errorf("replace %s: %w", CurrentName, err)
		}
		removeTmp = false
	}

	var syncErr error
	if serr := l.dir.Sync(); serr != nil {
		syncErr = fmt.Errorf("sync after %s: %w", CurrentName, serr)
	}
	return errors.Join(removeErr, syncErr)
}

// CleanCurrentTemps removes any leftover temporary files created for
// CURRENT (.CURRENT.<hex>.tmp) in the dataset root while holding l. Only
// regular files matching TempOf(CurrentName, name) that keep does not
// retain are removed; CURRENT itself and unrelated entries are untouched.
// If any file is removed, the dataset directory is synced.
func (l *DirLock) CleanCurrentTemps(keep func(name string) bool) error {
	if err := l.Verify(); err != nil {
		return err
	}
	d, err := l.dir.root.Open(".")
	if err != nil {
		return fmt.Errorf("list dataset root: %w", err)
	}
	names, err := d.Readdirnames(-1)
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("list dataset root: %w", err)
	}
	removed := false
	for _, name := range names {
		if name == CurrentName || !TempOf(CurrentName, name) || (keep != nil && keep(name)) {
			continue
		}
		fi, err := l.dir.root.Lstat(name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("stat %s: %w", name, err)
		}
		if !fi.Mode().IsRegular() {
			continue
		}
		if err := l.Verify(); err != nil {
			return err
		}
		if err := l.dir.root.Remove(name); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return fmt.Errorf("remove %s: %w", name, err)
		}
		removed = true
	}
	if removed {
		if err := l.dir.Sync(); err != nil {
			return fmt.Errorf("sync after cleaning %s temps: %w", CurrentName, err)
		}
	}
	return nil
}

// createCurrentTemp creates an exclusive temporary file
// .CURRENT.<8 random hex>.tmp in r (matching TempOf(CurrentName, name)).
func createCurrentTemp(r *os.Root) (string, *os.File, error) {
	var b [4]byte
	for range 8 {
		if _, err := rand.Read(b[:]); err != nil {
			return "", nil, err
		}
		name := fmt.Sprintf(".%s.%s.tmp", CurrentName, hex.EncodeToString(b[:]))
		f, err := r.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		if err == nil {
			return name, f, nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return "", nil, err
		}
	}
	return "", nil, fmt.Errorf("could not allocate unique temp file for %s", CurrentName)
}

// isDigest reports whether b is 64 lowercase hexadecimal digits.
func isDigest(b []byte) bool {
	if len(b) != digestHexLen {
		return false
	}
	for _, c := range b {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
