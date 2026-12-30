// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package dataset

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/longpath"
)

// Errors returned by Prepare.
var (
	ErrOutIsRoot  = errors.New("output is the listed root or one of its ancestors")
	ErrNotEmpty   = errors.New("output directory is not empty")
	ErrNotDataset = errors.New("output directory does not hold a previous swath dataset")
	// ErrPriorRelease is a resume of a directory that an interrupted 0.3 run left.
	ErrPriorRelease = errors.New("the output directory holds an interrupted run written by swath 0.3, which cannot be resumed; --overwrite replaces it")
	ErrInsideRoot   = errors.New("cannot replace an output inside the listed root")
	ErrRootNotDir   = errors.New("root is not a directory")
)

// otherSchema is an ErrNotDataset of a dataset of schema have, which a run
// of schema want does not replace.
type otherSchema struct{ have, want string }

func (e otherSchema) Error() string {
	return fmt.Sprintf("output directory holds a dataset of schema %s, not the %s this run writes; write to a new directory", e.have, e.want)
}

func (otherSchema) Is(target error) bool { return target == ErrNotDataset }

// Prepare validates out against root (Usable) and creates out/data. out may
// not be root or an ancestor of root (by path and by directory identity,
// along the given and the symlink-resolved root path). A non-empty out is
// refused unless replace is set, and replacing requires a previous dataset
// of this schema outside root; it removes only the dataset's own entries.
// An empty root means the source is not a local tree. The caller holds the
// output lock.
func Prepare(out, root, schemaID string, replace bool) error {
	absOut, err := Usable(out, root, schemaID, replace)
	if err != nil {
		return err
	}
	return prepareOut(absOut, replace)
}

// Usable applies Prepare's refusals without changing anything, so a run
// refuses an output it may not use before it creates its lock there.
// Prepare checks again under the lock. It returns out's absolute path.
func Usable(out, root, schemaID string, replace bool) (string, error) {
	absOut, err := filepath.Abs(out)
	if err != nil {
		return "", err
	}
	// inside reports whether out is inside root, asked only where it
	// decides the refusal.
	inside := func() (bool, error) { return false, nil }
	if root != "" { // a local listing: protect the listed tree
		absRoot, err := filepath.Abs(root)
		if err != nil {
			return "", err
		}
		if absOut == absRoot || isUnder(absRoot, absOut) {
			return "", fmt.Errorf("%s: %w", out, ErrOutIsRoot)
		}
		if fi, err := os.Stat(absOut); err == nil {
			if ancestorOrSelf(absRoot, fi) {
				return "", fmt.Errorf("%s: %w (same directory identity)", out, ErrOutIsRoot)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("stat output: %w", err)
		}
		inside = func() (bool, error) { return insideRoot(absRoot, absOut) }
		if replace {
			in, err := inside()
			if err != nil {
				return "", err
			}
			if in {
				return "", fmt.Errorf("%s: %w", out, ErrInsideRoot)
			}
		}
	}
	ents, err := os.ReadDir(absOut)
	switch {
	case err == nil && nonLock(absOut, ents) > 0:
		if !replace {
			// Inside the root, replacing is refused too: say so now,
			// before --overwrite is tried.
			if in, err := inside(); err == nil && in {
				return "", fmt.Errorf("%s: %w, and %w", out, ErrNotEmpty, ErrInsideRoot)
			}
			return "", fmt.Errorf("%s: %w", out, ErrNotEmpty)
		}
		if err := replaceable(absOut, schemaID); err != nil {
			return "", fmt.Errorf("%s: %w", out, err)
		}
	case err != nil && !errors.Is(err, os.ErrNotExist):
		return "", fmt.Errorf("read output: %w", err)
	}
	return absOut, nil
}

// prepareOut removes a previous dataset's own entries (Usable allowed it)
// and creates out/data.
func prepareOut(absOut string, replace bool) error {
	if ents, err := os.ReadDir(absOut); err == nil && replace && nonLock(absOut, ents) > 0 {
		// The commit record goes first, durably: from here the directory
		// holds no dataset, so a crash part way through the removal never
		// leaves a manifest naming parts already gone. Sync immediately
		// after manifest.json so a crash cannot persist CURRENT's removal
		// while manifest.json is still visible.
		for _, n := range commitEntries {
			if err := os.RemoveAll(filepath.Join(absOut, n)); err != nil {
				return fmt.Errorf("remove previous dataset: %w", err)
			}
			if n == ManifestName {
				if err := syncDir(absOut); err != nil {
					return fmt.Errorf("remove previous dataset: %w", err)
				}
			}
		}
		if err := syncDir(absOut); err != nil {
			return fmt.Errorf("remove previous dataset: %w", err)
		}
		if err := faults.At("overwrite-uncommitted"); err != nil {
			return err
		}
		root, _ := os.ReadDir(absOut)
		for _, name := range ownEntries {
			names := []string{name, name + ".tmp"} // .tmp: earlier builds' temporary files
			for _, e := range root {
				if TempOf(name, e.Name()) {
					names = append(names, e.Name())
				}
			}
			for _, n := range names {
				if err := os.RemoveAll(filepath.Join(absOut, n)); err != nil {
					return fmt.Errorf("remove previous dataset: %w", err)
				}
			}
		}
		if err := removeSnapshotDirs(absOut); err != nil {
			return fmt.Errorf("remove previous dataset: %w", err)
		}
		// Empty the workspace but keep the lock: its holder is this run.
		ws, _ := os.ReadDir(filepath.Join(absOut, Workspace))
		for _, e := range ws {
			if e.Name() != LockName {
				if err := os.RemoveAll(filepath.Join(absOut, Workspace, e.Name())); err != nil {
					return fmt.Errorf("remove previous run: %w", err)
				}
			}
		}
	}
	for _, d := range []string{DataDir, filepath.Join(Workspace, PartsDir)} {
		if err := os.MkdirAll(filepath.Join(absOut, d), 0o755); err != nil {
			return fmt.Errorf("create output: %w", err)
		}
	}
	// data/ and the parts directory must survive a power loss once a part
	// is recorded in them.
	if err := errors.Join(syncDir(filepath.Join(absOut, Workspace)), syncDir(absOut), syncDir(filepath.Dir(absOut))); err != nil {
		return fmt.Errorf("sync output: %w", err)
	}
	return nil
}

// A run that replaces the committed dataset in out (--overwrite) leaves it
// readable until the replacement is committed: it lists into NextDir(out),
// a dataset directory of its own inside out's workspace, and its commit
// installs that dataset in out (InstallNext); the replaced dataset's
// entries are removed after (RemoveNext).
const (
	nextName     = "next"
	retiringName = "retiring" // in NextDir: the replaced entries, while they are moved
	retiredName  = "retired"  // in NextDir: the replaced entries, all moved
)

// NextDir is the dataset directory of the run that replaces out's dataset.
func NextDir(out string) string { return filepath.Join(out, Workspace, nextName) }

// InstallPending reports whether NextDir(out) holds a committed dataset not
// yet installed in out (its manifest is still there).
func InstallPending(out string) bool {
	fi, err := os.Lstat(filepath.Join(NextDir(out), ManifestName))
	return err == nil && fi.Mode().IsRegular()
}

// Staged reports whether out holds a replacement to continue (an
// interrupted journaled run in NextDir(out)) or to install
// (InstallPending); the leftovers of one installed are neither.
func Staged(out string) bool {
	if InstallPending(out) {
		return true
	}
	if _, err := os.Lstat(filepath.Join(NextDir(out), retiredName)); err == nil {
		return false
	}
	return Resumable(NextDir(out))
}

// NextAbandoned reports whether out holds a replacement that stopped
// without a journal: nothing to continue, to install or installed.
func NextAbandoned(out string) bool {
	_, err := os.Lstat(filepath.Join(NextDir(out), retiredName))
	return NextFound(out) && !Staged(out) && errors.Is(err, os.ErrNotExist)
}

// NextFound reports whether out holds a replacement's directory: one to
// continue (Staged), to install (InstallPending), or the leftovers of one
// installed, which RemoveNext removes.
func NextFound(out string) bool {
	_, err := os.Lstat(NextDir(out))
	return err == nil
}

// InstallNext installs the dataset committed in NextDir(out) in out, in
// place of out's (nothing when none is pending): first every entry of out's
// dataset moves into NextDir, the commit entries (the manifest) first and
// durably, out and the retiring directory synced before any other entry
// moves, so that from then on out holds no committed dataset (the retired
// directory, renamed into place once all are moved, records that); then
// the new dataset's data/ moves into out, synced, and its manifest last:
// that rename is the installation. A crash at any point leaves a state
// that InstallNext, run again, finishes. A rename the platform refuses
// while the entries are retired (Windows, a reader holding a part open) is
// undone (restore): out keeps its dataset and the replacement stays
// pending. A rename refused after the retirement is not undone: out holds
// no dataset until InstallNext, run again (swath resume), finishes. The
// part paths are reused: a reader of the old manifest during the
// installation can find its parts missing or replaced. The caller holds
// out's lock.
func InstallNext(out string) error {
	if !InstallPending(out) {
		return nil
	}
	next := NextDir(out)
	retired := filepath.Join(next, retiredName)
	if _, err := os.Lstat(retired); errors.Is(err, os.ErrNotExist) {
		retiring := filepath.Join(next, retiringName)
		if err := os.MkdirAll(retiring, 0o755); err != nil {
			return fmt.Errorf("retire the replaced dataset: %w", err)
		}
		var moved []string
		// The commit entries move first, and both directories are synced
		// before any other entry moves (as prepareOut's removal): no later
		// rename reaches the disk before the manifest has left out. Sync
		// immediately after manifest.json's slot (even on retry when
		// manifest.json already moved before a failed sync) so a crash
		// cannot persist CURRENT's retirement while manifest.json is still
		// in out.
		for _, names := range [][]string{commitEntries, ownEntries} {
			for _, n := range names {
				if _, err := os.Lstat(filepath.Join(out, n)); err == nil {
					err := faults.At("install-retire") // tests: a refused rename
					if err == nil {
						err = renameFile(filepath.Join(out, n), filepath.Join(retiring, n))
					}
					if err != nil {
						return fmt.Errorf("retire the replaced dataset: %w", errors.Join(err, restore(out, retiring, moved)))
					}
					moved = append(moved, n)
				}
				if n == ManifestName {
					if err := errors.Join(syncDir(retiring), syncDir(out)); err != nil {
						return fmt.Errorf("retire the replaced dataset: %w", err)
					}
				}
			}
			if err := errors.Join(syncDir(retiring), syncDir(out)); err != nil {
				return fmt.Errorf("retire the replaced dataset: %w", err)
			}
		}
		if err := retireSnapshotDirs(out, retiring, &moved); err != nil {
			return fmt.Errorf("retire the replaced dataset: %w", err)
		}
		if err := renameFile(retiring, retired); err != nil {
			return fmt.Errorf("retire the replaced dataset: %w", noDataset(out, err))
		}
		if err := syncDir(next); err != nil {
			return fmt.Errorf("retire the replaced dataset: %w", err)
		}
	} else if err != nil {
		return fmt.Errorf("install the replacement: %w", err)
	}
	if err := faults.At("install-retired"); err != nil {
		return err
	}
	for _, n := range ownEntries {
		if n == ManifestName {
			continue
		}
		if _, err := os.Lstat(filepath.Join(next, n)); err == nil {
			if err := renameFile(filepath.Join(next, n), filepath.Join(out, n)); err != nil {
				return fmt.Errorf("install the replacement: %w", noDataset(out, err))
			}
		}
	}
	if err := syncDir(out); err != nil {
		return fmt.Errorf("install the replacement: %w", err)
	}
	if err := faults.At("install-data"); err != nil {
		return err
	}
	if err := renameFile(filepath.Join(next, ManifestName), filepath.Join(out, ManifestName)); err != nil {
		return fmt.Errorf("install the replacement: %w", noDataset(out, err))
	}
	if err := syncDir(out); err != nil {
		return fmt.Errorf("install the replacement: %w", err)
	}
	return nil
}

// removeSnapshotDirs removes swath-owned snapshot entries inside real
// manifests/ and patches/ directories through held, no-follow directory
// handles, removing each directory only when empty and leaving symlinks and
// unrelated user files untouched.
func removeSnapshotDirs(absOut string) error {
	outDir, err := OpenDir(absOut)
	if err != nil {
		return err
	}
	defer outDir.Close()
	for _, sd := range snapshotDirs {
		sub, err := outDir.Sub(sd, false)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) || errors.Is(err, ErrUnsafeLayout) {
				continue
			}
			return err
		}
		err = cleanSnapshotSub(sub, sd)
		err = errors.Join(err, sub.Close())
		if err != nil {
			return err
		}
	}
	return nil
}

func cleanSnapshotSub(sub *Sub, sd string) error {
	names, err := sub.Names()
	if err != nil {
		return err
	}
	removedAny := false
	for _, name := range names {
		fi, err := sub.root.Lstat(name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !isSnapshotOwned(sd, name, fi.Mode()) {
			continue
		}
		if fi.Mode().IsDir() {
			err = sub.RemoveAll(name)
		} else {
			err = sub.Remove(name)
		}
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		removedAny = true
	}
	if removedAny {
		if err := sub.Sync(); err != nil {
			return err
		}
	}
	if _, err := sub.RemoveIfEmpty(); err != nil {
		return err
	}
	return nil
}

// retireSnapshotDirs moves swath-owned snapshot entries from real manifests/
// and patches/ directories into retiring through held, no-follow directory
// handles (renameBetweenDirs), leaving symlinks and unrelated user files
// untouched.
func retireSnapshotDirs(out, retiring string, moved *[]string) error {
	outDir, err := OpenDir(out)
	if err != nil {
		return errors.Join(err, restore(out, retiring, *moved))
	}
	defer outDir.Close()
	retiringDir, err := OpenDir(retiring)
	if err != nil {
		return errors.Join(err, restore(out, retiring, *moved))
	}
	defer retiringDir.Close()

	needRootSync := false
	for _, sd := range snapshotDirs {
		sub, err := outDir.Sub(sd, false)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) || errors.Is(err, ErrUnsafeLayout) {
				continue
			}
			return errors.Join(err, restore(out, retiring, *moved))
		}
		names, err := sub.Names()
		if err != nil {
			_ = sub.Close()
			return errors.Join(err, restore(out, retiring, *moved))
		}
		var retSub *Sub
		for _, name := range names {
			fi, err := sub.root.Lstat(name)
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			if err != nil {
				_ = retSub.Close()
				_ = sub.Close()
				return errors.Join(err, restore(out, retiring, *moved))
			}
			if !isSnapshotOwned(sd, name, fi.Mode()) {
				continue
			}
			if retSub == nil {
				retSub, err = retiringDir.Sub(sd, true)
				if err != nil {
					_ = sub.Close()
					return errors.Join(err, restore(out, retiring, *moved))
				}
			}
			err = faults.At("install-retire") // tests: a refused rename or mid-retire swap
			if err == nil {
				err = sub.Held()
			}
			if err == nil {
				err = retSub.Held()
			}
			if err == nil {
				err = renameBetweenDirs(sub.root, retSub.root, name, name)
			}
			if err != nil {
				_ = retSub.Close()
				_ = sub.Close()
				return errors.Join(err, restore(out, retiring, *moved))
			}
			*moved = append(*moved, path.Join(sd, name))
		}
		touched := retSub != nil
		if touched {
			syncErr := errors.Join(retSub.Sync(), sub.Sync())
			closeErr := retSub.Close()
			if err := errors.Join(syncErr, closeErr); err != nil {
				_ = sub.Close()
				return err
			}
		}
		removedDir, err := sub.RemoveIfEmpty()
		err = errors.Join(err, sub.Close())
		if err != nil {
			return err
		}
		if removedDir || touched {
			needRootSync = true
		}
	}
	if needRootSync {
		if err := errors.Join(retiringDir.Sync(), outDir.Sync()); err != nil {
			return err
		}
	}
	return nil
}

// restore moves the entries a refused retirement moved (names, in order)
// back from retiring into out, the last first, and syncs both: out holds
// its dataset again, readable as before, and the replacement stays
// pending (InstallPending) for a later InstallNext. The commit records go
// back only once every other entry is back, data/ and the parts it names
// among them, and out is synced: a manifest restored beside a data/ that
// could not return, or whose return is not yet on disk, would advertise a
// dataset whose parts are missing. When CURRENT was retired too, CURRENT
// returns first and is synced before manifest.json returns: if CURRENT
// cannot be durably restored, manifest.json stays retired so out never
// silently falls back to a stale manifest without CURRENT. If any entry
// stays retired, so does the manifest, and the error says that out holds
// no dataset until a resume finishes the replacement. A refusal
// is a rename the platform declined (Windows: a reader holds a part open),
// not a crash; a crash part way through the restore leaves a partial
// retirement, as one during the retirement does, which InstallNext, run
// again, finishes forward.
func restore(out, retiring string, names []string) error {
	var err error
	var commit []string
	outSubs := map[string]*Sub{}
	retSubs := map[string]*Sub{}
	defer func() {
		for _, s := range retSubs {
			_ = s.Close()
		}
		for _, s := range outSubs {
			_ = s.Close()
		}
	}()
	outDir, openErr := OpenDir(out)
	if outDir != nil {
		defer outDir.Close()
	}
	retiringDir, retOpenErr := OpenDir(retiring)
	if retiringDir != nil {
		defer retiringDir.Close()
	}
	for _, n := range slices.Backward(names) {
		if slices.Contains(commitEntries, n) {
			commit = append(commit, n)
			continue
		}
		if sd, base, isSub := strings.Cut(n, "/"); isSub {
			if outDir == nil || retiringDir == nil {
				err = errors.Join(err, openErr, retOpenErr)
				continue
			}
			sub := outSubs[sd]
			if sub == nil {
				var subErr error
				sub, subErr = outDir.Sub(sd, true)
				if subErr != nil {
					err = errors.Join(err, subErr)
					continue
				}
				outSubs[sd] = sub
			}
			retSub := retSubs[sd]
			if retSub == nil {
				var retSubErr error
				retSub, retSubErr = retiringDir.Sub(sd, false)
				if retSubErr != nil {
					err = errors.Join(err, retSubErr)
					continue
				}
				retSubs[sd] = retSub
			}
			e := faults.At("install-restore") // tests: a refused rename
			if e == nil {
				e = sub.Held()
			}
			if e == nil {
				e = retSub.Held()
			}
			if e == nil {
				e = renameBetweenDirs(retSub.root, sub.root, base, base)
			}
			err = errors.Join(err, e)
			continue
		}
		e := faults.At("install-restore") // tests: a refused rename
		if e == nil {
			e = renameFile(filepath.Join(retiring, n), filepath.Join(out, n))
		}
		err = errors.Join(err, e)
	}
	if err == nil {
		for _, sub := range outSubs {
			err = errors.Join(err, sub.Sync())
		}
	}
	if err == nil {
		err = syncDir(out)
	}
	if err == nil && slices.Contains(commit, CurrentName) {
		e := faults.At("install-restore") // tests: a refused rename
		if e == nil {
			e = renameFile(filepath.Join(retiring, CurrentName), filepath.Join(out, CurrentName))
		}
		if e == nil {
			e = syncDir(out)
		}
		err = errors.Join(err, e)
	}
	if err == nil {
		for _, n := range commit {
			if n == CurrentName {
				continue
			}
			err = errors.Join(err, renameFile(filepath.Join(retiring, n), filepath.Join(out, n)))
		}
	}
	if err != nil {
		err = fmt.Errorf("the rollback is incomplete, so %w", noDataset(out, err))
	}
	syncs := []error{err, syncDir(out), syncDir(retiring)}
	for _, retSub := range retSubs {
		syncs = append(syncs, retSub.Sync())
	}
	return errors.Join(syncs...)
}

// noDataset is err, a failure that leaves out's dataset retired and the
// replacement not installed, saying so.
func noDataset(out string, err error) error {
	return fmt.Errorf("%s holds no dataset until swath resume %s finishes the replacement: %w", out, out, err)
}

// RemoveNext removes what an installed replacement left in NextDir(out),
// the replaced dataset among it, and the remains of a replacement that
// holds nothing to continue or install; a replacement Staged is kept.
func RemoveNext(out string) error {
	if Staged(out) {
		return nil
	}
	return os.RemoveAll(NextDir(out))
}

// LocateInside reports whether out (which must exist) lies below root, by
// walking out's physical ancestors and comparing directory identity with
// root. rel is out's '/'-separated path below root.
func LocateInside(root, out string) (rel string, inside bool, err error) {
	rootFi, err := longpath.Stat(root)
	if err != nil {
		return "", false, err
	}
	cur, err := filepath.EvalSymlinks(out)
	if err != nil {
		return "", false, err
	}
	return locateUp(rootFi, cur, func(_, name string, _ os.FileInfo) string { return name })
}

// LocateBelow is LocateInside for a root known by its identity alone
// (rootFi, a directory held open, whose path is never resolved). A
// relative out is walked up past the working directory, which may lie
// below the root; each name of rel is the one its directory stores
// (StoredAs), however out spells it.
func LocateBelow(rootFi os.FileInfo, out string) (rel string, inside bool, err error) {
	cur, err := filepath.EvalSymlinks(out)
	if err == nil && !filepath.IsAbs(cur) {
		var wd string
		if wd, err = os.Getwd(); err == nil {
			// Resolved first, so the join's lexical ".." climbs as an open does.
			if wd, err = filepath.EvalSymlinks(wd); err == nil {
				cur = filepath.Join(wd, cur)
			}
		}
	}
	if err != nil {
		return "", false, err
	}
	return locateUp(rootFi, cur, StoredAs)
}

// locateUp walks cur, a physical path, up to the directory rootFi; rel
// joins, from the root down, spelled(dir, name, fi) of each entry on the
// way, fi being the entry name reaches in dir (which ends in a separator).
func locateUp(rootFi os.FileInfo, cur string, spelled func(dir, name string, fi os.FileInfo) string) (rel string, inside bool, err error) {
	type step struct {
		dir, name string
		fi        os.FileInfo
	}
	var steps []step // out's names, from the last
	for {
		fi, err := os.Stat(cur)
		if err != nil {
			return "", false, err
		}
		if os.SameFile(fi, rootFi) {
			if len(steps) == 0 {
				return "", false, nil
			}
			parts := make([]string, 0, len(steps))
			for _, s := range slices.Backward(steps) {
				parts = append(parts, spelled(s.dir, s.name, s.fi))
			}
			return strings.Join(parts, "/"), true, nil
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", false, nil
		}
		dir := parent
		if !os.IsPathSeparator(dir[len(dir)-1]) {
			dir += string(filepath.Separator)
		}
		steps = append(steps, step{dir, filepath.Base(cur), fi})
		cur = parent
	}
}

// StoredAs is the spelling under which dir (as spelled, ending in a
// separator) holds the existing entry fi, which name reaches there: the
// name a listing emits for it. That is name itself, unless the directory
// reaches the entry through another spelling (it ignores case or Unicode
// normalization, as macOS's default APFS does) and holds no entry spelled
// name. The entry is then recovered by identity: the one entry of dir
// that is it, or of several (hard links), the one equal to name without
// case; with none or more than one, name is kept. An entry that is only
// equal without case is never taken.
func StoredAs(dir, name string, fi os.FileInfo) string {
	ents, err := os.ReadDir(dir)
	if err != nil || slices.ContainsFunc(ents, func(e os.DirEntry) bool { return e.Name() == name }) {
		return name
	}
	var same []string // dir's names for fi
	for _, e := range ents {
		if e.Type() != fi.Mode().Type() {
			continue
		}
		if efi, err := os.Lstat(dir + e.Name()); err == nil && os.SameFile(fi, efi) {
			same = append(same, e.Name())
		}
	}
	if len(same) > 1 {
		same = slices.DeleteFunc(same, func(n string) bool { return !strings.EqualFold(n, name) })
	}
	if len(same) != 1 {
		return name // no candidate, or two: neither is taken
	}
	return same[0]
}

// Cleanup removes a failed run's unpublished parts. Without a manifest
// nothing was published.
func Cleanup(out string) {
	_ = os.RemoveAll(filepath.Join(out, Workspace, PartsDir))
}

// importRun is the run of an import's parts in PartsDir.
const importRun = "import"

// ImportParts is the directory an import into out encodes its parts in: the
// mark of an import that runs or was interrupted there (InterruptedImport).
func ImportParts(out string) string { return filepath.Join(out, Workspace, PartsDir, importRun) }

// InterruptedImport reports whether out holds what an import left that was
// killed before it committed or cleaned up, or what one has made that still
// runs (journal.Locked tells).
func InterruptedImport(out string) bool {
	fi, err := os.Lstat(ImportParts(out))
	return err == nil && fi.IsDir() && !Committed(out)
}

// Discard is Cleanup of an import that failed in an out Prepare made ready for
// it: also the parts it moved into data/, the first moved, go, and data/ when
// nothing else is in it, so that out holds no run and can be written again.
// A dataset that was committed all the same is left.
func Discard(out string, moved int) {
	Cleanup(out)
	if Committed(out) {
		return
	}
	data := filepath.Join(out, DataDir)
	for i := range moved {
		_ = os.Remove(filepath.Join(data, PartName(i)))
	}
	_ = os.Remove(data)
}

// isUnder reports whether path is strictly below dir (cleaned absolute paths).
func isUnder(path, dir string) bool {
	rel, err := filepath.Rel(dir, path)
	return err == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// ancestorOrSelf reports whether target is root or an ancestor of root by
// identity, along the given and the symlink-resolved path.
func ancestorOrSelf(root string, target os.FileInfo) bool {
	chains := []string{root}
	if real, err := filepath.EvalSymlinks(root); err == nil && real != root {
		chains = append(chains, real)
	}
	for _, p := range chains {
		for cur := p; ; {
			if fi, err := os.Stat(cur); err == nil && os.SameFile(fi, target) {
				return true
			}
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			cur = parent
		}
	}
	return false
}

// insideRoot reports whether out (existing or not) lies below root, judged
// by the identity of its nearest existing ancestor-or-self.
func insideRoot(root, out string) (bool, error) {
	a := out
	for {
		if _, err := os.Lstat(a); err == nil {
			break
		}
		parent := filepath.Dir(a)
		if parent == a {
			return false, nil
		}
		a = parent
	}
	if a != out {
		rfi, err := longpath.Stat(root)
		if err != nil {
			return false, err
		}
		if afi, err := os.Stat(a); err == nil && os.SameFile(afi, rfi) {
			return true, nil
		}
	}
	_, inside, err := LocateInside(root, a)
	return inside, err
}

// replaceable refuses, with ErrNotDataset, an out that does not hold a
// previous output of this tool that a run of schemaID may replace: a current
// SeekParquet dataset of schemaID, the Java tool's (a schemaId manifest, or
// _SUCCESS beside data/), or an interrupted run's data/ and marks. A current
// dataset of another schema, or a manifest of any other format, the format 2
// of builds from 2026-11-05 to 2026-11-08 included, is refused whatever else
// the directory holds; so is a manifest that cannot be read, with its error.
func replaceable(out, schemaID string) error {
	b, err := os.ReadFile(filepath.Join(out, ManifestName))
	switch {
	case err == nil:
		var m struct {
			Format        *string `json:"format"`
			FormatVersion int64   `json:"format_version"`
			DraftRevision int64   `json:"draft_revision"`
			SchemaID      string  `json:"schema_id"`
			Legacy        string  `json:"schemaId"`
		}
		if json.Unmarshal(b, &m) == nil {
			switch {
			case m.Legacy != "":
				return nil // the Java tool's format 1
			case m.Format == nil:
			case *m.Format != seekparquet.Format || m.FormatVersion != seekparquet.FormatVersion || m.DraftRevision != seekparquet.DraftRevision:
				return ErrNotDataset
			case m.SchemaID != schemaID:
				return otherSchema{have: m.SchemaID, want: schemaID}
			default:
				return nil
			}
		}
	case !errors.Is(err, os.ErrNotExist):
		return err // of what dataset is not known
	}
	if InterruptedV03(out) {
		return nil
	}
	_, e1 := os.Stat(filepath.Join(out, legacySuccess))
	fi, e2 := os.Stat(filepath.Join(out, DataDir))
	if e1 == nil && e2 == nil && fi.IsDir() {
		return nil
	}
	if e2 != nil || !fi.IsDir() {
		return ErrNotDataset
	}
	// An interrupted run: data/ and this tool's own marks, no manifest yet:
	// a journaled one's .swath/journal, or an unjournaled one's (a local
	// listing; nothing to resume) output lock or outcome file.
	for _, mark := range []string{filepath.Join(JournalDir, "journal"), filepath.Join(Workspace, LockName), ErrorName} {
		if _, err := os.Stat(filepath.Join(out, mark)); err == nil {
			return nil
		}
	}
	return ErrNotDataset
}

// InterruptedV03 reports whether out holds an interrupted run of swath 0.3
// that has not committed: its .swath-state.json or .swath/checkpoint.sqlite.
// 0.3 wrote the state file atomically before its first part or _staging/
// segment, so a _staging/ or data/ without one of these is not its (and is
// no evidence of anything). A committed directory is a dataset, not this.
func InterruptedV03(out string) bool {
	if Committed(out) {
		return false
	}
	for _, mark := range []string{".swath-state.json", filepath.Join(Workspace, "checkpoint.sqlite")} {
		if fi, err := os.Lstat(filepath.Join(out, mark)); err == nil && fi.Mode().IsRegular() {
			return true
		}
	}
	return false
}

// Resumable reports whether out holds an interrupted journaled run.
func Resumable(out string) bool {
	_, e2 := os.Stat(filepath.Join(out, JournalDir, "journal"))
	return !Committed(out) && e2 == nil
}

// nonLock counts the entries of out other than a workspace that holds
// only the lock (a fresh run takes the lock before preparing).
func nonLock(out string, ents []os.DirEntry) int {
	n := 0
	for _, e := range ents {
		if e.Name() == Workspace {
			ws, err := os.ReadDir(filepath.Join(out, Workspace))
			if err == nil && len(ws) == 1 && ws[0].Name() == LockName {
				continue
			}
		}
		n++
	}
	return n
}
