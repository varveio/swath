// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source"
)

// Resume errors.
var (
	// ErrInterrupted: the output holds an interrupted run (a fresh run was
	// asked for).
	ErrInterrupted     = errors.New("it holds an interrupted run")
	ErrNothingToResume = errors.New("nothing to resume: no interrupted run in the output directory")
	ErrComplete        = errors.New("the run in the output directory is already complete")
	// ErrUnenforced: a journaled or resumed run where the output's
	// filesystem refuses a directory sync (dataset.CheckDirSync): after a
	// power loss the journal or a published part's name may be missing
	// although its record was acknowledged.
	ErrUnenforced = errors.New("journaled output needs directory syncs, which the output's filesystem refused, so a power loss could lose acknowledged parts; write the output on another filesystem")
	// ErrAmbiguousTail: the journal's last record reads as torn, so its
	// part was set aside (DIR/.swath/suspect), and the source no longer
	// reproduces that part. The record may have been acknowledged and
	// damaged since; relisting would replace output the run committed.
	ErrAmbiguousTail = errors.New("the journal's last record is damaged or torn and the source no longer reproduces its part")
)

// journal ties a run of a resumable source to its durable journal. A nil
// *runJournal (no output, or a source that cannot resume) and one without j
// (-no-journal) publish parts only at the end.
type runJournal struct {
	out   string
	lock  *journal.Lock    // held from before Prepare until the run is over
	j     *journal.Journal // nil with -no-journal
	state *journal.State   // the recovered journal on resume
	src   source.Resumable
	// suspect is the part of a record that read as torn, kept until the
	// resume reproduces it byte for byte (nil when there is none).
	suspect *suspect
	// acked counts this invocation's parts the journal acknowledged (the
	// append returned): durable whether or not the rename followed.
	acked struct {
		parts, bytes, rows atomic.Int64
	}
	// unread are the places the run could not read, every attempt's.
	unread unreadPlaces
	// root is the locked output directory, opened once its identity was
	// verified: part files are created and renamed relative to it, never
	// by a pathname that may name another directory by then.
	root *os.Root
	// cache is the attempt's durable spill (a journal with spill
	// on; nil otherwise), owned here and closed after the router; off is
	// why it is off when it could not be set up.
	cache *order.Cache
	off   string
	// remote is a remote dataset's run (nil for a local dataset): its
	// parts are uploaded, claimed by receipt and recorded by object name.
	remote *remoteState
	// discarded: the run removed its own files (discardUnanswered), and
	// leaves no outcome in the output.
	discarded bool
}

// rooted opens jr.root (once, before the router starts) and checks the
// identity after: the root is then the directory the lock is on.
func (jr *runJournal) rooted() (*os.Root, error) {
	if jr.root != nil {
		return jr.root, nil
	}
	r, err := os.OpenRoot(jr.out)
	if err != nil {
		return nil, err
	}
	if err := jr.lock.Verify(); err != nil {
		r.Close()
		return nil, err
	}
	jr.root = r
	return r, nil
}

// rel is path relative to the output (a path the run made under jr.out).
func (jr *runJournal) rel(path string) string {
	r, err := filepath.Rel(jr.out, path)
	if err != nil {
		return path
	}
	return r
}

// rename renames within the locked output directory.
func (jr *runJournal) rename(old, new string) error {
	if jr.root == nil {
		return os.Rename(old, new)
	}
	return jr.root.Rename(jr.rel(old), jr.rel(new))
}

// suspect is a temporary part set aside by recovery because its record
// read as torn: an append that never completed reads the same as an
// acknowledged record truncated or zeroed since, when the part was not yet
// renamed. Nothing on disk tells them apart, so the resume must reproduce
// the part exactly before it records the ordinal again; any difference
// (or no part at that ordinal) refuses with the part kept.
type suspect struct {
	ordinal int
	path    string
	rel     string           // path relative to the output root
	info    dataset.PartInfo // bytes and SHA-256 only
	// footer is the claimed part's footer (zero if unreadable): the resume
	// cuts the reproduced part at its row count (parquetout.Options.Cut),
	// since its first cut may have been the part interval's, which a
	// resume's timing does not repeat, and writes it with its columns and
	// created_by, since the build that resumes may write an optional
	// column the claimed part lacks, or name itself differently.
	footer seekparquet.Footer
}

// openJournal takes ownership of the output and prepares it: a fresh
// journaled run (Prepare, then a new journal), a resume (identity check,
// recovery of the published parts), or no journal at all. Every output is
// owned through its lock, journaled or not; refusals that need no lock
// (an output that may not be used, nothing to resume) come first, so a
// refused output is left as it was.
func openJournal(ctx context.Context, cfg Config, src registry.Source, id journal.Identity) (*runJournal, error) {
	if cfg.Output.Dir == "" {
		if cfg.Output.Resume {
			return nil, errors.New("resume needs an output directory")
		}
		return nil, nil
	}
	rs, resumable := src.(source.Resumable)
	if c, ok := src.(source.Capable); !ok || !c.Capabilities().Resume {
		resumable = false
	}
	path := src.Locator().Path
	if cfg.Output.Resume || (resumable && !cfg.Output.NoJournal) {
		if err := dataset.CheckDirSync(cfg.Output.Dir); err != nil {
			return nil, fmt.Errorf("%w (%w)", ErrUnenforced, err)
		}
	}
	switch {
	case cfg.Output.Resume && !resumable:
		return nil, fmt.Errorf("resume: a %s source cannot resume", src.Locator().Kind)
	case cfg.Output.Resume && dataset.Committed(cfg.Output.Dir) && !(cfg.remote != nil && dataset.Unfinalized(cfg.Output.Dir)):
		return nil, ErrComplete
	case cfg.Output.Resume && dataset.InterruptedV03(cfg.Output.Dir):
		return nil, dataset.ErrPriorRelease
	case cfg.Output.Resume:
		// An unfinished run has a journal file (a workspace alone, empty
		// or holding only the lock, is nothing to resume, and is left as
		// it is: no lock is created).
		if !dataset.Resumable(cfg.Output.Dir) && !(cfg.remote != nil && dataset.Unfinalized(cfg.Output.Dir)) {
			return nil, ErrNothingToResume
		}
	default:
		if into := cfg.Output.into; into != "" {
			// The dataset a replacement replaces is one it may replace.
			if _, err := dataset.Usable(into, path, id.SchemaID, true); err != nil {
				return nil, err
			}
		}
		if _, err := dataset.Usable(cfg.Output.Dir, path, id.SchemaID, cfg.Output.Replace); err != nil {
			return nil, prepareError(cfg.Output.Dir, err)
		}
		if cfg.remote != nil {
			if err := cfg.remote.checkFresh(ctx); err != nil {
				return nil, err
			}
		}
	}
	if !journal.LockEnforced && cfg.Warn != nil {
		cfg.Warn(source.WarnLockUnenforced, "the output lock is not enforced on this platform: nothing stops a second run from writing the same output directory")
	}
	// Ownership first: nothing in the output is read, removed or renamed
	// before this process holds its lock.
	lock, err := journal.TakeLock(cfg.Output.Dir)
	if err != nil {
		return nil, err
	}
	// The progress file (and the outcome a stop writes through it) is the
	// run's to write once it owns the output: a resume's from now (its
	// recovery reports progress), a fresh run's once the output is
	// prepared (openLocked), since Prepare checks under the lock that the
	// output is empty, and a progress write before that check would refuse
	// the run its own output. A refusal is owned too, for its settlement.
	if cfg.Output.Resume {
		cfg.Progress.own(lock)
	}
	var jr *runJournal
	if resumable {
		jr, err = openLocked(ctx, cfg, path, id, lock)
	} else if err = lock.Verify(); err != nil {
	} else if err = prepareOutput(cfg, path, id, lock); err != nil {
		err = prepareError(cfg.Output.Dir, err)
	} else {
		jr = &runJournal{out: cfg.Output.Dir, lock: lock}
	}
	cfg.Progress.own(lock)
	if err == nil && cfg.remote != nil {
		if err = jr.attachRemote(cfg, cfg.remote); err != nil {
			jr.cache.Close()
			if jr.j != nil {
				jr.j.Close()
			}
			if jr.root != nil {
				jr.root.Close()
			}
		}
	}
	if err != nil {
		// Still owned: the caller settles the failure, then releases.
		return &runJournal{out: cfg.Output.Dir, lock: lock}, err
	}
	jr.src = rs
	return jr, nil
}

// settleUnowned settles a run that failed before it owned its output, when
// the invocation meant to continue or replace an unfinished run there:
// that run's earlier outcome must not stand as the current one
// (SettleUnfinished, writing through cfg.Settle). seen is the run's
// journal.Witness when the invocation began ("" when there was no
// unfinished run). It returns why it did not settle ("" when it did, or
// when there is no output or no settlement to make).
func settleUnowned(cfg Config, seen string, rep Report, err error) string {
	if cfg.Settle == nil || cfg.Output.Dir == "" {
		return ""
	}
	return SettleUnfinished(cfg.Output.Dir, seen, func() error {
		cfg.Settle(rep, err)
		return nil
	})
}

// SettleUnfinished is the one early settlement, for the listing and the
// command alike: an invocation that stopped before it owned dir records
// its outcome (write) over the unfinished run it saw there (seen, that
// run's journal.Witness), so that run's earlier outcome never stands as
// the current one. It takes the output lock first and writes only if,
// under it, the dataset is still uncommitted, the witness unchanged and the
// lock's path still the directory; a committed dataset, a directory
// without a run (nothing is created there, not even the lock), an output
// another process owns, and a run another process completed, replaced or
// continued since are left as they are. It returns why it did not record
// the outcome, never empty then; "" when write ran and succeeded.
func SettleUnfinished(dir, seen string, write func() error) (unrecorded string) {
	switch {
	case dir == "":
		return UnrecordedNoOutput
	case dataset.Committed(dir):
		return unrecordedComplete
	case seen == "":
		return unrecordedNoRun
	}
	if err := faults.At("settle-lock"); err != nil {
		return err.Error()
	}
	lock, err := journal.TakeLock(dir)
	if err != nil {
		return err.Error()
	}
	defer lock.Release()
	if dataset.Committed(dir) || journal.Witness(dir) != seen {
		return UnrecordedChanged
	}
	if err := lock.Verify(); err != nil {
		return err.Error()
	}
	if err := write(); err != nil {
		return err.Error()
	}
	return ""
}

// Reasons an invocation's outcome is not in the output's outcome file
// (Outcome.Unrecorded) when no settlement was attempted.
const (
	// UnrecordedChanged: the run this invocation saw was completed,
	// replaced or continued by another process before it held the lock.
	UnrecordedChanged  = "another process completed or replaced the run before this one held the lock"
	unrecordedComplete = "the dataset in the output is committed"
	unrecordedNoRun    = "the output holds no unfinished run this invocation continues or replaces"
	unrecordedLocked   = "another process owns the output"
	// UnrecordedComplete, UnrecordedNoRun and UnrecordedNoOutput, for the
	// command's own refusals before a run.
	UnrecordedComplete = unrecordedComplete
	UnrecordedNoRun    = unrecordedNoRun
	UnrecordedNoOutput = "the invocation has no output directory"
	// UnrecordedDiscarded: the source did not answer the run, and it removed
	// its own files (runJournal.discardUnanswered).
	UnrecordedDiscarded = "the source did not answer the run, which removed its files: the output holds no run"
	unrecordedRefused   = "refused before owning the output, which is left as it was"
)

// unowned is why an invocation whose output could not be opened (err, from
// openJournal; jr nil when the lock was never taken) did not settle.
func unowned(jr *runJournal, err error) string {
	switch {
	case errors.Is(err, ErrComplete):
		return unrecordedComplete
	case errors.Is(err, ErrNothingToResume):
		return unrecordedNoRun
	case errors.Is(err, journal.ErrLocked):
		return unrecordedLocked
	case jr == nil:
		return unrecordedRefused
	}
	return ""
}

// prepareError names an interrupted run when the output refused is one.
func prepareError(out string, err error) error {
	if errors.Is(err, dataset.ErrNotEmpty) && dataset.Resumable(out) {
		err = fmt.Errorf("%w: %w", err, ErrInterrupted)
	}
	return err
}

// openLocked does openJournal's work with the lock held.
func openLocked(ctx context.Context, cfg Config, path string, id journal.Identity, lock *journal.Lock) (*runJournal, error) {
	if err := lock.Verify(); err != nil {
		return nil, err
	}
	if !cfg.Output.Resume {
		if err := prepareOutput(cfg, path, id, lock); err != nil {
			return nil, prepareError(cfg.Output.Dir, err)
		}
		cfg.Progress.own(lock) // prepared: before the journal, whose creation a stop may interrupt
		if cfg.Output.NoJournal {
			return &runJournal{out: cfg.Output.Dir, lock: lock}, nil
		}
		j, err := journal.Create(cfg.Output.Dir, id, cfg.Argv)
		if err != nil {
			return nil, err
		}
		jr := &runJournal{out: cfg.Output.Dir, lock: lock, j: j}
		if !cfg.Limits.Spill.Off {
			r, err := jr.rooted()
			if err == nil {
				jr.cache, err = order.CreateDurable(r, lock.Verify, j.RunUUID(), id.Hash(), id.SchemaID)
			}
			if err := jr.durableOff(cfg, err); err != nil {
				jr.j.Close()
				return nil, err
			}
		}
		return jr, nil
	}
	if cfg.remote == nil && dataset.Committed(cfg.Output.Dir) {
		return nil, ErrComplete
	}
	// Recovery reads the journal and acts through the output root, opened
	// and then checked to be the directory the lock is on (as
	// runJournal.rooted); the run keeps it. The workspace's layout is
	// checked before the journal is read.
	r, err := os.OpenRoot(cfg.Output.Dir)
	if err != nil {
		return nil, fmt.Errorf("resume: %w", err)
	}
	if err := lock.Verify(); err != nil {
		r.Close()
		return nil, err
	}
	if cfg.remote != nil {
		// A run that reached its commit: the destination says whether the
		// commit happened; a commit made (now, or by an earlier attempt)
		// has its aftermath finished, and the run is complete.
		err := dataset.CheckRemoteLayout(r)
		if err == nil {
			err = cfg.remote.preflight(ctx, r)
		}
		var marker *dataset.RemoteCommitRecord
		if err == nil {
			marker, err = dataset.ReadCommitMarker(r)
		}
		if err == nil && marker != nil {
			err = cfg.remote.finalizeCommitted(ctx, cfg, r)
		}
		if err != nil {
			r.Close()
			return nil, err
		}
	}
	jr, err := recoverLocked(ctx, cfg, r, id, lock)
	if err != nil || jr == nil {
		r.Close()
	}
	if jr == nil && err == nil {
		// A journal file whose header never became durable: the run
		// published nothing, so it starts over (its layout checked by
		// checkWorkspace before preparation removes anything).
		fresh := cfg
		fresh.Output.Resume, fresh.Output.Replace = false, true
		return openLocked(ctx, fresh, path, id, lock)
	}
	return jr, err
}

// recoverLocked is a resume's recovery through r: nil, nil when the
// journal's header never became durable (the run starts over).
func recoverLocked(ctx context.Context, cfg Config, r *os.Root, id journal.Identity, lock *journal.Lock) (*runJournal, error) {
	if err := checkWorkspace(r); err != nil {
		return nil, err
	}
	st, err := journal.ReadIn(r)
	if errors.Is(err, journal.ErrNoJournal) {
		if !dataset.Resumable(cfg.Output.Dir) {
			return nil, ErrNothingToResume
		}
		if cfg.remote != nil {
			// A remote run's parts are in the bucket, not here: what proves
			// its header was durable is its remote state (names allocated,
			// receipts, a candidate), written only after the header. A
			// damaged header then is corruption, never a fresh start that
			// would discard acknowledged parts.
			if ev, err := dataset.Evidence(r); err != nil || ev {
				return nil, fmt.Errorf("%w: the journal's header is damaged but the work directory holds a remote run's state (%v)", journal.ErrCorrupt, err)
			}
		}
		// The restart's preparation removes the workspace's entries: the
		// suspect and temporary parts in it are regular files first.
		for _, d := range []string{suspectRel, partsRel} {
			if err := checkEntries(r, d); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := st.Resumable(); err != nil {
		return nil, err
	}
	if err := journal.Check(st.Header.Identity, id); err != nil {
		return nil, err
	}
	var sus *suspect
	if cfg.remote != nil {
		sus, err = recoverRemote(verifier{ctx, cfg.Progress}, cfg.remote, r, st, lock)
	} else {
		sus, err = recoverParts(verifier{ctx, cfg.Progress}, r, cfg.Output.Dir, st, lock)
	}
	if err != nil {
		return nil, err
	}
	j, err := journal.ReopenIn(r, st)
	if err != nil {
		return nil, err
	}
	jr := &runJournal{out: cfg.Output.Dir, lock: lock, j: j, state: st, suspect: sus, root: r}
	jr.unread.resume(st.Records)
	switch {
	case cfg.Limits.Spill.Off:
	default:
		// The durable spill's recovery, after the parts': K is theirs.
		jr.cache, err = order.RecoverDurable(r, lock.Verify, j.RunUUID(), id.Hash(), id.SchemaID, jr.after())
		if err := jr.durableOff(cfg, err); err != nil {
			j.Close()
			return nil, err
		}
	}
	return jr, nil
}

// durableOff settles a durable spill set-up error: one that leaves the run
// able to go on (order.ErrDurableUnavailable) turns durable spill off with
// a warning; any other (the output replaced, an unsafe layout) is the
// run's.
func (jr *runJournal) durableOff(cfg Config, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, order.ErrDurableUnavailable):
		jr.cache, jr.off = nil, err.Error()
		if cfg.Warn != nil {
			cfg.Warn(source.WarnDurableSpillOff, "durable spill is off for this run (spill files are relisted after a crash): "+err.Error())
		}
		return nil
	}
	return err
}

// ErrUnsafeLayout is dataset.ErrUnsafeLayout: recovery checks every path
// it acts on without following links before it changes anything, and
// refuses an output whose layout swath did not make (exit 1, class fatal,
// not resumable); the operator inspects it, or starts over with
// --overwrite. The refusal is a *LayoutError.
var ErrUnsafeLayout = dataset.ErrUnsafeLayout

// LayoutError is dataset.LayoutError.
type LayoutError = dataset.LayoutError

// need is dataset.NeedIn with its other errors marked as the resume's.
func need(r *os.Root, rel string, dir, optional bool) (fs.FileInfo, error) {
	fi, err := dataset.NeedIn(r, rel, dir, optional)
	if err != nil && !errors.Is(err, ErrUnsafeLayout) {
		err = fmt.Errorf("resume: %w", err)
	}
	return fi, err
}

// openPart opens part file rel through r for reading
// (dataset.OpenRegularIn: a regular file by lstat, and the descriptor that
// inode; this does not prove the path's components stayed the same).
func openPart(r *os.Root, rel string) (*os.File, error) {
	f, err := dataset.OpenRegularIn(r, rel, os.O_RDONLY)
	if err != nil && !errors.Is(err, ErrUnsafeLayout) {
		err = fmt.Errorf("resume: %w", err)
	}
	return f, err
}

// Paths recovery acts on, relative to the output root.
var (
	partsRel   = filepath.Join(dataset.Workspace, dataset.PartsDir)
	suspectRel = filepath.Join(dataset.Workspace, dataset.SuspectDir)
)

func partRel(i int) string  { return filepath.Join(dataset.DataDir, dataset.PartName(i)) }
func claimRel(i int) string { return filepath.Join(partsRel, dataset.PartName(i)+dataset.ClaimSuffix) }

// checkWorkspace is a resume's first check, before the journal is read
// (and before a run whose journal header never became durable is prepared
// again, which removes the workspace's entries): the workspace, data/ and
// the parts and suspect directories are directories where they exist, and
// the journal a regular file, all by lstat (a link is refused whatever it
// names; the lock, the workspace and the lock file were checked by
// journal.TakeLock, with the journal).
func checkWorkspace(r *os.Root) error {
	for _, d := range []struct {
		rel      string
		optional bool
	}{{dataset.Workspace, false}, {dataset.DataDir, true}, {partsRel, true}, {suspectRel, true}} {
		if _, err := need(r, d.rel, true, d.optional); err != nil {
			return err
		}
	}
	_, err := need(r, filepath.Join(journal.Dir, journal.Name), false, true)
	return err
}

// checkLayout is recovery's first step, before anything is renamed or
// removed: every directory it acts in is a directory, and every part it may
// keep, rename, set aside or remove from the suspect directory is a
// regular file, by lstat (a link is refused
// whatever it names). This closes the case of a link already in place when
// the resume starts (an interrupted output whose data/ was replaced by a
// link to an unrelated directory, whose files cleanup would otherwise
// remove). It does not close a replacement between this check and a later
// action; recovery then acts through r, the output root, so a link that
// leaves the output is refused by the root, and a link inside it is the
// check/action window durability.md documents, with the operations that
// remain by pathname.
func checkLayout(r *os.Root, st *journal.State) error {
	if _, err := need(r, dataset.DataDir, true, false); err != nil {
		return err
	}
	n := len(st.Records)
	for i := range n {
		fi, err := need(r, partRel(i), false, true)
		if err != nil {
			return err
		}
		if fi == nil && i == n-1 {
			if _, err := need(r, claimRel(i), false, true); err != nil {
				return err
			}
		}
	}
	if _, err := need(r, claimRel(n), false, true); err != nil {
		return err
	}
	// Every entry of the suspect directory: the current suspect is read and
	// kept, the others removed (keepSuspect), after parts were published
	// and data/ cleaned, so each must be a regular file now.
	return checkEntries(r, suspectRel)
}

// checkEntries requires every entry of directory rel (absent is nil) to be
// a regular file, by lstat.
func checkEntries(r *os.Root, rel string) error {
	d, err := r.Open(rel)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("resume: %w", err)
	}
	ents, err := d.ReadDir(-1)
	d.Close()
	if err != nil {
		return fmt.Errorf("resume: %w", err)
	}
	for _, e := range ents {
		if _, err := need(r, filepath.Join(rel, e.Name()), false, false); err != nil {
			return err
		}
	}
	return nil
}

// recoverParts makes data/ hold exactly the journaled parts: a part whose
// record is durable but whose rename did not happen is renamed now (its
// temporary file was synced before the record); every other file in data/
// (unrecorded temporary parts) is removed. The temporary part of a record
// that read as torn is set aside as the suspect, returned. r is the output
// root (out, opened after the lock was verified): recovery reads, renames
// and removes only through it, after checkLayout.
func recoverParts(v verifier, r *os.Root, out string, st *journal.State, lock *journal.Lock) (*suspect, error) {
	if err := checkLayout(r, st); err != nil {
		return nil, err
	}
	if err := checkParts(v, r, out, st, lock); err != nil {
		return nil, err
	}
	if err := lock.Verify(); err != nil {
		return nil, err
	}
	sus, err := keepSuspect(v, r, out, st)
	if err != nil {
		return nil, err
	}
	if err := lock.Verify(); err != nil {
		return nil, err
	}
	// Unrecorded parts: the resume writes them again.
	if err := r.RemoveAll(partsRel); err != nil {
		return nil, fmt.Errorf("resume: %w", err)
	}
	if err := r.MkdirAll(partsRel, 0o755); err != nil {
		return nil, fmt.Errorf("resume: %w", err)
	}
	return sus, dataset.SyncDirIn(r, dataset.Workspace)
}

// keepSuspect sets aside the claimed part of the ordinal after the last
// record (moved into the suspect directory before the temporary parts are
// removed), and returns the suspect a resume must reproduce: that one, or
// one an earlier resume set aside and has not reproduced yet. A claimed
// part is set aside whether or not the journal ends in a torn tail: a
// record acknowledged and then lost whole (the journal cut at the frame
// boundary before it) leaves a clean end, the same as an append that never
// began. Parts not claimed were never named by a record and are removed
// with the rest. A suspect whose ordinal was recorded since was reproduced
// (the record follows the check) and is removed. Suspects are compared by
// ordinal (dataset.PartOrdinal), never by name: part-99999 precedes
// part-100000; a name of another shape is corruption.
func keepSuspect(v verifier, r *os.Root, out string, st *journal.State) (*suspect, error) {
	dir := filepath.Join(out, suspectRel)
	n := len(st.Records)
	final := n > 0 && st.Records[n-1].Final
	name := dataset.PartName(n)
	_, held := r.Lstat(filepath.Join(suspectRel, name))
	if tmp := claimRel(n); !final && held != nil {
		// A suspect an earlier resume set aside stays: a later temporary
		// part at its ordinal was never compared with it (it crashed
		// before its record) and must not replace it.
		if _, err := r.Lstat(tmp); err == nil {
			if err := r.MkdirAll(suspectRel, 0o755); err != nil {
				return nil, fmt.Errorf("resume: %w", err)
			}
			if err := r.Rename(tmp, filepath.Join(suspectRel, name)); err != nil {
				return nil, fmt.Errorf("resume: %w", err)
			}
			if err := dataset.SyncDirIn(r, suspectRel); err != nil {
				return nil, fmt.Errorf("resume: %w", err)
			}
			if err := dataset.SyncDirIn(r, dataset.Workspace); err != nil {
				return nil, fmt.Errorf("resume: %w", err)
			}
		}
	}
	d, err := r.Open(suspectRel)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("resume: %w", err)
	}
	ents, err := d.ReadDir(-1)
	d.Close()
	if err != nil {
		return nil, fmt.Errorf("resume: %w", err)
	}
	var sus *suspect
	for _, e := range ents {
		rel := filepath.Join(suspectRel, e.Name())
		i, ok := dataset.PartOrdinal(e.Name())
		switch {
		case ok && i < n: // recorded since: reproduced
			if _, err := need(r, rel, false, false); err != nil {
				return nil, err
			}
			if err := r.Remove(rel); err != nil {
				return nil, fmt.Errorf("resume: %w", err)
			}
		case ok && i == n && !final:
			if sus, err = measureSuspect(v, r, out, rel, n); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("%w: %s holds %s but the journal holds %d records", journal.ErrCorrupt, dir, e.Name(), n)
		}
	}
	return sus, nil
}

// measureSuspect reads the suspect part rel (ordinal n) through r.
func measureSuspect(v verifier, r *os.Root, out, rel string, n int) (*suspect, error) {
	path := filepath.Join(out, rel)
	f, err := openPart(r, rel)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := v.measureFile(f, path)
	if err != nil {
		return nil, fmt.Errorf("resume: suspect part: %w", err)
	}
	footer, _ := seekparquet.InspectFooter(f, info.Bytes) // unreadable: no boundary, the comparison refuses
	return &suspect{ordinal: n, path: path, rel: rel, info: info, footer: footer}, nil
}

// checkParts is recoverParts up to the removal of the temporary parts.
func checkParts(v verifier, r *os.Root, out string, st *journal.State, lock *journal.Lock) error {
	data := filepath.Join(out, dataset.DataDir)
	// Refuse ambiguous damage before deleting anything: a part published
	// under its final name beyond the recorded ones means an acknowledged
	// record was lost (a damaged frame length, or bit rot in the last
	// frame), not a torn append, which is never followed by a rename.
	for i := len(st.Records); ; i++ {
		if _, err := r.Lstat(partRel(i)); err != nil {
			break
		}
		return fmt.Errorf("%w: part %d is published but the journal holds only %d records (%d damaged bytes); refusing to recover",
			journal.ErrCorrupt, i, len(st.Records), st.TornBytes)
	}
	// The accepted frames are acted on below (a part is renamed because of
	// its record), so they must be durable first: a whole frame that
	// survived a crash may never have been synced.
	if err := journal.SyncIn(r); err != nil {
		return fmt.Errorf("resume: %w", err)
	}
	keep := map[string]bool{}
	for i, rec := range st.Records {
		final := partRel(i)
		keep[dataset.PartName(i)] = true
		rel := final
		if _, err := r.Lstat(final); err != nil {
			rel = claimRel(i)
			if _, err := r.Lstat(rel); err != nil || i != len(st.Records)-1 {
				return fmt.Errorf("resume: part %d is journaled but missing from %s", i, data)
			}
		}
		// Trust no retained part by existence: its size and digest must be
		// the journal's before the frontier moves past it.
		if err := v.verifyPartIn(r, out, rel, rec.Part); err != nil {
			return fmt.Errorf("resume: part %d: %w", i, err)
		}
		if rel != final {
			if err := lock.Verify(); err != nil {
				return err
			}
			if _, err := dataset.PublishPartIn(r, out, i, dataset.Part{Path: filepath.Join(out, rel), PartInfo: rec.Part}); err != nil {
				return fmt.Errorf("resume: %w", err)
			}
		}
	}
	d, err := r.Open(dataset.DataDir)
	if err != nil {
		return fmt.Errorf("resume: %w", err)
	}
	ents, err := d.ReadDir(-1)
	d.Close()
	if err != nil {
		return fmt.Errorf("resume: %w", err)
	}
	if err := lock.Verify(); err != nil {
		return err
	}
	for _, e := range ents {
		// Removed through the root: an entry that is a link is removed
		// itself, never what it names.
		if !keep[e.Name()] {
			if err := r.Remove(filepath.Join(dataset.DataDir, e.Name())); err != nil {
				return fmt.Errorf("resume: %w", err)
			}
		}
	}
	// Every recorded part's final name, found or made, must be durable
	// before the temporary copies, the fallback, are removed.
	if err := dataset.SyncDirIn(r, dataset.DataDir); err != nil {
		return fmt.Errorf("resume: %w", err)
	}
	return faults.At("recovered")
}

// ErrPartAltered reports a retained part that does not match its record.
var ErrPartAltered = errors.New("retained part does not match its journal record")

// verifyPartIn checks retained part rel (under r, the root of out) against
// its record.
func (v verifier) verifyPartIn(r *os.Root, out, rel string, want dataset.PartInfo) error {
	path := filepath.Join(out, rel)
	f, err := openPart(r, rel)
	if err != nil {
		return err
	}
	defer f.Close()
	got, err := v.measureFile(f, path)
	if err != nil {
		return err
	}
	if got.Bytes != want.Bytes || got.SHA256 != want.SHA256 {
		return fmt.Errorf("%w: %s is %d bytes, sha256 %s; the journal says %d bytes, sha256 %s", ErrPartAltered, path, got.Bytes, got.SHA256, want.Bytes, want.SHA256)
	}
	return nil
}

// measure is a file's size and SHA-256 (hex), as a PartInfo records them.
func measure(path string) (dataset.PartInfo, error) {
	return verifier{ctx: context.Background()}.measure(path)
}

// verifier reads retained parts for recovery: it stops when ctx is done
// (a signal, --max-duration) and reports the bytes read as progress, so a
// long verification of a large dataset is neither unstoppable nor taken
// for a stall.
type verifier struct {
	ctx context.Context
	pr  *Progress
}

// verifyChunk is the read size between cancellation checks and progress.
const verifyChunk = 4 << 20

func (v verifier) measure(path string) (dataset.PartInfo, error) {
	f, err := os.Open(path)
	if err != nil {
		return dataset.PartInfo{}, err
	}
	defer f.Close()
	return v.measureFile(f, path)
}

// measureFile is measure of the open file f (path names it in errors).
func (v verifier) measureFile(f *os.File, path string) (dataset.PartInfo, error) {
	h := sha256.New()
	buf := make([]byte, verifyChunk)
	var n int64
	for {
		if err := v.ctx.Err(); err != nil {
			return dataset.PartInfo{}, fmt.Errorf("resume: verifying %s: %w", path, context.Cause(v.ctx))
		}
		k, err := f.Read(buf)
		h.Write(buf[:k])
		n += int64(k)
		if v.pr != nil {
			v.pr.verified.Add(int64(k))
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return dataset.PartInfo{}, err
		}
	}
	return dataset.PartInfo{Bytes: n, SHA256: hex.EncodeToString(h.Sum(nil))}, nil
}

func (jr *runJournal) last() *journal.Record {
	if jr == nil || jr.state == nil {
		return nil
	}
	return jr.state.Last()
}

// complete reports that the final part is durable: the listing finished
// and a resume only has to publish.
func (jr *runJournal) complete() bool {
	last := jr.last()
	return last != nil && last.Final
}

// listingStarted is when the listing began: the journal's creation for a
// resumed run, else now.
func (jr *runJournal) listingStarted(now time.Time) time.Time {
	if jr != nil && jr.state != nil {
		return jr.state.Header.Created.Time
	}
	return now
}

func (jr *runJournal) resumedParts() int {
	if jr == nil || jr.state == nil {
		return 0
	}
	return len(jr.state.Records)
}

func (jr *runJournal) resumedRows() int64 {
	if last := jr.last(); last != nil {
		return last.RowsTotal
	}
	return 0
}

// routerOptions makes the router publish each part as it closes (record,
// then rename) and continue after the recovered parts.
func (jr *runJournal) routerOptions(o *parquetout.Options) {
	if jr == nil || jr.j == nil {
		return
	}
	if last := jr.last(); last != nil {
		parts := make([]dataset.Part, len(jr.state.Records))
		for i, rec := range jr.state.Records {
			parts[i] = dataset.Part{Path: filepath.Join(jr.out, dataset.DataDir, dataset.PartName(i)), PartInfo: rec.Part, ObjectBytes: rec.ObjectBytes}
			if jr.remote != nil {
				parts[i].Path, parts[i].Identity = rec.Object, rec.Identity
			}
		}
		o.Resume = &parquetout.Resume{Parts: parts, Limit: last.Limit, Rows: last.RowsTotal}
	}
	o.Publish = jr.publish
	if sus := jr.suspect; sus != nil && sus.footer.Rows > 0 {
		o.Cut = &parquetout.Cut{Ordinal: sus.ordinal, Rows: sus.footer.Rows, Columns: sus.footer.Columns, CreatedBy: sus.footer.CreatedBy}
	}
}

// verifyOption makes the router check the output's identity before it
// creates each part file. The output root is opened here, before any
// encoder runs (they share it); a failure is the run's setup error.
func (jr *runJournal) verifyOption(o *parquetout.Options) error {
	if jr == nil || jr.lock == nil {
		return nil
	}
	r, err := jr.rooted()
	if err != nil {
		return err
	}
	o.Verify = jr.lock.Verify
	o.Open = func(path string) (*os.File, error) {
		return r.OpenFile(jr.rel(path), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	}
	return nil
}

// publish is commit-before-emit at part granularity: the record (the part
// and the writer state) is synced before the part is renamed into the
// dataset. The router calls it for one part at a time, in ordinal order: it
// is the one ordered committer.
func (jr *runJournal) publish(ordinal int, p dataset.Part, limit, rows int64, final bool) (dataset.Part, error) {
	if jr.remote != nil {
		return jr.publishRemote(ordinal, p, limit, rows, final)
	}
	if err := faults.At("part-closed"); err != nil {
		return p, err
	}
	sus := jr.suspect
	if sus != nil && ordinal == sus.ordinal && (p.Bytes != sus.info.Bytes || p.SHA256 != sus.info.SHA256) {
		return p, fmt.Errorf("%w: part %d is %d bytes, sha256 %s now; the part set aside (%s) is %d bytes, sha256 %s",
			ErrAmbiguousTail, ordinal, p.Bytes, p.SHA256, sus.path, sus.info.Bytes, sus.info.SHA256)
	}
	// The claim: from here until the rename into data/, this part may be
	// named by an acknowledged record, and recovery keeps it (keepSuspect).
	// Its name must be durable before the record names it.
	claim := dataset.ClaimPath(jr.out, ordinal)
	if err := jr.verify(); err != nil {
		return p, err
	}
	if err := jr.rename(p.Path, claim); err != nil {
		return p, fmt.Errorf("claim part %d: %w", ordinal, err)
	}
	p.Path = claim
	if err := dataset.SyncDir(filepath.Dir(claim)); err != nil {
		return p, fmt.Errorf("claim part %d: %w", ordinal, err)
	}
	unread, more := jr.unread.record(string(p.MaxKey), final)
	if err := jr.j.Append(journal.Record{Part: p.PartInfo, Ordinal: ordinal, Limit: limit, RowsTotal: rows, Final: final, Unread: unread, UnreadMore: more, ObjectBytes: p.ObjectBytes}); err != nil {
		return p, err
	}
	jr.acked.parts.Add(1)
	jr.acked.bytes.Add(p.Bytes)
	jr.acked.rows.Store(rows)
	// K moved: drained certificates it covers are retired (queued, never a
	// wait on the flusher).
	jr.cache.SetK(string(p.MaxKey))
	if sus != nil && ordinal == sus.ordinal {
		// Reproduced and recorded: the copy set aside is redundant (a
		// later recovery removes it if this does not).
		if jr.root != nil {
			_ = jr.root.Remove(sus.rel)
		} else {
			_ = os.Remove(sus.path)
		}
		jr.suspect = nil
	}
	if err := faults.At("recorded"); err != nil {
		return p, err
	}
	if err := jr.verify(); err != nil {
		return p, err
	}
	p, err := dataset.PublishPartWith(jr.rename, jr.out, ordinal, p)
	if err != nil {
		return p, err
	}
	return p, faults.At("renamed")
}

// close closes the journal, lets the caller record the outcome while the
// output is still owned (Config.Settle), and releases the output lock; the
// run (with its cleanup and publication) is over.
func (jr *runJournal) close(cfg Config, rep Report, err error) {
	if jr == nil {
		return
	}
	// A durable spill no attempt closed (the run failed before one
	// started) releases its ledger's descriptor; this writes nothing.
	if c := jr.cache; c != nil {
		c.Close()
	}
	if jr.j != nil {
		if errors.Is(err, source.ErrProtocol) {
			// The service broke the listing contract: a resume would walk
			// back into it, so the journal marks the run unresumable.
			if merr := jr.j.MarkUnresumable("protocol", err.Error()); merr != nil && cfg.Warn != nil {
				cfg.Warn(source.WarnUnresumableNotMarked, "the run is not marked unresumable: "+merr.Error())
			}
		}
		_ = jr.j.Close()
		jr.j = nil
	}
	cfg.Progress.End(err)
	// The outcome goes into the output only while its pathname is still
	// the directory this process locked.
	if cfg.Settle != nil && !jr.discarded && jr.verify() == nil {
		cfg.Settle(rep, err)
	}
	jr.release(cfg)
}

// discardUnanswered removes the run's own files when nothing in it was
// ever answered (err is source.ErrUnreachable: a mistyped endpoint, a
// service not up), or only that the source is elsewhere (Config.Misplaced:
// another region's bucket), and its journal holds no part, so the directory holds no
// run and the corrected command runs on the same output; a journal with
// parts is kept for swath resume. It reports whether it removed them: the
// journal, the workspace (the lock kept, released by close) and the empty
// data directory. The progress file's writer is stopped first, so nothing
// writes into the workspace after.
func (jr *runJournal) discardUnanswered(cfg Config, err error) bool {
	if jr == nil || jr.j == nil || !errors.Is(err, source.ErrUnreachable) && (err == nil || cfg.Misplaced == nil || !cfg.Misplaced(err)) || jr.resumedParts() > 0 || jr.acked.parts.Load() > 0 {
		return false
	}
	cfg.Progress.own(nil)
	if jr.cache != nil {
		jr.cache.Close()
		jr.cache = nil
	}
	_ = jr.j.Close()
	jr.j = nil
	r, rerr := jr.rooted()
	if rerr != nil {
		return false
	}
	if resetWorkspace(r) != nil {
		return false
	}
	if err := r.Remove(dataset.DataDir); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return false
	}
	// A removal a power loss undoes leaves the run as it was: resumable.
	_ = dataset.SyncDirIn(r, dataset.Workspace)
	_ = dataset.SyncDirIn(r, ".")
	jr.discarded = true
	return true
}

// runInfo is the run an attempt of cfg belongs to: its journal's run (a
// dataset in a bucket: its parts' RUN), or without one the attempt's
// alone; nil without either.
func runInfo(cfg Config, jr *runJournal) *RunInfo {
	switch {
	case jr != nil && jr.remote != nil:
		return jr.remote.runInfo()
	case jr != nil && jr.j != nil:
		return &RunInfo{ID: jr.j.RunUUID()}
	case cfg.Attempt != nil:
		return &RunInfo{ID: cfg.Attempt.ID}
	}
	return nil
}

// verify is journal.Lock.Verify for the run's output (nil without one).
func (jr *runJournal) verify() error {
	if jr == nil {
		return nil
	}
	return jr.lock.Verify()
}

// release gives up the output without settling: nothing found under the
// lock is this invocation's to record (the run completed or was replaced
// by another process, or there is none).
func (jr *runJournal) release(cfg Config) {
	if jr == nil {
		return
	}
	if jr.j != nil {
		_ = jr.j.Close()
		jr.j = nil
	}
	cfg.Progress.own(nil)
	if jr.root != nil {
		jr.root.Close()
		jr.root = nil
	}
	jr.lock.Release()
}

// unresolved refuses a finished resume that never reproduced its suspect
// part: the source no longer holds a part at that ordinal.
func (jr *runJournal) unresolved() error {
	if jr == nil || jr.suspect == nil {
		return nil
	}
	return fmt.Errorf("%w: the listing ended before part %d (set aside at %s)", ErrAmbiguousTail, jr.suspect.ordinal, jr.suspect.path)
}

// after is the resume's last published key: every row must sort after it
// (the provider starts there; the pipeline checks it). nil for a fresh run.
func (jr *runJournal) after() *string {
	last := jr.last()
	if last == nil {
		return nil
	}
	k := string(last.Part.MaxKey)
	return &k
}

// closeCache ends the durable spill after the router's Close or Abort (the
// shutdown's steps 4 and 5): the K callback detached, the flusher drained
// and joined, the ledger closed; on a commit (its manifest installed) the
// durable directory is removed. It returns the flusher's fatal error, if
// any. Repeated calls do nothing more.
func (jr *runJournal) closeCache(committed bool) error {
	if jr == nil || jr.cache == nil {
		return nil
	}
	c := jr.cache
	c.DetachK()
	c.Close()
	if err := c.Err(); err != nil {
		return err
	}
	if committed {
		if err := c.RemoveDir(); err != nil {
			return err
		}
		_ = jr.root.Remove(filepath.Dir(order.DurableDir)) // only if empty
	}
	return nil
}

// journaled reports whether the run keeps a journal (and so leaves its
// temporary parts for -resume to reconcile after a failure).
func (jr *runJournal) journaled() bool { return jr != nil && jr.j != nil }

// ackedRows is the rows in parts the journal has acknowledged so far,
// retained ones included (0 before the first, or without a journal).
func (jr *runJournal) ackedRows() int64 {
	if !jr.journaled() {
		return 0
	}
	return jr.acked.rows.Load()
}

// cacheOf is the attempt's durable spill (nil without one).
func (jr *runJournal) cacheOf() *order.Cache {
	if jr == nil {
		return nil
	}
	return jr.cache
}

// offReason is why durable spill is off when it could have run ("").
func (jr *runJournal) offReason() string {
	if jr == nil {
		return ""
	}
	return jr.off
}
