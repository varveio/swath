// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/longpath"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/reader"
)

// workersPerCPU and maxWorkers bound the default --workers for a local tree:
// workersPerCPU per processor (GOMAXPROCS, which follows the CPU affinity and
// cgroup quota), at most maxWorkers, the object stores' default. On a 1-CPU,
// 512 MiB cgroup (ext4 on a persistent disk, cold, issue #388; 2 rounds) 4
// workers were fastest or tied on a nested tree of ~1M entries (28.3 s,
// 28.6 s at 64, 44.6 s at 1) and on 32 directories of 60,000 files (19.9 s
// and 90 MiB peak, 49.1 s and 261 MiB at 64). On one directory of 1M files
// 1 worker was fastest (119 s, 187 s at 4, 176 s at 64), every count there
// limited by the memory a whole directory holds. On a 4-vCPU machine
// (GOMAXPROCS 16), 1M files in one directory on XFS, ext4, btrfs and ZFS
// plateau from 4 to 16 workers, warm and cold.
const (
	workersPerCPU = 4
	maxWorkers    = 64
)

// DefaultWorkers is the default --workers for a local tree.
func DefaultWorkers() int { return min(maxWorkers, workersPerCPU*runtime.GOMAXPROCS(0)) }

// LinksRead says a listing at tier f reads each entry's link count, device
// and inode: a stat tier, where the platform's stat has them (statLinks:
// not Windows), and the links tier (Windows), which opens each entry for
// them (fillLinks).
func LinksRead(f Fields) bool { return f == Links || f != Names && statLinks }

// BlocksRead says a listing at tier f reads each entry's allocated blocks
// (allocated_bytes): a stat tier, where the platform's stat has them
// (statBlocks: Linux, macOS and Windows).
func BlocksRead(f Fields) bool { return f != Names && statBlocks }

// BlocksMayLack says a listing at tier f that reads blocks may still leave
// some entries without them: statx, which a filesystem may answer without
// them (some network filesystems), and Windows, where a directory's own
// are read through a handle that can fail (fillDirBlocks, fillLinks).
// swath du counts such an entry as missing rather than fail the count.
func BlocksMayLack(f Fields) bool { return f == Statx || dirBlocks && (f == Stat || f == Links) }

// Opened is a local tree opened by Open: the provider bound to its row
// schema (Bound), and what a run asks of an opened source besides its
// rows: the rows listed, the run's own output left out (Exclude), the
// locator, the report and the capabilities. Begin readies it for its one
// listing. It chooses no writer; the command joins it with one
// (internal/cli).
type Opened struct {
	bound               bind.Bound[Entry]
	p                   *Provider
	ownOutputExclusions map[string]bool
}

// Open validates root, a directory or a file, and opens it with opt (New);
// warn (nil: no one) receives provider warnings. A root that cannot
// be had is refused naming root as given.
func Open(root string, opt Options, warn func(code, msg string)) (*Opened, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	p, err := New(abs, opt)
	var pe *fs.PathError
	switch {
	case errors.As(err, &pe):
		// Named as given: nosuchdir: no such file or directory.
		return nil, fmt.Errorf("%s: %w", root, pe.Err)
	case err != nil:
		return nil, err
	}
	p.warn = warn
	b, err := bind.Provider[Range, Entry](p, &Schema)
	if err != nil {
		return nil, err
	}
	return &Opened{bound: b, p: p}, nil
}

// Bound is the provider bound to its row schema.
func (o *Opened) Bound() bind.Bound[Entry] { return o.bound }

// oneFilesystemFilter and noDirsFilter are --one-file-system and --no-dirs
// in the manifest's coverage.filters: options that take no value.
var (
	oneFilesystemFilter = reader.Filter{Filter: "one_file_system"}
	noDirsFilter        = reader.Filter{Filter: "no_dirs"}
)

// countProcsFactor is how many processors a count runs with, per CPU the
// process had, at a stat tier and at the names tier. A stat or a directory
// read that waits on the disk holds its processor until the scheduler hands
// it off, so with one processor per CPU a cold tree leaves CPUs idle; more
// processors keep more of them in flight. Measured on 4 CPUs: stat tier, cold,
// ~1M entries, 3.97 s at 4 processors, 3.07 s at 16, warm no slower; names
// tier, cold, 2.18 s at 4, 1.59 s at 8, 1.46 s at 16, warm no slower at 8 but
// up to 8 % slower at 16 (no stat to wait on, more contention), hence 2.
const (
	countProcsFactor      = 4
	namesCountProcsFactor = 2
)

// Begin readies o for its one listing, before it starts: the directories
// f prunes and the keys it leaves out by name alone
// (filter.Spec.PruneDirectories, KeyExcluded; f may be nil), and
// unreadable (nil: no one), told the key prefix of each directory that
// cannot be read. A count (order.Count: a dry run, or unordered text)
// orders no row: neither engine sorts a directory's entries for one
// (names in a directory are distinct, and nothing consumes the order), so
// Begin sets opt.Unordered. A count runs with more processors
// (countProcsFactor per CPU at a stat tier, namesCountProcsFactor at the
// names tier, at most opt.Workers) until end restores the setting; a count
// has no encoders, reorder storage or readahead, the other readers of
// GOMAXPROCS (unordered text's compression jobs are sized before). Every
// listing that orders its rows keeps the setting as it is.
func (o *Opened) Begin(f *filter.Spec, unreadable func(prefix string), count bool, opt *order.Options) (end func(), err error) {
	prune, plan, err := f.PruneDirectories()
	if err != nil {
		return nil, err
	}
	o.p.prune = prune
	if o.p.keyOut, err = f.KeyExcluded(); err != nil {
		return nil, err
	}
	o.p.mu.Lock()
	o.p.stats.Pruning = &plan
	o.p.mu.Unlock()
	o.p.unreadable = unreadable
	if !count {
		return func() {}, nil
	}

	o.p.unsorted = true
	opt.Unordered = true
	factor := countProcsFactor
	if o.p.opt.Fields == Names {
		factor = namesCountProcsFactor
	}
	prev := runtime.GOMAXPROCS(0)
	procs := min(prev*factor, max(prev, opt.Workers))
	if procs <= prev {
		return func() {}, nil
	}
	runtime.GOMAXPROCS(procs)
	o.p.mu.Lock()
	o.p.stats.CountProcs = int64(procs)
	o.p.mu.Unlock()
	return func() { runtime.GOMAXPROCS(prev) }, nil
}

// ReportsUnread marks a local listing as one that reports the places it
// could not read (source.UnreadReporter).
func (o *Opened) ReportsUnread() {}

// Locator records the root, the local path it is; a held root (OpenHeld)
// has no path, and its root is its label.
func (o *Opened) Locator() source.Locator {
	if o.p.held != nil {
		return source.Locator{Kind: "local", Root: o.p.uri}
	}
	return source.Locator{Kind: "local", Root: o.p.root, Path: o.p.root}
}

// Listed is the rows emitted so far: every file, and every directory but
// with NoDirs.
func (o *Opened) Listed() int64 {
	o.p.mu.Lock()
	defer o.p.mu.Unlock()
	if o.p.opt.NoDirs {
		return o.p.stats.Files
	}
	return o.p.stats.Files + o.p.stats.Dirs
}

// Exclude leaves out path, an output the run writes, when it lies inside
// the root; it is called before listing starts. A directory (the dataset,
// a text file's scratch) is located by identity, where the run writes into
// it, and left out with its subtree; any other path (a text file, its
// temporary) is left out by its name in its directory, which a commit
// renames over, existing yet or not. A held root (OpenDir, OpenHeld) is
// known by its identity alone, never by a path: an output that is the held
// directory itself is refused, as a path root refuses it (dataset.Usable).
func (o *Opened) Exclude(path string) error {
	key, err := o.locate(path)
	if err != nil {
		return fmt.Errorf("locate output: %w", err)
	}
	if key != "" {
		if o.p.opt.Skip == nil {
			o.p.opt.Skip = map[string]bool{}
		}
		key = o.p.base + key
		o.p.opt.Skip[key] = true
		if key != "/" && strings.HasSuffix(key, "/") {
			if o.ownOutputExclusions == nil {
				o.ownOutputExclusions = make(map[string]bool)
			}
			o.ownOutputExclusions[key] = true
		}
	}
	return nil
}

// errOutputIsRoot refuses an output that is the held directory itself.
var errOutputIsRoot = errors.New("the output is the listed directory")

// locate is path's key below the root ("a/b/" for a directory, "a/b"
// otherwise), "" when it is not below it.
func (o *Opened) locate(path string) (string, error) {
	if runtime.GOOS == "windows" {
		// Windows removes "." and ".." from a path by its spelling
		// (GetFullPathName, which Abs calls) before it follows any link:
		// link\.. is the directory holding link there, unlike POSIX.
		if abs, err := filepath.Abs(path); err == nil {
			path = abs
		}
	}
	rfi, err := o.rootInfo()
	if err != nil {
		return "", err
	}
	if fi, err := os.Stat(path); err == nil && fi.IsDir() {
		if o.p.held != nil && os.SameFile(fi, rfi) {
			return "", errOutputIsRoot
		}
		rel, inside, err := o.below(rfi, path)
		if !inside {
			return "", err
		}
		return rel + "/", err
	}
	dir, name := splitParent(path)
	// An existing entry is left out as the listing spells it; a name not
	// there yet is the one the commit creates.
	if fi, err := os.Lstat(dir + name); err == nil {
		name = o.spelling(dir, name, fi)
	}
	if dfi, err := os.Stat(dir); err == nil && os.SameFile(dfi, rfi) {
		return name, nil // directly in the root
	}
	rel, inside, err := o.below(rfi, dir)
	if !inside {
		return "", err
	}
	return rel + "/" + name, err
}

// rootInfo is the root directory's identity: a held root's from its
// descriptor, otherwise its path's.
func (o *Opened) rootInfo() (fs.FileInfo, error) {
	if o.p.held != nil {
		return o.p.heldFile.Stat()
	}
	return longpath.Stat(o.p.root)
}

// below is dataset.LocateInside of path: for a held root, known by its
// identity rfi alone, dataset.LocateBelow, which also walks a relative
// path up past the working directory and spells each name as stored.
func (o *Opened) below(rfi fs.FileInfo, path string) (rel string, inside bool, err error) {
	if o.p.held != nil {
		return dataset.LocateBelow(rfi, path)
	}
	if runtime.GOOS != "windows" && !filepath.IsAbs(path) {
		// Keep the spelling until LocateInside resolves symlinks. On POSIX,
		// cleaning link/.. first could locate a different directory.
		wd, err := os.Getwd()
		if err != nil {
			return "", false, err
		}
		if !os.IsPathSeparator(wd[len(wd)-1]) {
			wd += string(os.PathSeparator)
		}
		path = wd + path
	}
	return dataset.LocateInside(o.p.root, path)
}

// spelling is the name under which dir (ending in a separator) holds the
// existing entry fi, which name reaches there: the name the listing emits
// for it. A held root recovers it by identity (dataset.StoredAs), through
// a case or Unicode-normalization alias too; a path root takes another
// spelling only when it is equal without case (storedName).
func (o *Opened) spelling(dir, name string, fi fs.FileInfo) string {
	if o.p.held != nil {
		return dataset.StoredAs(dir, name, fi)
	}
	return storedName(dir, name, fi)
}

// storedName is the spelling under which dir holds the existing entry fi,
// which name reaches there: name itself, unless the directory ignores
// case (macOS's default APFS, NTFS) and holds no entry spelled name but
// exactly one spelled otherwise that equals it without case and is the
// same entry by identity. A hard link to the file under another name, or
// a name only equal without case, is never taken for it.
func storedName(dir, name string, fi fs.FileInfo) string {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return name
	}
	stored := ""
	for _, e := range ents {
		switch {
		case e.Name() == name:
			return name
		case strings.EqualFold(e.Name(), name):
			if efi, err := os.Lstat(dir + e.Name()); err == nil && os.SameFile(fi, efi) {
				if stored != "" {
					return name // two candidates: neither is taken
				}
				stored = e.Name()
			}
		}
	}
	if stored == "" {
		return name
	}
	return stored
}

// splitParent splits path after its last separator into the directory as
// spelled, which the system resolves (not lexically cleaned: on POSIX
// link/.. is the parent of link's target, not the directory holding
// link; locate has spelled a Windows path as Windows resolves it), and
// the name in it: dir+name is path, and dir+n names n there.
func splitParent(path string) (dir, name string) {
	i := len(path) - 1
	for i >= len(filepath.VolumeName(path)) && !os.IsPathSeparator(path[i]) {
		i--
	}
	dir, name = path[:i+1], path[i+1:]
	if dir == "" {
		dir = "." + string(os.PathSeparator)
	}
	return dir, name
}

// Report: an entry counts as unreadable when an error kept it (or its
// subtree) out; a link whose target could not be read is still listed, and
// an entry that vanished is no longer part of the tree.
func (o *Opened) Report() source.Report {
	st := o.p.Stats()
	unreadable := st.Errors() - st.ReadlinkErrors - st.Vanished
	cov := source.Coverage{Target: o.Locator().Root, Prefix: o.p.base + o.p.prefix, Complete: unreadable == 0, StopReason: source.StopEndOfScope, Unreadable: unreadable}
	cov.VanishedDirs = &st.VanishedDirs
	cov.Exclusions = slices.Sorted(maps.Keys(o.p.opt.Skip))
	cov.OwnOutputExclusions = slices.Sorted(maps.Keys(o.ownOutputExclusions))
	if o.p.opt.OneFilesystem {
		// The tree is listed only as far as its filesystem reaches; the
		// manifest records it so an application can tell.
		cov.Filters = append(cov.Filters, oneFilesystemFilter)
	}
	if o.p.opt.NoDirs {
		// The directories' rows are left out; the manifest records it so
		// an application can tell.
		cov.Filters = append(cov.Filters, noDirsFilter)
	}
	var collected []string
	if o.p.opt.Fields != Names {
		collected = source.Collected(o.p.opt.columns()...)
	}
	return source.Report{Name: "local", Stats: &st, Fields: o.p.opt.Fields.String(), Collected: collected, Coverage: cov, Filesystem: o.p.filesystemSpace(),
		RootDirectory: o.p.rootDirectory(), Brief: fmt.Sprintf("files=%d dirs=%d bytes=%d errors=%d", st.Files, st.Dirs, st.Bytes, st.Errors())}
}

// columns are the optional columns each option fills (source.ColumnGroup):
// a symbolic link's target with LinkTarget, at a stat tier.
func (o *Options) columns() []source.ColumnGroup {
	return []source.ColumnGroup{{On: &o.LinkTarget, Names: []string{"link_target"}}}
}

// Recorded is the options a listing is opened with to read each entry as
// m, a saved local listing's metadata, records that listing read it: its
// metadata tier and its optional columns, as Report states them. A
// listing that is not a local one, or records no tier, no list of
// columns, or a column its tier does not read, is an error.
func Recorded(m reader.Metadata) (Options, error) {
	if m.SchemaID != reader.LocalV1 || m.Source == nil || m.Source.Kind == nil || *m.Source.Kind != "local" {
		return Options{}, errors.New("it is not a local listing")
	}
	c := m.Collected
	switch {
	case c == nil || c.Metadata == nil:
		return Options{}, errors.New("its manifest records no metadata tier")
	case c.Columns == nil:
		return Options{}, errors.New("its manifest records no list of collected columns")
	}
	fields, err := ParseFields(*c.Metadata)
	if err != nil {
		return Options{}, err
	}
	opt := Options{Fields: fields}
	if err := source.Collect(c.Columns, opt.columns()...); err != nil {
		return Options{}, err
	}
	if fields == Names && opt.LinkTarget {
		return Options{}, errors.New("the names tier reads no link target")
	}
	return opt, nil
}

// Capabilities: a directory is read whole and sorted; there is no seek and
// no resume.
func (o *Opened) Capabilities() source.Capabilities {
	return source.Capabilities{Seek: source.SeekNone, Order: source.OrderNone}
}

var (
	_ source.Capable  = (*Opened)(nil)
	_ source.Excluder = (*Opened)(nil)
	_ source.Reporter = (*Opened)(nil)
)
