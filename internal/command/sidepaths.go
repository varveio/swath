// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/cli"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/registry"
)

// checkSidePaths refuses, before the source is opened, a file the command
// writes beside its output (--report, --trace, the SWATH_CPUPROFILE and
// SWATH_MEMPROFILE profiles and their phase files) where it would replace managed output: the
// text output file; inside the dataset directory anything but an ordinary
// name directly in it (not data/, the manifest, run.json, error.json, the
// .swath workspace with its lock and journal, nor an earlier layout's
// entry); and anything inside another directory this tool manages (a
// dataset or an interrupted run, whose lock this run does not hold); and
// any of them that is another of them (one write would replace another),
// or a file the command reads (readFile).
// A side file may not replace the local source or an existing regular file
// or symbolic link inside it, including within the run's own output directory.
//
// Each path is resolved once (sideDest) and o then names the resolved
// destination: every writer (the report's, the profiles') writes there,
// the pathname that was checked, not a second resolution of the original.
func checkSidePaths(o *options) error {
	o.cpuProfile, o.memProfile = os.Getenv("SWATH_CPUPROFILE"), os.Getenv("SWATH_MEMPROFILE")
	var files []sideFile
	for _, side := range []struct {
		what   string
		path   *string
		phases []string // the phase files written beside it (profile.go)
	}{
		{"--report", &o.report, nil},
		{"--trace", &o.trace, nil},
		{"SWATH_CPUPROFILE", &o.cpuProfile, []string{phaseListing, phaseTail}},
		{"SWATH_MEMPROFILE", &o.memProfile, []string{phaseListing, phaseExit}},
	} {
		if *side.path == "" || side.what == "--report" && *side.path == "-" { // - is stdout
			continue
		}
		if err := cli.CheckLocal(side.what, *side.path); err != nil {
			return err
		}
		dest, err := checkSideFile(*o, *side.path, side.what != "--report")
		if err != nil {
			return fmt.Errorf("%s %s: %w", side.what, registry.RedactPlace(*side.path), err)
		}
		files = append(files, sideFile{side.what, *side.path, dest})
		for _, ph := range side.phases {
			if _, err = checkSideFile(*o, dest+ph, true); err != nil {
				return fmt.Errorf("%s %s: %s: %w", side.what, registry.RedactPlace(*side.path), registry.RedactPlace(dest+ph), err)
			}
			files = append(files, sideFile{side.what, *side.path + ph, dest + ph})
		}
		*side.path = dest
	}
	// No two side files are one file: a later write would replace an
	// earlier one (SWATH_CPUPROFILE=P and SWATH_MEMPROFILE=P.tail).
	for i, a := range files {
		for _, b := range files[i+1:] {
			if samePlace(a.dest, b.dest) || sameFile(a.dest, b.dest) {
				return fmt.Errorf("%s %s: is also %s's %s", b.what, registry.RedactPlace(b.given), a.what, registry.RedactPlace(a.given))
			}
		}
	}
	return nil
}

// checkTextFile refuses a text output file that is a file the command
// reads. It is apart from checkSidePaths so that the refusal still has its
// report.
func checkTextFile(o options) error {
	if o.text == nil || o.text.Path == "" {
		return nil
	}
	if read := readFile(o, o.text.Path); read != "" {
		return fmt.Errorf("-o %s: is %s", registry.RedactPlace(o.out), read)
	}
	return nil
}

// sideFile is one file a run writes beside its output, or reads (an
// input): the variable or flag that names it, the name as given (a phase
// file's: FILE's with its suffix) and its resolved destination (an input's:
// the name as given, which is opened so).
type sideFile struct{ what, given, dest string }

// checkSideFile checks one side file's path (checkSidePath, writable) and
// returns its destination; a file opened before the run (profile: the
// profiles, --trace) may not be a symbolic link, nor in the output
// directory.
func checkSideFile(o options, path string, profile bool) (string, error) {
	dest, err := checkSidePath(o, path, profile)
	if err != nil {
		return dest, err
	}
	// Only a new list output is created before its report is written;
	// resume requires its directory to exist already.
	parent := filepath.Dir(dest)
	if !profile && !o.resume && cfgOut(o) != "" && samePlace(parent, resolvePath(cfgOut(o))) {
		if _, err := os.Stat(parent); os.IsNotExist(err) {
			return dest, nil
		}
	}
	if err := writable(dest); err != nil {
		return dest, err
	}
	fi, lerr := os.Lstat(dest)
	if lerr != nil {
		return dest, nil
	}
	if profile && fi.Mode()&os.ModeSymlink != 0 {
		// A profile is opened, which would follow the link to wherever
		// it points by then (createNoFollow refuses it there too); the
		// report is renamed over its name, which replaces a link.
		return dest, fmt.Errorf("is a symbolic link: a profile is not written through one")
	}
	if (profile || streamed(dest)) && (fi.Mode().IsRegular() || fi.Mode()&os.ModeSymlink != 0) {
		// Check every phase and streamed regular destination before starting:
		// later profile failures are warnings, but an unsafe path is exit 2.
		err = checkInPlaceSideFile(dest, profile)
		if err != nil && !profile {
			if through := resolvePath(dest); through != dest {
				err = fmt.Errorf("resolves to %s, %w", registry.RedactPlace(through), err)
			}
		}
	}
	return dest, err
}

// checkInPlaceSideFile checks an existing regular destination's writability
// and link count without truncating. O_NONBLOCK handles a FIFO swapped in
// after the caller's Lstat; profiles also refuse a substituted symbolic link.
func checkInPlaceSideFile(dest string, profile bool) error {
	flags := os.O_WRONLY | oNonblock
	if profile {
		flags |= oNoFollow
	}
	f, err := os.OpenFile(dest, flags, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err == nil {
		err = checkSingleLink(f, info)
	}
	return err
}

// writable refuses a side file's destination that cannot be written: a
// directory, or a name whose directory does not exist.
func writable(dest string) error {
	if fi, err := os.Stat(dest); err == nil && fi.IsDir() {
		return fmt.Errorf("is a directory")
	}
	if fi, err := os.Stat(filepath.Dir(dest)); err != nil || !fi.IsDir() {
		return fmt.Errorf("its directory %s does not exist", filepath.Dir(dest))
	}
	return nil
}

// checkSidePath checks path (checkSidePaths) and returns its destination.
// The destination keeps its last name as given (sideDest), so a reserved
// slot is refused by its name whatever a symbolic link there points at;
// for an in-place writer (profiles, trace and streamed reports), what
// a symbolic link there reaches is checked too. A file opened before the
// run (opened) may not be in the output directory at all: the run then
// finds the directory it is to create or fill not empty, and refuses it; --report is written
// after the run, so an ordinary name directly in the directory is fine.
func checkSidePath(o options, path string, opened bool) (string, error) {
	dest, through := sideDest(path)
	paths := []string{dest}
	stream := streamed(dest)
	if (opened || stream) && through != dest {
		paths = append(paths, through)
	}
	for _, p := range paths {
		prefix := "is"
		if p != dest || stream && through != dest {
			prefix = fmt.Sprintf("resolves to %s,", registry.RedactPlace(through))
		}
		if err := checkDest(o, p, opened, prefix); err != nil {
			return "", err
		}
	}
	return dest, nil
}

// checkDest formats a refusal with the destination prefix supplied by its caller.
func checkDest(o options, p string, opened bool, prefix string) error {
	if read := readFile(o, p); read != "" {
		return fmt.Errorf("%s %s", prefix, read)
	}
	if isLocalSource(o, p) {
		return fmt.Errorf("%s the local source", prefix)
	}
	if o.text != nil && o.text.Path != "" {
		td, tt := sideDest(o.text.Path)
		if samePlace(p, td) || samePlace(p, tt) || sameFile(p, td) {
			return fmt.Errorf("%s the text output file", prefix)
		}
	}
	out := ""
	if o.text == nil && !o.countOnly && o.out != "" {
		out = resolvePath(o.out)
	}
	if o.remote != nil {
		out = resolvePath(o.workDir) // the run owns its work directory, never the bucket's names
	}
	// The output and its entries are found by identity (samePlace), not by
	// spelling: on a case-insensitive filesystem base/out is base/OUT.
	isOut := func(d string) bool { return out != "" && samePlace(d, out) }
	var below []string // the names of p below the output, if p is in it
	for d := p; ; d = filepath.Dir(d) {
		if isOut(d) {
			switch {
			case len(below) == 0:
				return fmt.Errorf("%s the output directory", prefix)
			case len(below) > 1:
				return fmt.Errorf("%s inside the output's %s: only an ordinary name directly in the output directory may be written there", prefix, below[0])
			case dataset.Reserved(below[0]):
				return fmt.Errorf("%s the output's own %s", prefix, below[0])
			case opened:
				return fmt.Errorf("%s in the output directory: it is opened before the run, which needs the directory empty (only --report, written at the end, may go there)", prefix)
			}
			break
		}
		if filepath.Dir(d) == d {
			break
		}
		below = append([]string{filepath.Base(d)}, below...)
	}
	// Only existing source data is protected. A device or pipe is written
	// as a stream, including a symbolic link such as /dev/stderr to one.
	fi, err := os.Lstat(p)
	data := err == nil && (fi.Mode().IsRegular() || fi.Mode()&os.ModeSymlink != 0)
	if data && fi.Mode()&os.ModeSymlink != 0 {
		if target, err := os.Stat(p); err == nil && !target.Mode().IsRegular() && !target.IsDir() {
			data = false
		}
	}
	if data {
		for d := filepath.Dir(p); ; d = filepath.Dir(d) {
			if isLocalSource(o, d) {
				return fmt.Errorf("%s an existing file inside the local source directory", prefix)
			}
			if filepath.Dir(d) == d {
				break
			}
		}
	}
	for d := filepath.Dir(p); ; d = filepath.Dir(d) {
		if !isOut(d) && dataset.Managed(d) {
			return fmt.Errorf("%s inside %s, a dataset or run of this tool that this run does not own", prefix, d)
		}
		if filepath.Dir(d) == d {
			return nil
		}
	}
}

// protectInputs collects the places the options given in f name for the
// command to read. A command's bare name (--duckdb NAME) is found on PATH: it
// names no file here.
func (o *options) protectInputs(f *pflag.FlagSet) {
	f.Visit(func(fl *pflag.Flag) {
		if d := cli.Described(fl); d.Shown == cli.ShownPlace && !d.Written {
			v := fl.Value.String()
			if d.Metavar == "COMMAND" && filepath.Base(v) == v {
				return
			}
			o.inputs = append(o.inputs, sideFile{"--" + fl.Name, v, v})
		}
	})
}

// readFile says which file the command reads is at p, for a refusal to
// write there: an option's or the local source, "" for none.
func readFile(o options, p string) string {
	for _, in := range o.inputs {
		if sameFile(p, in.dest) {
			return fmt.Sprintf("also %s's %s, which this command reads", in.what, registry.RedactPlace(in.given))
		}
	}
	for _, src := range o.localSources {
		if sameFile(p, src) {
			return "the local source"
		}
	}
	return ""
}

// protectLocalOperands collects every path an operand might list, even on
// a refused command line. A file:// URL is unsupported but still names data.
// An operand that is a symbolic link is protected as what it reaches and as
// itself, which a rename over its name would replace.
func (o *options) protectLocalOperands(operands []string) {
	local, _ := registry.Lookup("")
	for _, operand := range operands {
		path := operand
		pf, err := registry.Lookup(operand)
		if err != nil || pf.Scheme != "" {
			var ok bool
			if local.Suggest == nil {
				continue
			}
			path, ok = local.Suggest(operand)
			if !ok {
				continue
			}
		}
		// After a link, .. is another directory in the path as given than in
		// the path cleaned: some readers open the one, some the other.
		spellings := []string{path}
		if c := filepath.Clean(path); path != "" && c != path {
			spellings = append(spellings, c)
		}
		for _, p := range spellings {
			dest, through := sideDest(p)
			o.localSources = append(o.localSources, through)
			if dest != through {
				o.localSources = append(o.localSources, dest)
			}
		}
	}
}

// isLocalSource compares a named source by samePlace, or a held root by
// its descriptor's identity alone; the held root's name is never resolved.
func isLocalSource(o options, p string) bool {
	for _, src := range o.localSources {
		if samePlace(p, src) {
			return true
		}
	}
	if o.localSourceInfo != nil {
		fi, err := os.Lstat(p)
		return err == nil && os.SameFile(fi, o.localSourceInfo)
	}
	return false
}

// samePlace reports whether a and b (resolved, absolute) name one place:
// the same path; the same existing file by identity (a hard link, or a
// case-insensitive filesystem's other spelling); or, below the same
// existing directory, the same names yet to be created, compared without
// case where that directory ignores it (foldsCase). A symbolic link is
// compared as itself, not its target: a rename replaces the link.
func samePlace(a, b string) bool {
	if a == b {
		return true
	}
	pa, ra := existingPrefix(a)
	pb, rb := existingPrefix(b)
	if len(ra) != len(rb) {
		return false
	}
	if pa != pb {
		fa, ea := os.Lstat(pa)
		fb, eb := os.Lstat(pb)
		if ea != nil || eb != nil || !os.SameFile(fa, fb) {
			return false
		}
	}
	fold := len(ra) > 0 && foldsCase(pa)
	for i := range ra {
		if ra[i] != rb[i] && !(fold && strings.EqualFold(ra[i], rb[i])) {
			return false
		}
	}
	return true
}

// sameFile reports whether a and b reach one existing regular file, by its
// identity: through symbolic links too, which samePlace compares as
// themselves. A device or a pipe holds nothing a write replaces.
func sameFile(a, b string) bool {
	fa, ea := os.Stat(a)
	fb, eb := os.Stat(b)
	return ea == nil && eb == nil && fa.Mode().IsRegular() && os.SameFile(fa, fb)
}

// existingPrefix splits p into its longest existing prefix and the names
// below it.
func existingPrefix(p string) (string, []string) {
	var rest []string
	for {
		if _, err := os.Lstat(p); err == nil {
			return p, rest
		}
		parent := filepath.Dir(p)
		if parent == p {
			return p, rest
		}
		rest = append([]string{filepath.Base(p)}, rest...)
		p = parent
	}
}

// foldsCase reports whether dir looks names up without case. A variable
// for tests (caseFS is the filesystem it asks).
var foldsCase = func(dir string) bool { return caseFS.folds(dir) }

// caseProbe is the filesystem the case probe asks: the names in a
// directory (at most n), an entry by path (Lstat), and whether two entries
// are one file.
type caseProbe struct {
	names func(dir string, n int) []string
	lstat func(path string) (os.FileInfo, error)
	same  func(a, b os.FileInfo) bool
}

var caseFS = caseProbe{
	names: func(dir string, n int) []string {
		f, err := os.Open(dir)
		if err != nil {
			return nil
		}
		defer f.Close()
		names, _ := f.Readdirnames(n)
		return names
	},
	lstat: os.Lstat,
	same:  os.SameFile,
}

// maxProbeNames bounds the names the probe reads from one directory, and
// maxProbeCandidates the entries it examines for a directory to try.
const (
	maxProbeNames      = 1 << 16
	maxProbeCandidates = 256
)

// folds probes inside dir itself, so the answer is dir's filesystem's
// even at a mount point (a case-insensitive volume at /mnt/Drive under a
// case-sensitive /mnt): an entry with a letter, respelled in the other
// case, must reach the same file, and the listing must not hold that
// other spelling as an entry of its own (a hard link A beside a is listed
// under both names; a case-folded alias is not). A directory entry is
// preferred: directories cannot be hard-linked, so for one the listing
// check is redundant. Where the listing is too long to read whole, a file
// entry's other spelling past the read counts as unlisted: true, the
// answer that refuses. With no entry to try (an empty directory, or names
// without letters) it falls back to dir's own name in its parent
// (parentFolds); a mount point at an empty directory is the limit that
// remains.
func (c caseProbe) folds(dir string) bool {
	names := c.names(dir, maxProbeNames)
	listed := make(map[string]bool, len(names))
	for _, n := range names {
		listed[n] = true
	}
	var file string
	for _, n := range names[:min(len(names), maxProbeCandidates)] {
		other := swapCase(n)
		if other == n {
			continue
		}
		fa, err := c.lstat(filepath.Join(dir, n))
		if err != nil {
			continue
		}
		if fa.IsDir() {
			fb, err := c.lstat(filepath.Join(dir, other))
			return err == nil && c.same(fa, fb)
		}
		if file == "" {
			file = n
		}
	}
	if file != "" {
		other := swapCase(file)
		fa, ea := c.lstat(filepath.Join(dir, file))
		fb, eb := c.lstat(filepath.Join(dir, other))
		if ea != nil || eb != nil || !c.same(fa, fb) {
			return false
		}
		return !listed[other]
	}
	return c.parentFolds(dir)
}

// parentFolds: dir's own name, respelled in the other case, reaches dir in
// its parent (the parent's lookup rules, which are dir's unless dir is a
// mount point); a name without letters defers to the nearest ancestor's,
// and with none to try the answer is true, the answer that refuses.
func (c caseProbe) parentFolds(dir string) bool {
	for d := dir; ; d = filepath.Dir(d) {
		parent, name := filepath.Dir(d), filepath.Base(d)
		if parent == d {
			return true
		}
		other := swapCase(name)
		if other == name {
			continue
		}
		fa, ea := c.lstat(d)
		if ea != nil || !fa.IsDir() {
			continue
		}
		fb, eb := c.lstat(filepath.Join(parent, other))
		return eb == nil && c.same(fa, fb)
	}
}

// swapCase is name with each letter's case swapped.
func swapCase(name string) string {
	return strings.Map(func(r rune) rune {
		if u := unicode.ToUpper(r); u != r {
			return u
		}
		return unicode.ToLower(r)
	}, name)
}

// seps are the path separators of this platform.
const seps = string(filepath.Separator) + "/"

// absRaw is path made absolute without cleaning it: filepath.Abs would
// apply a ".." before the symbolic link it follows is resolved, while an
// open climbs from the link's target.
func absRaw(path string) string {
	if filepath.IsAbs(path) {
		return path
	}
	if wd, err := os.Getwd(); err == nil {
		if abs := wd + string(filepath.Separator) + path; filepath.IsAbs(abs) {
			return abs
		}
	}
	if abs, err := filepath.Abs(path); err == nil {
		return abs
	}
	return path
}

// maxLinks bounds the symbolic links resolvePath follows (Linux's
// MAXSYMLINKS is 40); past it an open fails, and the path is checked as
// far as it was resolved.
const maxLinks = 40

// resolvePath is what an open of path reaches, walked component by
// component as the kernel does: a symbolic link is read and its target
// walked in its place, also when the target does not exist yet (a
// dangling link to OUT/manifest.json reaches OUT/manifest.json once the
// run publishes it), a ".." climbs from what is resolved so far, and the
// names below the first missing one are joined lexically.
func resolvePath(path string) string {
	raw := absRaw(path)
	vol := filepath.VolumeName(raw)
	cur := vol + string(filepath.Separator)
	todo := splitPath(raw[len(vol):])
	for links := 0; len(todo) > 0; {
		c := todo[0]
		todo = todo[1:]
		switch c {
		case "", ".":
			continue
		case "..":
			cur = filepath.Dir(cur)
			continue
		}
		next := filepath.Join(cur, c)
		fi, err := os.Lstat(next)
		if err != nil {
			return filepath.Join(append([]string{canonical(cur), c}, todo...)...)
		}
		if fi.Mode()&os.ModeSymlink == 0 {
			cur = next
			continue
		}
		target, err := os.Readlink(next)
		if links++; err != nil || links > maxLinks {
			return filepath.Join(append([]string{canonical(cur), c}, todo...)...)
		}
		if tv := filepath.VolumeName(target); filepath.IsAbs(target) {
			cur = tv + string(filepath.Separator)
			target = target[len(tv):]
		} else if tv != "" {
			return filepath.Join(append([]string{canonical(cur), c}, todo...)...) // a volume-relative link: not followed here
		}
		todo = append(splitPath(target), todo...)
	}
	return canonical(cur)
}

// canonical is dir, an existing directory resolved so far, as
// filepath.EvalSymlinks names it: the same on Unix; on Windows also through
// what Lstat does not report as a link (a junction, a short name).
func canonical(dir string) string {
	if r, err := filepath.EvalSymlinks(dir); err == nil {
		return r
	}
	return dir
}

// splitPath is path's names, split at every separator.
func splitPath(path string) []string {
	return strings.FieldsFunc(path, func(r rune) bool { return strings.ContainsRune(seps, r) })
}

// sideDest is where a file at path is written by a writer that replaces
// it (a rename over its name): its directory resolved (resolvePath) and
// its last name as given, so a symbolic link of that name is replaced,
// not followed. through is path resolved whole: what a writer that opens
// the name reaches.
func sideDest(path string) (dest, through string) {
	raw := absRaw(path)
	trimmed := strings.TrimRight(raw, seps)
	i := strings.LastIndexAny(trimmed, seps)
	if i < 0 || trimmed[i+1:] == "." || trimmed[i+1:] == ".." || trimmed[i+1:] == "" {
		d := resolvePath(raw)
		return d, d
	}
	dest = filepath.Join(resolvePath(trimmed[:i+1]), trimmed[i+1:])
	return dest, resolvePath(dest)
}
