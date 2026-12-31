// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package cli is what the command line composes providers with: the flag
// table (Flag, Define, Described and the flag values), the help groups,
// the flag groups the providers share (groups.go), which
// fill the plain configuration of package source and of the range engine,
// and each provider's registration, one file each (s3.go, gcs.go,
// azblob.go, localfs.go). A registration defines the provider's own flags
// with the table, turns them into the provider's typed options, names the
// groups it takes in its registry.Factory, registered from this package's
// init, and joins the provider's opened view with the run's writers
// (registry.From); the command registers each group once. Importing this
// package registers every provider. No provider, nor anything a provider is
// built from, imports it (TestProviderImportBoundary).
package cli

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/units"
)

// The help groups a flag is shown under (Flag.Group), in the help's order
// apart from the providers' own, which follow GroupStores.
const (
	GroupTotals      = "Totals"
	GroupOutput      = "Output"
	GroupFilters     = "Filters"
	GroupStores      = "Object stores"
	GroupPerformance = "Performance"
	GroupLimits      = "Limits"
	GroupReporting   = "Reporting"
	GroupDiagnostics = "Diagnostics"
)

// A Flag is one entry of the command line's flag table: what parsing
// fills, and what the help, the docs and shell completion say of it.
// Define adds it to a flag set; Described reads it back.
type Flag struct {
	Name  string      // the long name, without dashes
	Short string      // the one-letter form, or ""
	Value pflag.Value // what parsing fills
	// Metavar is the value's placeholder in the help: N, SIZE, DURATION,
	// TIME, PATH, FILE, DIR, URL, REGEX, GLOB, NAME, COMMAND or TOKEN, or
	// an enum's choices (auto|table|tsv|jsonl). A flag without one is a
	// switch: given alone, it is set to true.
	Metavar string
	Usage   string // one line
	Long    string // what --help adds under the line: when to change it, its constraints
	// Resumed is what swath resume does with the flag, which ForListing adds
	// to Long: no import is resumed.
	Resumed string
	Default string // the default as a user would type it; "" shows none
	// Group is the help group (GroupOutput, ...); "" is the registering
	// provider's own group, or GroupStores for a shared group's flag.
	Group string
	// Commands are the commands that take the flag ("list", "du", "diag
	// list", "diag count"); nil is every command that registers it.
	Commands []string
	// Familiar are other tools' spellings of the flag (region for
	// --s3-region): the unknown-flag error suggests the flag for them.
	Familiar []string
	// Shown is how a recorded or reported command line shows the value:
	// as typed (""), as a URL (ShownURL: a service's address, hidden whole
	// unless it is an http or https URL that carries no credential), as a place
	// (ShownPlace: a local path as typed, a URL with its userinfo, query and
	// fragment redacted), as typed unless the flag
	// refuses it (ShownAccepted: a name that a secret may be typed in place
	// of) or never (ShownNever: a secret).
	Shown string
	// Written marks a place (ShownPlace) the run writes. One without it is
	// read, and a file there may not be an output's (swath's side-path check).
	Written bool
	// Repeatable: each time the flag is given adds to the ones before, so
	// completion offers it again. Any other flag's last value wins.
	Repeatable bool
}

// The values of Flag.Shown.
const (
	ShownURL      = "url"
	ShownPlace    = "place"
	ShownAccepted = "accepted"
	ShownNever    = "never"
)

// The annotations Define records a Flag's help fields under.
const (
	annMetavar  = "swath.metavar"
	annLong     = "swath.long"
	annDefault  = "swath.default"
	annGroup    = "swath.group"
	annCommands = "swath.commands"
	annFamiliar = "swath.familiar"
	annShown    = "swath.shown"
	annWritten  = "swath.written"
	annRepeat   = "swath.repeatable"
)

// Define adds f to fs and returns the flag set's entry for it.
func Define(fs *pflag.FlagSet, f Flag) *pflag.Flag {
	fl := fs.VarPF(f.Value, f.Name, f.Short, f.Usage)
	if f.Metavar == "" {
		fl.NoOptDefVal = "true"
	}
	fl.Annotations = map[string][]string{
		annMetavar: {f.Metavar}, annLong: {f.Long}, annDefault: {f.Default}, annGroup: {f.Group}, annCommands: f.Commands, annFamiliar: f.Familiar, annShown: {f.Shown},
		annWritten: {strconv.FormatBool(f.Written)}, annRepeat: {strconv.FormatBool(f.Repeatable)},
	}
	return fl
}

// Described is fl's table entry as Define recorded it (the name, short
// form, value and usage from fl itself).
func Described(fl *pflag.Flag) Flag {
	a := func(k string) string {
		if v := fl.Annotations[k]; len(v) > 0 {
			return v[0]
		}
		return ""
	}
	return Flag{Name: fl.Name, Short: fl.Shorthand, Value: fl.Value, Usage: fl.Usage, Metavar: a(annMetavar), Long: a(annLong),
		Default: a(annDefault), Group: a(annGroup), Commands: fl.Annotations[annCommands], Familiar: fl.Annotations[annFamiliar], Shown: a(annShown), Written: a(annWritten) == "true", Repeatable: a(annRepeat) == "true"}
}

// Choices are an enum's values, from its Metavar (auto|table|tsv|jsonl);
// nil for a flag whose value is not one of a fixed few.
func (f Flag) Choices() []string {
	if !strings.Contains(f.Metavar, "|") {
		return nil
	}
	return strings.Split(f.Metavar, "|")
}

// SetGroup places fl in group when its definition named none: the
// command's default for a provider's or a shared group's flags.
func SetGroup(fl *pflag.Flag, group string) {
	if fl.Annotations == nil {
		fl.Annotations = map[string][]string{}
	}
	if v := fl.Annotations[annGroup]; len(v) == 0 || v[0] == "" {
		fl.Annotations[annGroup] = []string{group}
	}
}

// Switch is a flag value that sets *p to true when given (--x), or to
// the value given with '=' (--x=false), which the help never shows.
func Switch(p *bool) pflag.Value { return (*switchValue)(p) }

// Off is the value of a --no-x flag: given, it sets *p to false.
func Off(p *bool) pflag.Value { return offValue{p} }

type switchValue bool

func (s *switchValue) Set(v string) error {
	b, err := strconv.ParseBool(v)
	if err != nil {
		return errors.New("want true or false")
	}
	*s = switchValue(b)
	return nil
}
func (s *switchValue) String() string { return strconv.FormatBool(bool(*s)) }
func (s *switchValue) Type() string   { return "bool" }

type offValue struct{ p *bool }

func (o offValue) Set(v string) error {
	b, err := strconv.ParseBool(v)
	if err != nil {
		return errors.New("want true or false")
	}
	*o.p = !b
	return nil
}
func (o offValue) String() string { return strconv.FormatBool(!*o.p) }
func (o offValue) Type() string   { return "bool" }

// Text is a string flag value.
func Text(p *string) pflag.Value { return (*textValue)(p) }

type textValue string

func (t *textValue) Set(v string) error { *t = textValue(v); return nil }
func (t *textValue) String() string     { return string(*t) }
func (t *textValue) Type() string       { return "string" }

// File is the flag value of a local file or directory that a run opens as it
// is typed: a URL, or what was meant for one, is refused, as CheckLocal does,
// with whatever secret it holds. Its flag is ShownPlace.
func File(p *string) pflag.Value { return (*fileValue)(p) }

type fileValue string

func (t *fileValue) Set(v string) error {
	if err := urlForPath(v); err != nil {
		return err
	}
	*t = fileValue(v)
	return nil
}
func (t *fileValue) String() string { return string(*t) }
func (t *fileValue) Type() string   { return "string" }

// What the help of every flag with a Duration or a DurationOrOff value says of it.
const (
	DurationUnits      = " Units: w, d, h, m, s, ms, us and ns."
	DurationOrOffUnits = DurationUnits + " A bare 0, and no other zero, turns it off."
)

// Duration is a duration flag value (units.ParseTimeout), above zero.
func Duration(p *time.Duration) pflag.Value { return &durationValue{p, false} }

// DurationOrOff is Duration for a flag whose help says what 0 does, which
// turns it off: a bare 0 is taken too.
func DurationOrOff(p *time.Duration) pflag.Value { return &durationValue{p, true} }

type durationValue struct {
	p   *time.Duration
	off bool // 0 is taken
}

func (d *durationValue) Set(v string) error {
	if d.off && v == "0" {
		*d.p = 0
		return nil
	}
	x, err := units.ParseTimeout(v)
	switch {
	case err != nil && d.off:
		return fmt.Errorf("%w; 0 turns it off", err)
	case err != nil:
		return err
	}
	*d.p = x
	return nil
}
func (d *durationValue) String() string { return units.FormatDuration(*d.p) }
func (d *durationValue) Type() string   { return "duration" }

// Size is a flag value of a number of bytes (units.ParseSize), such as
// 64MiB, of at least min (0 where 0 is documented, 1 for one that must be
// positive).
func Size(p *int64, min int64) pflag.Value { return &sizeValue{p, min} }

type sizeValue struct {
	p   *int64
	min int64
}

func (s *sizeValue) Set(v string) error {
	n, _, err := units.ParseSize(v)
	if err != nil {
		return err
	}
	if n < s.min {
		return errors.New("want a size above 0, such as 64MiB")
	}
	*s.p = n
	return nil
}
func (s *sizeValue) String() string { return strconv.FormatInt(*s.p, 10) }
func (s *sizeValue) Type() string   { return "size" }

// Count is a whole-number flag value of at least min (0 where 0 is
// documented, 1 for a count that must be positive).
func Count(p *int, min int) pflag.Value { return &countValue{p, min} }

// Count64 is Count for an int64.
func Count64(p *int64, min int64) pflag.Value { return &count64Value{p, min} }

type countValue struct {
	p   *int
	min int
}

func (c *countValue) Set(v string) error {
	n, err := strconv.Atoi(v)
	if err != nil || n < c.min {
		return wantCount(c.min)
	}
	*c.p = n
	return nil
}
func (c *countValue) String() string { return strconv.Itoa(*c.p) }
func (c *countValue) Type() string   { return "int" }

type count64Value struct {
	p   *int64
	min int64
}

func (c *count64Value) Set(v string) error {
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < c.min {
		return wantCount(int(c.min))
	}
	*c.p = n
	return nil
}
func (c *count64Value) String() string { return strconv.FormatInt(*c.p, 10) }
func (c *count64Value) Type() string   { return "int" }

func wantCount(min int) error {
	if min > 0 {
		return fmt.Errorf("want a whole number of at least %d", min)
	}
	return errors.New("want a whole number, 0 or more")
}

// Counter is a flag counted each time it is given (-v -v, -vv).
func Counter(p *int) pflag.Value { return (*counterValue)(p) }

type counterValue int

func (c *counterValue) Set(v string) error {
	b, err := strconv.ParseBool(v)
	if err != nil {
		return errors.New("takes no value")
	}
	if b {
		*c++
	}
	return nil
}
func (c *counterValue) String() string { return strconv.Itoa(int(*c)) }
func (c *counterValue) Type() string   { return "count" }

// Func is a flag value that calls set with each value given.
func Func(set func(string) error) pflag.Value { return funcValue(set) }

type funcValue func(string) error

func (f funcValue) Set(v string) error { return f(v) }
func (f funcValue) String() string     { return "" }
func (f funcValue) Type() string       { return "string" }
