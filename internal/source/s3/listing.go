// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"errors"
	"fmt"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange"
)

// r2Endpoint reports whether endpoint is a Cloudflare R2 S3 endpoint: its
// parsed host name ends in .r2.cloudflarestorage.com, in any case. R2's
// ListObjectsV2 does not list keys in byte order (a key that is a proper
// prefix of others sorts among them, and keys sort by their Unicode NFC
// form), and its start-after seeks in that order, so the range engine can
// miss keys there without an error. No request is made.
func r2Endpoint(endpoint string) bool { return source.CloudflareR2(endpoint) }

// r2 reports whether the bucket is on Cloudflare R2: Options.Compat says
// so, or its endpoint's host does (which --s3-compat s3 does not unsay
// for the warning of a range listing there).
func (o *Options) r2() bool {
	s, _ := o.store()
	return s == CompatR2 || r2Endpoint(o.endpoint())
}

// Listing is how a bucket is listed (Options.Listing, --s3-listing).
type Listing string

// The listings.
const (
	// ListingAuto is the range engine, except on a Cloudflare R2 endpoint
	// (r2Endpoint), which does not list in byte order: ListingTree there.
	ListingAuto Listing = "auto"
	// ListingRange is the range engine: key ranges listed in parallel
	// from start keys, which needs pages in byte order.
	ListingRange Listing = "range"
	// ListingTree is the folder walk (OpenedTree): each folder listed with
	// delimiter '/' by continuation tokens only, read whole and sorted.
	ListingTree Listing = "tree"
)

// ParseListing is the listing s names: auto, range or tree.
func ParseListing(s string) (Listing, error) {
	switch l := Listing(s); l {
	case ListingAuto, ListingRange, ListingTree:
		return l, nil
	}
	return "", errors.New("want auto, range or tree")
}

// The listing's engagement reasons (Stats.ListingReason).
const (
	reasonDefault       = "default_range"  // ListingAuto on a store that is not R2: the range engine
	reasonR2Endpoint    = "r2_endpoint"    // ListingAuto on an R2 endpoint: the folder walk
	reasonR2Compat      = "r2_compat"      // ListingAuto with CompatR2 given: the folder walk
	reasonExplicitRange = "explicit_range" // ListingRange
	reasonExplicitTree  = "explicit_tree"  // ListingTree
)

// DiagRangeCommand is the command that lists Cloudflare R2 by key ranges,
// for an experiment (Options.RangeOnR2): the refusals elsewhere name it.
const DiagRangeCommand = "swath diag list --s3-listing range"

// Notices of the listing's choice (Options.Warn).
const (
	r2Notice       = "Cloudflare R2 does not list keys in byte order: listing folder by folder (--s3-listing tree), each folder read whole and sorted"
	r2RangeWarning = "--s3-listing range on Cloudflare R2, which does not list keys in byte order: listing by key ranges can miss keys there without an error (--s3-listing tree lists folder by folder)"
	r2RangeRefusal = "--s3-listing range is refused on Cloudflare R2, which does not list keys in byte order: listing by key ranges can miss keys there without an error. --s3-listing tree, the default there, lists folder by folder; " + DiagRangeCommand + " lists by key ranges, for an experiment"
)

// listing is how opt lists: the folder walk (tree) or the range engine,
// and why. ListingAuto follows the store (Options.store): the folder walk
// on Cloudflare R2, named by Options.Compat or read from the endpoint
// (Options.Endpoint, or the route a supplied client names, Routed), the
// range engine on any other. A supplied client that names no route, with
// no Endpoint and no Compat, gives nothing to read, and lists by key
// ranges: ask for CompatR2 or ListingTree to walk folders through it.
func (o *Options) listing() (tree bool, reason string, err error) {
	switch l := o.Listing; l {
	case ListingAuto, "":
		switch s, err := o.store(); {
		case err != nil:
			return false, "", err
		case s == CompatR2 && o.Compat == CompatR2:
			return true, reasonR2Compat, nil
		case s == CompatR2:
			return true, reasonR2Endpoint, nil
		case source.S3CompatConflictOnR2(string(s), o.endpoint()) && !o.RangeOnR2:
			// An R2 host given another store (--s3-compat s3 or b2), which
			// auto would list by key ranges: allowing for no difference
			// does not make R2's order byte order.
			return false, "", source.Unsupported(fmt.Errorf("--s3-compat %s on Cloudflare R2 lists by key ranges, which R2's "+
				"order can miss keys in without an error: give --s3-listing tree to list folder by folder (%s lists by key ranges, for an experiment)", s, DiagRangeCommand))
		}
		return false, reasonDefault, nil
	case ListingRange:
		if o.r2() && !o.RangeOnR2 {
			return false, "", source.Unsupported(errors.New(r2RangeRefusal))
		}
		return false, reasonExplicitRange, nil
	case ListingTree:
		return true, reasonExplicitTree, nil
	default:
		return false, "", fmt.Errorf("s3: unknown listing %q (auto, range or tree)", l)
	}
}

// r2Reason reports whether reason is the folder walk chosen for R2.
func r2Reason(reason string) bool { return reason == reasonR2Endpoint || reason == reasonR2Compat }

// warnListing tells the user of the listing's choice where it matters: the
// folder walk chosen for R2, or the range engine forced on it.
func (o *Options) warnListing(tree bool, reason string) {
	switch {
	case o.Warn == nil:
	case tree && r2Reason(reason):
		o.Warn(source.WarnTreeListing, r2Notice)
	case !tree && o.r2():
		o.Warn(source.WarnUnorderedRange, r2RangeWarning)
	}
}

// endpoint is where requests go, for choosing the listing: a supplied
// Routed client's route for the bucket, since requests go through that
// client whatever Endpoint says (connect); else the endpoint given, which
// is the built-in client's, and all there is to read for a supplied
// client that names no route.
func (o *Options) endpoint() string {
	if r, ok := o.Client.(Routed); ok {
		if route := r.Route(o.Bucket); route != "" {
			return route
		}
	}
	return o.Endpoint
}

// errTreeOpen: a folder-walk listing asked of the range engine's
// constructors (New, NewVersions), which a library caller opens with Open.
var errTreeOpen = errors.New("s3: this listing is a folder walk (Options.Listing, or an R2 endpoint): open it with Open")

// treeRefusal is why the folder walk cannot serve opt: a range-engine
// control or a versions listing given with it, or nil. On R2, where
// --s3-listing range is refused, the way to key ranges is swath diag,
// whether the walk was chosen for R2 or asked for.
func treeRefusal(opt *Options, reason string) error {
	why, ranges := "--s3-listing tree walks folders", "--s3-listing range"
	if r2Reason(reason) {
		why = "on Cloudflare R2 the listing walks folders (--s3-listing tree), since R2 does not list keys in byte order"
	}
	if r2Reason(reason) || opt.r2() {
		ranges = DiagRangeCommand
	}
	control := ""
	switch p := opt.Policy; {
	case opt.AllVersions:
		return source.Unsupported(fmt.Errorf("--all-versions lists with ListObjectVersions, by key ranges, and %s, which lists current objects only (%s lists versions, at the risk of missing keys where the store does not list in byte order)", why, ranges))
	case p.Sequential:
		control = "--sequential"
	case p.MaxKeys != 0:
		control = "--max-keys"
	case p.SlowSplit:
		control = "--slow-split"
	case p.Structure == keyrange.StructureOn:
		control = "--structure=on"
	case p.TilePages != 0:
		control = "--seed-from-tile-pages"
	case p.WindowRows != 0:
		control = "--seed-from-window-rows"
	default:
		return nil
	}
	return source.Unsupported(fmt.Errorf("%s is an option of the listing by key ranges, and %s: give %s to list by key ranges", control, why, ranges))
}
