// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package view answers the questions of package listing (Page, Lookup,
// Walk, Scan and Summarize) from one opened swath dataset: an inventory. It
// plans and checks the questions, and SeekParquet executes them
// (Dataset.List, Rows, Plan, Scan and FoldRows); it reads a row's columns into the
// common listing.Entry, with nil for every value the row does not hold.
// OpenDir opens a dataset directory at its current snapshot (following
// CURRENT, as reader.OpenDir does) in one call; Open takes a
// reader.Dataset the caller opened.
//
// The API is experimental: it may change in any release.
//
// # Evidence
//
// Every answer's Evidence comes from the manifest and is never wider than
// it: the acquisition interval is the listing's start and finish, each as
// the manifest records it, and its Scope is the listing's prefix scope, or
// a question's own inside a refreshed range (below); a question outside
// the listing's scope is unknown (ErrOutOfScope), never absent. Unlocated
// is the manifest's count of unreadable entries only when the listing
// reached the end of its scope and records no filter and no exclusion;
// otherwise it is nil, as it is for a dataset made from a store's report
// (reader.Metadata.Origin, reader.Coverage.Consistency), which can lack
// objects the store held. A key is proven absent only when Unlocated is 0 or
// refreshed ranges prove it (below), never at or under a local entry of
// unknown kind (listing.KindUnknown), which may be a directory the listing
// did not read, never below a symbolic link, which no listing follows (unknown,
// with listing.ErrNotDirectory as the Reason), and only as of the reads
// the Evidence dates.
//
// A refreshed snapshot of a dataset records key ranges a program listed
// again (reader.Metadata.RefreshedRanges). Its answers are dated by the oldest
// window among the listing's, when the answer reads a key outside every
// refreshed range, and those of the refreshed ranges it reads, a range
// with no rows included: a Lookup reads its key's names ("a" and "a/"), a
// Page, Walk or Scan its prefix's keys, a Summarize each target's names and
// subtree. Each TargetSummary's Evidence covers its target's reads; the
// call's Evidence covers every target's reads. An unknown time is older
// than any. Page tokens are bound to the
// dataset's manifest.json (reader.Metadata.InitialManifestSHA256), so a
// token continues by key at a later snapshot of the same dataset; each
// page's Evidence is that of the snapshot it was read from.
//
// A refreshed range that is not partial is a complete read of its keys,
// which its writer records only for a read that left nothing unread,
// unfiltered or excluded there; a range with no rows proves its keys
// absent, whatever the listing missed elsewhere. So where the listing proves nothing
// absent, the refreshed ranges prove a question that they hold whole,
// with the names on the way to it, whose rows the answer consults ("a"
// and "a/b" for "a/b/c"). A Lookup of a key K, and a Summarize target
// that is not a subtree, ask about K's names alone: "f" and "f/" for "f",
// both of which a refresh of "f/" restates, and not "f.txt". A Page,
// Walk or Scan of a prefix K, a subtree target K, and the Summarize's Evidence,
// for K the longest common prefix of the targets' keys, ask about every
// key that begins with K. Such a question is proven: a missing name or
// directory is absent or ErrNotFound, and a walk or target complete. Its
// Evidence has Scope K and Unlocated 0 when the refreshed ranges hold
// every key that begins with K, as for a Page, Walk, Scan or subtree; a Lookup
// of "f" proven by its names alone keeps the listing's Scope and
// Unlocated, since Scope is a prefix and "f.txt" begins with "f", and is
// dated by the refresh. A question that reaches a key outside them keeps
// the listing's Scope and Unlocated, and is proven only where the listing
// proves absence, when every answer keeps its Evidence's Scope and
// Unlocated.
//
// The listing's own gaps are located when its manifest records the place
// of each (reader.Coverage.Unread, Located): its evidence's Unlocated is
// then 0, and its places leave out the keys no refreshed range holds, as
// a range's places leave out its own; otherwise they are a count alone.
// A partial refreshed range
// (reader.RefreshedRange.Partial) locates its read's: a place it records
// leaves out every key of the range at or under it, so a question about
// such a key is not proven, and a Lookup or Summarize target is unknown
// with the place's class as its Reason. The place's own key is present
// when the inventory has its row, as a directory its parent listed does.
// A Walk hands the places that bear on its prefix on as listing.Unread
// after its entries, and a Scan on the page that ends it. A range that records its places by a count alone
// proves none of its keys, and leaves an answer that reads it, or keeps a
// scope that holds it, with an unknown Unlocated. Gaps lists the places
// for a question without reading rows. A Summarize target is complete
// only when its question is proven, as above.
//
// # Keys
//
// An object store's prefix and subtree key may be any key prefix. A
// hierarchical inventory's (swath/local-entries/v1, swath/hdfs-entries/v1
// and swath/external-entries/v1) is empty, the inventory's own prefix scope
// (for a non-directory scope such as an external import with --prefix), or
// a directory's key ending in "/". Such an inventory holds no row for its
// root, and the view invents none. A key without a trailing "/" names an
// exact entry first, or a directory when no exact entry has that key:
// Lookup answers "a" with file "a" when both "a" and "a/" exist, and with
// directory "a/" when only "a/" exists. Explicit directories have rows of
// their own (present when empty); in an external listing an implicit parent
// directory without a row appears as a KindDir child in Page from its
// descendants' keys, while Lookup reports only rows present at the key.
//
// # What the view checks
//
// Open reads nothing: it refuses an inventory of versions, whose keys
// repeat (listing.ErrUnsupported), and one whose manifest records no scope.
// It does not check every part's columns: an application that admits an
// inventory runs reader.Dataset.CheckSchema first. Every value the view
// reads is checked as it is read: a column a part lacks or holds with
// another physical type, a negative size, a kind the schema does not
// write, or a directory whose key does not end in "/" (and the reverse)
// is a *reader.SemanticError, and it, a key holding a NUL byte, which no
// listing key may hold, and any data SeekParquet refuses are
// listing.ErrInvalidPage. Summarize checks the
// keys it reads to locate a target, and the target's own entry, as a listing
// does. The count of the entries under a subtree target checks the values it
// sums and, unless SummaryOptions.TrustKeyOrder skips them, the order and form
// of every key and the bounds its page declares.
//
// # Errors
//
// A call that fails returns an error of a class of package listing, with
// the cause wrapped beside it: data the reader refuses is
// listing.ErrInvalidPage, a refused access (fs.ErrPermission, a store's 401 or 403) listing.ErrAuth,
// a feature or limit SeekParquet does not support listing.ErrUnsupported,
// and any other failure to read the dataset, an I/O or network error
// past the storage's retries, listing.ErrUnavailable. A context's error
// is returned as it is, and so is an error of a Walk's emit.
package view
