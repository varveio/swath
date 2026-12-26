// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package listing

// WalkRequest asks for every entry at or under a prefix.
type WalkRequest struct {
	// Prefix is the walk's scope: the keys that begin with it, its own
	// entry included when it exists. On an object store it is any key
	// prefix; on a local source it is empty, for the root, or a
	// directory's key.
	Prefix []byte
	// Workers is how many requests or directory reads run at once; zero
	// selects the backend's default. One selects the sequential mode: one
	// serial request chain, never split, the reference a parallel walk is
	// checked against. More workers spread a walk only when its scope is
	// larger than a page.
	Workers int
	// RequeueExhausted asks an object store's page whose client retries
	// are spent again, after a backoff, for as long as the walk's context
	// lives, instead of ending the walk with ErrUnavailable: for a caller
	// whose context carries its own deadline. A page whose answers do not
	// parse still ends the walk so once it has spent them five times. A
	// local walk has no retries and ignores it.
	RequeueExhausted bool
	// ConcurrentEmit says emit is safe for concurrent use: a backend that
	// scans in parallel may call it from its scanning goroutines, several
	// at a time, so that a caller can do its work on each batch in place
	// instead of copying it out. Each batch is still valid only until the
	// call that received it returns, and batches still come in no order.
	// After a call returns an error the walk stops calling emit, though
	// calls already under way, or starting at that moment, still run, and
	// Walk returns the first error unchanged. A panic in emit is then on a
	// goroutine of the walk, which the caller of Walk cannot recover. An
	// inventory's parallel walk does so; a live source and a walk of one
	// worker ignore it.
	ConcurrentEmit bool
}

// WalkBatch is one delivery of a walk to its emit callback. A backend
// calls emit from one goroutine, one batch at a time, in no order, unless
// the request sets ConcurrentEmit. A batch and every slice and value it
// reaches belong to the backend and are valid only until emit returns:
// copy what you keep. A slow emit blocks the
// walk's workers once the backend's queue is full; that is the walk's
// backpressure. An error from emit stops the walk: the workers are
// cancelled, the rest of the batch and anything queued are discarded, and
// Walk returns that error unchanged, never a short success.
type WalkBatch struct {
	// Entries are entries at or under the walk's prefix. Each is delivered
	// exactly once in the walk. A live source checks every entry's scope,
	// its key's lack of NUL, and an Object's or File's size before it
	// reaches emit.
	Entries []Entry
	// Unread are places the walk could not read and went on past, handed
	// on as the walk meets them; the walk keeps none of them.
	Unread []Unread
}

// WalkSummary is how a walk ended. Walk returns it with its error too: a
// walk that failed, or whose ctx ended, did not finish, and its Entries
// and Unread count what it handed to emit before it stopped. A walk
// finished when it returned no error.
type WalkSummary struct {
	// Entries counts the entries handed to emit.
	Entries int64
	// Unread counts the Unread handed to emit.
	Unread int64
	// Complete says the walk read every entry under its prefix: it
	// finished, handed on no Unread, and its source has no unlocated gap
	// (Evidence.Unlocated is 0), which over an inventory is the
	// inventory's coverage being complete.
	Complete bool
	// Evidence says where the entries came from.
	Evidence Evidence
	// Namespace is the namespace the Azure storage account told a live
	// source's walk it has, also when the walk then failed. It is "" for
	// any other source, when the account did not tell, and for a walk of an
	// inventory, whose metadata has it (reader.SourceInfo).
	Namespace Namespace
}

// Namespace is how an Azure storage account keeps its blobs' names.
type Namespace string

const (
	// NamespaceFlat is a namespace of keys alone: a '/' in one means nothing
	// to the store.
	NamespaceFlat Namespace = "flat"
	// NamespaceHierarchical is Data Lake Storage Gen2's, whose directories
	// exist apart from the files in them: a listing has a row for each, its
	// key ending in '/'.
	NamespaceHierarchical Namespace = "hierarchical"
)
