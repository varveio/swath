// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package listing

// PageRequest asks for the next children of a prefix: one level, with "/"
// as the only delimiter.
type PageRequest struct {
	// Prefix is the parent: the children are the keys that begin with it.
	// On an object store it is any key prefix; on a local source it is
	// empty, for the root, or a directory's key.
	Prefix []byte
	// Token continues the level after an earlier page: that page's Next,
	// unchanged. Empty starts the level, unless After is set. A token is
	// opaque and versioned: it carries the backend's resume state, the last
	// key returned, and a fingerprint of the source (an inventory's manifest
	// digest) and of Prefix. A token that does not match them is
	// ErrInvalidToken, refused before any request. Limit may change from
	// page to page. Tokens are not signed; a caller that hands them to
	// others signs its own.
	Token string
	// After, when not empty, starts the page after the child with this key, for
	// a caller that cannot keep a Token: past everything under it when it ends
	// in "/". The child need not exist, but the key must have a child's form:
	// Prefix, then one name, which a "/" may end. On a tree the name is not
	// empty, on an object store the key is UTF-8, and neither holds a NUL. Any
	// other key, and After with a Token, are ErrInvalidRequest. Unlike a Token
	// it is bound to no inventory. The page has no Self. A live source refuses
	// any After without a Token as ErrUnsupported and does not judge the key.
	After []byte
	// OmitValues lists an inventory's keys and kinds alone: the other columns
	// are neither read nor checked, and the values they hold are nil. Children,
	// Selfs, SubtreeEntries and tokens are the same as without it, so a level
	// may be paged with it and without it by turns. A live source may still
	// return values.
	OmitValues bool
	// Limit is the most children the page returns. It must be positive.
	// The page's Self, the entry at exactly Prefix, is not a child and
	// does not count. A page may hold fewer: a store's own answer may be
	// short, and on an object store the page that holds Self may hold one
	// child fewer, since the store's page size counts it.
	Limit int
}

// Page is one page of a prefix's children. Entries are sorted by Key in
// unsigned byte order, with the "/" already on directories and prefixes,
// so a directory "a/" sorts after a file "a.txt"; every key sorts after
// the last key of every earlier page of the level. A backend checks each
// page before returning it: every key begins with the prefix, names exactly
// one child, is not empty after the prefix, holds no NUL, is valid UTF-8 on
// an object store, and sorts after the key before it, across pages too. A
// continuation token from the store that repeats the one sent is refused when
// the page would go on to it. A page that breaks these is ErrInvalidPage.
// One exception: an object inventory opened without Dataset.CheckSchema,
// whose key column is not declared as text, can return a key that is not
// UTF-8. Next continues after it; PageRequest.After refuses it. Live paging
// is a traversal, not a snapshot; an inventory's pages read one immutable
// dataset.
type Page struct {
	// Entries are the children, at most the request's Limit. A child
	// object-store prefix is a KindPrefix entry; an object at exactly a
	// child's key comes back inside that child's own level, as its Self,
	// and on an inventory as the child's Entry.Self too.
	Entries []Entry
	// Self is the parent's own entry, not a child's (Entry.Self): the one
	// whose key is exactly the request's Prefix, such as an object "a/" in
	// the level of "a/", on the one page of the level that returns it; it
	// never comes back as a child with an empty name. A nil Self proves
	// nothing about that key: Lookup answers it.
	Self *Entry
	// Next continues the level: pass it as the next request's Token. A
	// page may be short or empty and still carry one. An empty Next ends
	// the level.
	Next string
	// Evidence says where the page came from.
	Evidence Evidence
}
