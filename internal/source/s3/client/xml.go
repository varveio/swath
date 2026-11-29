// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
	"unsafe"

	"github.com/varveio/swath/internal/source/objhttp"
)

// The ListObjectsV2 and ListObjectVersions parser is a hand-rolled scanner
// over the whole response body. It allocates per page, not per object: values are collected in a
// pooled scratch arena, and every string of a page (keys, ETags, owner,
// checksum fields, the continuation token) is a substring of one
// exact-size copy of it made for that page, and repeated values
// (storage class, owner, checksum fields, version IDs) share one copy. It follows
// encoding/xml's semantics for what S3 sends: element local names,
// character data with the five predefined entities and character
// references, CDATA, comments and processing instructions, \r\n
// normalisation, child elements of a scalar skipped, the last occurrence of
// a scalar winning. The fuzz tests hold it to encoding/xml: whenever
// encoding/xml accepts a document this parser returns the same page. It is
// more lenient on malformed input (it does not validate UTF-8 or names).

type span struct{ off, n uint32 }

type objSpan struct {
	key, etag, class, ownerID, ownerName, algo, ctype span
	size, mtime                                       int64
	hasAlgo, sized                                    bool
	// ListObjectVersions only.
	vid                  span
	latest, deleteMarker bool
}

type parser struct {
	b        []byte
	i        int
	arena    []byte
	tmp      []byte
	objs     []objSpan
	prefixes []span
	versions bool // a ListVersionsResult: entries also carry VersionId and IsLatest

	truncated bool
	token     span
	encoding  span

	// ListObjectVersions only.
	nextKey, nextVID span
}

const (
	tEnd = iota + 1
	tStart
)

func syntax(format string, a ...any) error {
	return fmt.Errorf("%w: %s", objhttp.ErrSyntax, fmt.Sprintf(format, a...))
}

// reset starts a parse of body, keeping the scratch buffers.
func (p *parser) reset(body []byte, versions bool) {
	*p = parser{b: body, tmp: p.tmp[:0], arena: p.arena[:0], objs: p.objs[:0], prefixes: p.prefixes[:0], versions: versions}
}

// parsers keeps parsers' scratch buffers between pages.
var parsers sync.Pool // *parser

// parseList parses a ListObjectsV2 response body (a ListBucketResult) with
// the scanner. A body that does not parse is objhttp.ErrSyntax.
func parseList(body []byte) (*Page, error) { return pooled(body, (*parser).parseList) }

// parseVersions parses a ListObjectVersions response body (a
// ListVersionsResult) with the scanner, then checks the page
// (VersionPage.Validate).
func parseVersions(body []byte) (*VersionPage, error) { return pooled(body, (*parser).parseVersions) }

// pooled runs parse on body with a pooled parser.
func pooled[T any](body []byte, parse func(*parser, []byte) (*T, error)) (*T, error) {
	p, _ := parsers.Get().(*parser)
	if p == nil {
		p = new(parser)
	}
	defer parsers.Put(p)
	return parse(p, body)
}

// parseList parses a ListBucketResult document.
func (p *parser) parseList(body []byte) (*Page, error) {
	p.reset(body, false)
	name, empty, err := p.root()
	if err != nil {
		return nil, err
	}
	if string(local(name)) != "ListBucketResult" {
		return nil, syntax("root element <%s>, want <ListBucketResult>", name)
	}
	if !empty {
		if err := p.listBody(name); err != nil {
			return nil, err
		}
	}
	return p.finish()
}

// parseVersions parses a ListVersionsResult document: its <Version> and
// <DeleteMarker> entries in one slice, in wire order. A truncated page
// without a NextKeyMarker is an invalid page: nothing says where the
// listing continues.
func (p *parser) parseVersions(body []byte) (*VersionPage, error) {
	p.reset(body, true)
	name, empty, err := p.root()
	if err != nil {
		return nil, err
	}
	if string(local(name)) != "ListVersionsResult" {
		return nil, syntax("root element <%s>, want <ListVersionsResult>", name)
	}
	if !empty {
		if err := p.versionsBody(name); err != nil {
			return nil, err
		}
	}
	pg, err := p.finishVersions()
	if err != nil {
		return nil, err
	}
	if err := pg.Validate(); err != nil {
		return nil, err
	}
	return pg, nil
}

// root skips the prolog (anything before the first start tag) and returns
// the root element's name.
func (p *parser) root() (name []byte, empty bool, err error) {
	k, name, empty, err := p.next()
	switch {
	case err != nil:
		return nil, false, err
	case k != tStart:
		return nil, false, syntax("end tag </%s> before the root element", name)
	}
	return name, empty, nil
}

func (p *parser) listBody(self []byte) error {
	for {
		k, name, empty, err := p.next()
		if err != nil {
			return err
		}
		if k == tEnd {
			return p.closes(self, name)
		}
		switch string(local(name)) {
		case "Contents":
			if err := p.entry(name, empty, false); err != nil {
				return err
			}
		case "CommonPrefixes", "IsTruncated", "EncodingType":
			if err := p.common(name, empty); err != nil {
				return err
			}
		case "NextContinuationToken":
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			p.token = p.store(t)
		case "KeyCount":
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			if _, err := parseInt(t); err != nil {
				return err
			}
		default:
			if err := p.skip(name, empty); err != nil {
				return err
			}
		}
	}
}

func (p *parser) versionsBody(self []byte) error {
	for {
		k, name, empty, err := p.next()
		if err != nil {
			return err
		}
		if k == tEnd {
			return p.closes(self, name)
		}
		var s *span
		switch string(local(name)) {
		case "Version", "DeleteMarker":
			if err := p.entry(name, empty, string(local(name)) == "DeleteMarker"); err != nil {
				return err
			}
			continue
		case "CommonPrefixes", "IsTruncated", "EncodingType":
			if err := p.common(name, empty); err != nil {
				return err
			}
			continue
		case "NextKeyMarker":
			s = &p.nextKey
		case "NextVersionIdMarker":
			s = &p.nextVID
		default: // the echoes (Prefix, KeyMarker) too: nothing reads them
			if err := p.skip(name, empty); err != nil {
				return err
			}
			continue
		}
		t, err := p.scalar(name, empty)
		if err != nil {
			return err
		}
		*s = p.store(t)
	}
}

// entry appends one <Contents>, <Version> or <DeleteMarker> entry.
func (p *parser) entry(name []byte, empty, deleteMarker bool) error {
	p.objs = append(p.objs, objSpan{deleteMarker: deleteMarker})
	if empty {
		return nil
	}
	return p.contents(name, len(p.objs)-1)
}

// common reads an element both listings share: CommonPrefixes,
// IsTruncated or EncodingType.
func (p *parser) common(name []byte, empty bool) error {
	if string(local(name)) == "CommonPrefixes" {
		p.prefixes = append(p.prefixes, span{})
		if empty {
			return nil
		}
		return p.commonPrefix(name, &p.prefixes[len(p.prefixes)-1])
	}
	t, err := p.scalar(name, empty)
	if err != nil {
		return err
	}
	if string(local(name)) == "EncodingType" {
		p.encoding = p.store(t)
		return nil
	}
	p.truncated, err = parseBool(t)
	return err
}

func (p *parser) contents(self []byte, i int) error {
	for {
		k, name, empty, err := p.next()
		if err != nil {
			return err
		}
		if k == tEnd {
			return p.closes(self, name)
		}
		o := &p.objs[i]
		field := string(local(name))
		if !p.versions && (field == "VersionId" || field == "IsLatest") {
			field = "" // not ListObjectsV2's: skipped
		}
		switch field {
		case "VersionId":
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			// Kept verbatim (never URL-decoded); "null" repeats on every
			// entry of an unversioned bucket, so it is shared.
			o.vid = p.shared(t, i, func(o *objSpan) span { return o.vid })
		case "IsLatest":
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			if o.latest, err = parseBool(t); err != nil {
				return err
			}
		case "Key":
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			o.key = p.store(t)
		case "ETag":
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			o.etag = p.store(t)
		case "Size":
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			if o.size, err = parseInt(t); err != nil {
				return err
			}
			o.sized = true
		case "LastModified":
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			if o.mtime, err = parseTime(t); err != nil {
				return err
			}
		case "StorageClass":
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			o.class = p.shared(t, i, func(o *objSpan) span { return o.class })
		case "ChecksumAlgorithm":
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			if !o.hasAlgo {
				o.algo, o.hasAlgo = p.shared(t, i, func(o *objSpan) span { return o.algo }), true
			}
		case "ChecksumType":
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			o.ctype = p.shared(t, i, func(o *objSpan) span { return o.ctype })
		case "Owner":
			if !empty {
				if err := p.owner(name, i); err != nil {
					return err
				}
			}
		default: // RestoreStatus and anything newer
			if err := p.skip(name, empty); err != nil {
				return err
			}
		}
	}
}

func (p *parser) owner(self []byte, i int) error {
	for {
		k, name, empty, err := p.next()
		if err != nil {
			return err
		}
		if k == tEnd {
			return p.closes(self, name)
		}
		switch string(local(name)) {
		case "ID":
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			p.objs[i].ownerID = p.shared(t, i, func(o *objSpan) span { return o.ownerID })
		case "DisplayName":
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			p.objs[i].ownerName = p.shared(t, i, func(o *objSpan) span { return o.ownerName })
		default:
			if err := p.skip(name, empty); err != nil {
				return err
			}
		}
	}
}

func (p *parser) commonPrefix(self []byte, s *span) error {
	for {
		k, name, empty, err := p.next()
		if err != nil {
			return err
		}
		if k == tEnd {
			return p.closes(self, name)
		}
		if string(local(name)) == "Prefix" {
			t, err := p.scalar(name, empty)
			if err != nil {
				return err
			}
			*s = p.store(t)
		} else if err := p.skip(name, empty); err != nil {
			return err
		}
	}
}

// store copies t into the arena.
func (p *parser) store(t []byte) span {
	s := span{uint32(len(p.arena)), uint32(len(t))}
	p.arena = append(p.arena, t...)
	return s
}

// shared stores t, reusing the previous object's copy when it is equal:
// storage class, owner and checksum fields repeat across a page.
func (p *parser) shared(t []byte, i int, field func(*objSpan) span) span {
	if i > 0 {
		if s := field(&p.objs[i-1]); int(s.n) == len(t) && bytes.Equal(p.arena[s.off:s.off+s.n], t) {
			return s
		}
	}
	return p.store(t)
}

// decode URL-decodes keys and prefixes when the response says
// encoding-type=url, once and in place (decoding only shrinks).
func (p *parser) decode() error {
	if p.text(p.encoding) != "url" {
		return nil
	}
	for i := range p.objs {
		if err := p.unescape(&p.objs[i].key); err != nil {
			return err
		}
	}
	for i := range p.prefixes {
		if err := p.unescape(&p.prefixes[i]); err != nil {
			return err
		}
	}
	return nil
}

// own makes the page's arena: the pooled scratch arena is copied to one
// sized exactly (rows hold it until they are encoded, so slack would be
// retained too). The returned function gives the scratch back to the
// parser once the page's strings are taken.
func (p *parser) own() (release func()) {
	scratch := p.arena
	p.arena = make([]byte, len(scratch))
	copy(p.arena, scratch)
	return func() { p.arena, p.b = scratch[:0], nil }
}

// object is an entry's ListObjectsV2 fields.
func (p *parser) object(s *objSpan) Object {
	return Object{Key: p.text(s.key), ETag: p.text(s.etag), StorageClass: p.text(s.class),
		OwnerID: p.text(s.ownerID), OwnerDisplayName: p.text(s.ownerName),
		ChecksumAlgorithm: p.text(s.algo), ChecksumType: p.text(s.ctype), Size: s.size, NoSize: !s.sized && !p.versions, Mtime: s.mtime}
}

// prefixStrings is the page's common prefixes, or nil.
func (p *parser) prefixStrings() []string {
	if len(p.prefixes) == 0 {
		return nil
	}
	out := make([]string, len(p.prefixes))
	for i, s := range p.prefixes {
		out[i] = p.text(s)
	}
	return out
}

// finish turns a ListBucketResult's spans into its page.
func (p *parser) finish() (*Page, error) {
	if err := p.decode(); err != nil {
		return nil, err
	}
	defer p.own()()
	pg := &Page{IsTruncated: p.truncated, NextContinuationToken: p.text(p.token), Retained: len(p.arena)}
	pg.Contents = make([]Object, len(p.objs))
	for i := range p.objs {
		pg.Contents[i] = p.object(&p.objs[i])
	}
	pg.CommonPrefixes = p.prefixStrings()
	return pg, nil
}

// finishVersions turns a ListVersionsResult's spans into its page. The
// NextKeyMarker is read by readMarker; version IDs and the
// NextVersionIdMarker are not encoded by S3 and are kept verbatim.
func (p *parser) finishVersions() (*VersionPage, error) {
	if err := p.decode(); err != nil {
		return nil, err
	}
	defer p.own()()
	pg := &VersionPage{IsTruncated: p.truncated, NextKeyMarker: p.text(p.nextKey), NextVersionIDMarker: p.text(p.nextVID)}
	pg.Versions = make([]Version, len(p.objs))
	for i := range p.objs {
		s := &p.objs[i]
		pg.Versions[i] = Version{Object: p.object(s), VersionID: p.text(s.vid), IsLatest: s.latest,
			DeleteMarker: s.deleteMarker}
	}
	pg.CommonPrefixes = p.prefixStrings()
	if p.text(p.encoding) == "url" {
		readMarker(pg)
	}
	return pg, nil
}

// readMarker reads the NextKeyMarker of a page sent with
// encoding-type=url. AWS, Ceph RGW, MinIO and s3proxy encode it as they
// encode keys (measured 2026-11-29), and it is decoded. LocalStack (3.8
// and 4.14) encodes <Key> but sends the marker as the key itself, so
// decoding it names another key: "p/a+b" becomes "p/a b", "p/a%41"
// becomes "p/aA", and "p/100%" does not decode at all.
//
// So the marker is taken as sent when it cannot have been encoded: it
// does not decode; or, as sent, it is the key of the entry the page's
// markers name and decoded it is not; or it holds a byte no URL encoding
// leaves raw (a control character, space, DEL or a byte above 0x7F).
// Otherwise it is decoded. A marker taken as sent that decoding would
// change sets MarkerAsSent.
func readMarker(pg *VersionPage) {
	sent := pg.NextKeyMarker
	dec, err := unescapeString(sent)
	switch {
	case err != nil:
	case dec == sent:
		return
	case pg.names(dec):
		pg.NextKeyMarker = dec
		return
	case !pg.names(sent) && !rawByte(sent):
		pg.NextKeyMarker = dec
		return
	}
	pg.MarkerAsSent = true
}

// names reports whether key is the entry the page's markers name: a
// version or delete marker of key with the NextVersionIdMarker, or, when
// there is none (the page ends at a common prefix), a common prefix.
func (pg *VersionPage) names(key string) bool {
	if pg.NextVersionIDMarker == "" {
		return slices.Contains(pg.CommonPrefixes, key)
	}
	for i := range pg.Versions {
		if v := &pg.Versions[i]; v.Key == key && v.VersionID == pg.NextVersionIDMarker {
			return true
		}
	}
	return false
}

// rawByte reports whether s holds a byte that URL encoding never leaves
// raw: a control character, space, DEL or a byte above 0x7F.
func rawByte(s string) bool {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c <= ' ' || c >= 0x7f {
			return true
		}
	}
	return false
}

// unescapeString is unescape on a copy of s.
func unescapeString(s string) (string, error) {
	if !strings.ContainsAny(s, "%+") {
		return s, nil
	}
	p := parser{arena: []byte(s)}
	sp := span{0, uint32(len(s))}
	if err := p.unescape(&sp); err != nil {
		return "", err
	}
	return string(p.arena[:sp.n]), nil
}

// text views an arena span as a string. In finish the arena is the page's
// own copy, never written again and never pooled.
func (p *parser) text(s span) string {
	if s.n == 0 {
		return ""
	}
	return unsafe.String(&p.arena[s.off], int(s.n))
}

// unescape percent-decodes a span in place with form semantics ('+' is a
// space), as the AWS SDKs decode encoding-type=url responses.
func (p *parser) unescape(s *span) error {
	b := p.arena[s.off : s.off+s.n]
	pct, plus := bytes.IndexByte(b, '%'), bytes.IndexByte(b, '+')
	if pct < 0 && plus < 0 {
		return nil
	}
	if plus < 0 {
		// Only escapes: the runs between them move as blocks.
		w := pct
		for r := pct; ; {
			if r+2 >= len(b) || !ishex(b[r+1]) || !ishex(b[r+2]) {
				return badEscape(b)
			}
			b[w] = unhex(b[r+1])<<4 | unhex(b[r+2])
			w, r = w+1, r+3
			n := bytes.IndexByte(b[r:], '%')
			if n < 0 {
				w += copy(b[w:], b[r:])
				break
			}
			w += copy(b[w:], b[r:r+n])
			r += n
		}
		s.n = uint32(w)
		return nil
	}
	w := 0
	for r := 0; r < len(b); r++ {
		switch c := b[r]; c {
		case '+':
			b[w] = ' '
		case '%':
			if r+2 >= len(b) || !ishex(b[r+1]) || !ishex(b[r+2]) {
				return badEscape(b)
			}
			b[w] = unhex(b[r+1])<<4 | unhex(b[r+2])
			r += 2
		default:
			b[w] = c
		}
		w++
	}
	s.n = uint32(w)
	return nil
}

// badEscape refuses a value that does not decode. The document parsed
// whole, so the store sent it so: an invalid page, which asking again
// would not change (a syntax error is retried, and the page asked again
// without end).
func badEscape(b []byte) error {
	return fmt.Errorf("%w: invalid URL escape in %q", objhttp.ErrInvalidPage, b)
}

func ishex(c byte) bool {
	return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F'
}

func unhex(c byte) byte {
	switch {
	case c <= '9':
		return c - '0'
	case c >= 'a':
		return c - 'a' + 10
	}
	return c - 'A' + 10
}

// local strips a namespace prefix.
func local(name []byte) []byte {
	if i := bytes.IndexByte(name, ':'); i >= 0 {
		return name[i+1:]
	}
	return name
}

func (p *parser) closes(self, end []byte) error {
	if !bytes.Equal(self, end) {
		return syntax("element <%s> closed by </%s>", self, end)
	}
	return nil
}

// next returns the next start or end tag, skipping character data,
// comments, CDATA, processing instructions and directives.
func (p *parser) next() (kind int, name []byte, empty bool, err error) {
	b := p.b
	for {
		if p.i >= len(b) || b[p.i] != '<' { // S3 writes tags back to back
			j := bytes.IndexByte(b[p.i:], '<')
			if j < 0 {
				return 0, nil, false, syntax("unexpected end of document")
			}
			p.i += j
		}
		if !markup(b, p.i) {
			return p.tag()
		}
		if err := p.skipMarkup(); err != errNotMarkup {
			if err != nil {
				return 0, nil, false, err
			}
			continue
		}
		return p.tag()
	}
}

var errNotMarkup = errors.New("not markup")

// markup reports whether the '<' at i may open a comment, CDATA section,
// processing instruction or directive (all start "<!" or "<?"): when not,
// it is a tag, and skipMarkup need not look.
func markup(b []byte, i int) bool {
	return i+1 < len(b) && (b[i+1] == '!' || b[i+1] == '?')
}

// skipMarkup skips a comment, CDATA section, processing instruction or
// directive at p.i, or returns errNotMarkup when p.i starts a tag.
func (p *parser) skipMarkup() error {
	rest := p.b[p.i:]
	var end string
	switch {
	case bytes.HasPrefix(rest, []byte("<!--")):
		end = "-->"
		p.i += 4
	case bytes.HasPrefix(rest, []byte("<![CDATA[")):
		end = "]]>"
		p.i += 9
	case bytes.HasPrefix(rest, []byte("<?")):
		end = "?>"
		p.i += 2
	case bytes.HasPrefix(rest, []byte("<!")):
		return p.skipDirective()
	default:
		return errNotMarkup
	}
	k := bytes.Index(p.b[p.i:], []byte(end))
	if k < 0 {
		return syntax("unterminated %s", end)
	}
	p.i += k + len(end)
	return nil
}

// skipDirective skips <!...> as encoding/xml does: the first character
// after "<!" is taken literally, quotes hide angle brackets, other angle
// brackets nest, and embedded comments are skipped.
func (p *parser) skipDirective() error {
	depth, quote := 0, byte(0)
	for k := p.i + 3; k < len(p.b); k++ {
		c := p.b[k]
		switch {
		case quote == 0 && c == '>' && depth == 0:
			p.i = k + 1
			return nil
		case c == quote:
			quote = 0
		case quote != 0:
		case c == '"' || c == '\'':
			quote = c
		case c == '>':
			depth--
		case c == '<':
			if bytes.HasPrefix(p.b[k+1:], []byte("!--")) {
				e := bytes.Index(p.b[k+4:], []byte("-->"))
				if e < 0 {
					return syntax("unterminated comment")
				}
				k += 4 + e + 2
				continue
			}
			depth++
		}
	}
	return syntax("unterminated directive")
}

// tag reads the start or end tag at p.i.
func (p *parser) tag() (kind int, name []byte, empty bool, err error) {
	b := p.b
	k := p.i + 1
	kind = tStart
	if k < len(b) && b[k] == '/' {
		kind = tEnd
		k++
	}
	s := k
	for k < len(b) && !nameEnd[b[k]] {
		k++
	}
	name = b[s:k]
	if len(name) == 0 {
		return 0, nil, false, syntax("tag without a name")
	}
	quote := byte(0)
	for ; k < len(b); k++ {
		c := b[k]
		if quote != 0 {
			if c == quote {
				quote = 0
			}
			continue
		}
		switch c {
		case '"', '\'':
			quote = c
		case '>':
			empty = kind == tStart && b[k-1] == '/'
			p.i = k + 1
			return kind, name, empty, nil
		}
	}
	return 0, nil, false, syntax("unterminated tag <%s", name)
}

// nameEnd is the bytes that end a tag's name: XML space, '>' and '/'.
var nameEnd = [256]bool{' ': true, '\t': true, '\n': true, '\r': true, '>': true, '/': true}

// skip skips the rest of element name.
func (p *parser) skip(name []byte, empty bool) error {
	if empty {
		return nil
	}
	for {
		k, n, e, err := p.next()
		if err != nil {
			return err
		}
		if k == tEnd {
			return p.closes(name, n)
		}
		if err := p.skip(n, e); err != nil {
			return err
		}
	}
}

// scalar returns the character data of element name: entities decoded,
// CDATA included, comments and child elements skipped, \r\n normalised.
// The result is valid until the next call.
func (p *parser) scalar(name []byte, empty bool) ([]byte, error) {
	if empty {
		return nil, nil
	}
	b := p.b
	// Fast path: character data then the element's own end tag. Plain
	// text is returned in place; text with references or \r is decoded
	// as the general loop below would (its first appendText, then the
	// end tag).
	if j := bytes.IndexByte(b[p.i:], '<'); j >= 0 {
		t := b[p.i : p.i+j]
		e := p.i + j
		if e+2+len(name) < len(b) && b[e+1] == '/' && bytes.Equal(b[e+2:e+2+len(name)], name) &&
			b[e+2+len(name)] == '>' {
			p.i = e + 3 + len(name)
			if bytes.IndexByte(t, '&') < 0 && bytes.IndexByte(t, '\r') < 0 &&
				(bytes.IndexByte(t, ']') < 0 || !bytes.Contains(t, []byte("]]>"))) {
				return t, nil
			}
			var err error
			p.tmp, err = appendText(p.tmp[:0], t)
			return p.tmp, err
		}
	}
	p.tmp = p.tmp[:0]
	for {
		j := bytes.IndexByte(b[p.i:], '<')
		if j < 0 {
			return nil, syntax("unexpected end of document in <%s>", name)
		}
		var err error
		if p.tmp, err = appendText(p.tmp, b[p.i:p.i+j]); err != nil {
			return nil, err
		}
		p.i += j
		rest := b[p.i:]
		if bytes.HasPrefix(rest, []byte("<![CDATA[")) {
			k := bytes.Index(rest[9:], []byte("]]>"))
			if k < 0 {
				return nil, syntax("unterminated CDATA")
			}
			p.tmp = appendNormalised(p.tmp, rest[9:9+k])
			p.i += 9 + k + 3
			continue
		}
		if err := p.skipMarkup(); err != errNotMarkup {
			if err != nil {
				return nil, err
			}
			continue
		}
		k, n, e, err := p.tag()
		if err != nil {
			return nil, err
		}
		if k == tEnd {
			if err := p.closes(name, n); err != nil {
				return nil, err
			}
			return p.tmp, nil
		}
		if err := p.skip(n, e); err != nil {
			return nil, err
		}
	}
}

// appendText appends character data with entities decoded and line endings
// normalised (encoding/xml's text()).
func appendText(dst, t []byte) ([]byte, error) {
	if bytes.IndexByte(t, ']') >= 0 && bytes.Contains(t, []byte("]]>")) {
		return nil, syntax("unescaped ]]> in character data")
	}
	for len(t) > 0 {
		a := bytes.IndexByte(t, '&')
		if a < 0 {
			return appendNormalised(dst, t), nil
		}
		dst = appendNormalised(dst, t[:a])
		t = t[a:]
		semi := bytes.IndexByte(t, ';')
		if semi < 0 {
			return nil, syntax("invalid character entity")
		}
		ent := t[1:semi]
		switch {
		case len(ent) > 1 && ent[0] == '#':
			digits, base := ent[1:], 10
			if digits[0] == 'x' {
				digits, base = digits[1:], 16
			}
			n, err := strconv.ParseUint(string(digits), base, 64)
			if err != nil || n > unicode.MaxRune {
				return nil, syntax("invalid character entity &%s;", ent)
			}
			dst = utf8.AppendRune(dst, rune(n))
		default:
			r, ok := entity(ent)
			if !ok {
				return nil, syntax("invalid character entity &%s;", ent)
			}
			dst = append(dst, r)
		}
		t = t[semi+1:]
	}
	return dst, nil
}

// entity is the byte a predefined entity names; a switch, not a map: an
// ETag's two &quot; are on every entry.
func entity(name []byte) (byte, bool) {
	switch string(name) {
	case "quot":
		return '"', true
	case "amp":
		return '&', true
	case "lt":
		return '<', true
	case "gt":
		return '>', true
	case "apos":
		return '\'', true
	}
	return 0, false
}

// appendNormalised turns \r\n and lone \r into \n.
func appendNormalised(dst, t []byte) []byte {
	for {
		r := bytes.IndexByte(t, '\r')
		if r < 0 {
			return append(dst, t...)
		}
		dst = append(append(dst, t[:r]...), '\n')
		t = t[r+1:]
		if len(t) > 0 && t[0] == '\n' {
			t = t[1:]
		}
	}
}

// parseInt parses an integer as encoding/xml does (empty is zero).
func parseInt(t []byte) (int64, error) {
	if len(t) == 0 {
		return 0, nil
	}
	if len(t) <= 18 {
		var n int64
		ok := true
		for _, c := range t {
			if c < '0' || c > '9' {
				ok = false
				break
			}
			n = n*10 + int64(c-'0')
		}
		if ok {
			return n, nil
		}
	}
	n, err := strconv.ParseInt(strings.TrimSpace(string(t)), 10, 64)
	if err != nil {
		return 0, syntax("integer %q", t)
	}
	return n, nil
}

func parseBool(t []byte) (bool, error) {
	switch string(t) {
	case "true":
		return true, nil
	case "false", "":
		return false, nil
	}
	v, err := strconv.ParseBool(strings.TrimSpace(string(t)))
	if err != nil {
		return false, syntax("boolean %q", t)
	}
	return v, nil
}

// parseTime returns a timestamp in Unix microseconds (0 when empty). The
// fast path takes S3's form 2006-01-02T15:04:05[.fff]Z; anything else goes
// through time.Time.UnmarshalText, which encoding/xml would call.
func parseTime(t []byte) (int64, error) {
	if len(t) == 0 {
		return 0, nil
	}
	if us, ok := fastTime(t); ok {
		return us, nil
	}
	var tm time.Time
	if err := tm.UnmarshalText(t); err != nil {
		return 0, syntax("timestamp %q", t)
	}
	return tm.UnixMicro(), nil
}

// fastTime parses the common form in about 35 ns against about 68 ns for
// time.Time.UnmarshalText (BenchmarkFastTime). TestFastTimeMatchesStandard and
// FuzzFastTime pin it to the standard parser: it declines what it is unsure of.
func fastTime(t []byte) (int64, bool) {
	if len(t) < 20 || t[4] != '-' || t[7] != '-' || t[10] != 'T' || t[13] != ':' || t[16] != ':' || t[len(t)-1] != 'Z' {
		return 0, false
	}
	num := func(s []byte) (int, bool) {
		n := 0
		for _, c := range s {
			if c < '0' || c > '9' {
				return 0, false
			}
			n = n*10 + int(c-'0')
		}
		return n, true
	}
	y, ok1 := num(t[0:4])
	mo, ok2 := num(t[5:7])
	d, ok3 := num(t[8:10])
	h, ok4 := num(t[11:13])
	mi, ok5 := num(t[14:16])
	s, ok6 := num(t[17:19])
	if !(ok1 && ok2 && ok3 && ok4 && ok5 && ok6) || mo < 1 || mo > 12 || d < 1 || d > daysIn(mo, y) || h > 23 || mi > 59 || s > 59 {
		return 0, false
	}
	frac := t[19 : len(t)-1]
	us := 0
	if len(frac) > 0 {
		if frac[0] != '.' || len(frac) < 2 || len(frac) > 10 {
			return 0, false
		}
		f, ok := num(frac[1:])
		if !ok {
			return 0, false
		}
		for k := len(frac) - 1; k < 9; k++ {
			f *= 10
		}
		us = f / 1000
	}
	days := civilDays(y, mo, d)
	return (days*86400+int64(h*3600+mi*60+s))*1e6 + int64(us), true
}

func daysIn(m, y int) int {
	switch m {
	case 2:
		if y%4 == 0 && (y%100 != 0 || y%400 == 0) {
			return 29
		}
		return 28
	case 4, 6, 9, 11:
		return 30
	}
	return 31
}

// civilDays is days since 1970-01-01 (Howard Hinnant's days_from_civil).
func civilDays(y, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := y
	if era < 0 {
		era -= 399
	}
	era /= 400
	yoe := y - era*400
	mp := (m + 9) % 12
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int64(era*146097+doe) - 719468
}

// parseError reads an S3 <Error> document; ok is false when the body is not
// one. Errors are the cold path: encoding/xml, not the page scanner.
func parseError(body []byte) (code, message, requestID string, ok bool) {
	var e struct {
		XMLName   xml.Name `xml:"Error"`
		Code      string
		Message   string
		RequestID string `xml:"RequestId"`
	}
	if xml.Unmarshal(body, &e) != nil {
		return "", "", "", false
	}
	return e.Code, e.Message, e.RequestID, true
}
