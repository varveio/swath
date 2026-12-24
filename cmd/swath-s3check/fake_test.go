// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"bytes"
	"cmp"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

// quirks are deviations from S3, one switch each: most of those measured
// on real stores (the store and date name each), and a few plausible ones
// ("never seen"). The zero value is S3 as documented; the checks must find
// each switch, and only the checks that measure it (TestQuirks).
//
// Measured, and not modeled here: R2's 500 to one delimited listing;
// MinIO's empty, final page after a common prefix at max-keys 1; MinIO's
// and s3proxy's refusal of an empty path segment (r2Dots models the . and
// .. segments) and MinIO's and versitygw's of a 1,024-byte key; moto's of a
// key ending in a newline; LocalStack's continuation tokens (3.8 repeats
// them, 4.14.0 skips the keys after U+FFFF and then answers 500), whose
// repeated-token stop TestRepeatedToken pins. The server errors SeaweedFS
// and versitygw answer to some keys and to an invalid-UTF-8 prefix are
// fault tests (TestKeyCharsetCarriesOn, TestInvalidPrefixServerError).
type quirks struct {
	// Cloudflare R2 (2026-11-27).
	r2Order     bool // keys sort by NFC(key)+":7e", start-after compares the raw bound with that form
	r2NFCPrefix bool // prefix and delimiter match the NFC form
	r2FoldNFC   bool // an NFD and an NFC spelling of a name are one object, spelled as put last
	r2Dots      bool // a key with a "." or ".." path segment is refused
	// MinIO (2026-11-25): a start-after ending in "/" with at least
	// max-keys keys between its folder name and the folder answers an
	// empty, final page.
	minioFolder bool
	// Backblaze B2 (2026-11-27).
	b2Bound          bool // a bound (start-after, token, key-marker) over 1,023 bytes is refused
	b2Control        bool // a key with a C0 control or DEL is refused
	b2MarkersFirst   bool // a versions page sends its delete markers before its versions (LocalStack too)
	b2LatestEachPage bool // a continuation page marks its first entry latest
	b2EncodedCPOrder bool // common prefixes sorted by their encoded text (LocalStack too)
	b2NoConditional  bool // If-None-Match and If-Match answer 501
	// Tigris (2026-11-29).
	tigrisTextTokens bool // the token is the last key as XML text (U+FFFD for what XML cannot carry)
	// Never seen; the token is the last key as text. tokenDecoded sends it
	// URL-encoded only where XML cannot carry it, and always decodes it.
	// tokenPlus encodes it as a query (a space is +) and decodes it as a
	// path (+ is +).
	tokenDecoded, tokenPlus bool
	tigrisVersionsFirst     bool // a versions page sends its versions before its delete markers
	tigrisMaxKeys           bool // max-keys over 1,000 is honored (LocalStack, moto too)
	// Never seen; plausible ways to get S3 wrong.
	inclusiveStartAfter bool // start-after lists the bound itself
	truncatedNoToken    bool // a truncated page carries no token
	literalPlus         bool // url encoding writes a space as %20 and leaves + as it is
	noEncodingEcho      bool // keys are url-encoded but the answer does not say so
	fail500             bool // every listing answers 500
	// AWS, R2 and Tigris with a signed request: a prefix that is not valid
	// UTF-8 is refused. Off, the fake reads it as U+FFFD, as AWS does unsigned.
	refuseInvalidPrefix bool
	bytePrefix          bool // versitygw (2026-11-29): an invalid-UTF-8 prefix is matched as raw bytes
	// Tigris, MinIO (2026-11-29): a delimited page of a folder ending on the
	// folder's marker is final, while keys follow. Tigris: NextKeyMarker is the key
	// as XML text (U+FFFD for what XML cannot carry).
	tigrisFolderMarkerEnd, tigrisTextMarkers bool
	// R2: an unversioned bucket's writes answer X-Amz-Version-Id, and a
	// delete by version id is 501.
	r2VersionIDs bool
	// A delete of a version the bucket no longer has is 400, not 204.
	gone400 bool
	// Never seen; what swath's folder walk guards against: a folder's
	// marker returned as a key of the level above, not rolled up; the
	// requested prefix returned as its own common prefix.
	markerNotRolledUp, selfPrefix bool
	// Never seen: a listing answered 200 with an S3 <Error> body.
	error200 bool
	// LocalStack (2026-11-29): NextKeyMarker is the key's raw bytes, neither
	// url-encoded nor XML-escaped, so a page ending on a C0 key is not XML.
	rawMarkers bool
	// SeaweedFS, versitygw (2026-11-29): an empty path segment is folded,
	// so a//b is stored and listed as a/b.
	foldSlashes bool
	// SeaweedFS 4.55 (2026-11-29): HEAD of a key ending in / that holds no
	// object answers 200 for the folder left behind, though nothing lists
	// as the key: Content-Type application/x-directory, no body, and the
	// empty MD5 with "-0" as its ETag.
	folderHead bool
	// Legal: a page holds at most this many entries, truncated with a
	// token, whatever max-keys asks (0: max-keys).
	shortPages int
	// SeaweedFS, MinIO (2026-11-29): a versions page's NextKeyMarker is
	// opaque (base64, or the key with a suffix), not the key; here "~" and
	// the key in base64, which sorts after it.
	opaqueMarkers bool
	// LocalStack (2026-11-29): with encoding-type=url, start-after is
	// compared with each key URL-encoded ('/' kept), not with its bytes;
	// 4.14.0 encodes the bound too, 3.8 compares it as sent.
	lsBound38, lsBound414 bool
	// Garage, LocalStack (2026-11-29): a delimited listing from start-after
	// returns the bound's own folder as a common prefix.
	boundFolder bool
	// Ceph RGW (2026-11-29): the Prefix and the versions KeyMarker of the
	// request are echoed as text, a control character as a character
	// reference and other bytes as they are, though encoding-type=url was
	// asked; the continuation token is the page's last key written so.
	rawEchoes bool
	// Ceph RGW (2026-11-29): If-Match with the ETag as served, quoted,
	// answers 412 (unquoted, it matches).
	ifMatchQuoted412 bool
	// Ceph RGW, R2 (2026-11-29): If-Match on a missing key answers 412,
	// not 404.
	ifMatchMissing412 bool
	// Garage (2026-11-29): If-None-Match: * overwrites an existing key.
	ignoreIfNoneMatch bool
	// Garage, LocalStack 3.8 (2026-11-29): If-Match is not honored: the
	// write is made whatever the ETag, or whether the key exists.
	ignoreIfMatch bool
	// The versions listing ignores encoding-type=url (no EncodingType),
	// keys and NextKeyMarker written as text: versitygw (2026-11-29) as
	// XML text, a control character becoming U+FFFD; moto (2026-11-29)
	// raw, control characters included, so the answer is not XML.
	versionKeysText, versionKeysRaw bool
	// s3proxy (2026-11-29): keys are listed in UTF-16 order, so a key
	// holding an emoji sorts before one holding U+FFFF.
	utf16Order bool
	// LocalStack, moto (2026-11-29): a prefix that is not valid UTF-8
	// lists nothing.
	invalidPrefixEmpty bool
	// Stores that take keys AWS refuses (2026-11-29): one of 1,025 bytes
	// (Tigris, Garage, moto), and one holding NUL (LocalStack, Garage,
	// moto).
	keys1025, keysNUL bool
}

// refText is s as Ceph RGW echoes it: <, > and & escaped, a C0 control
// as a character reference, every other byte as it is.
func refText(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '<', c == '>', c == '&':
			b.WriteString(html.EscapeString(string(c)))
		case c < 0x20:
			fmt.Fprintf(&b, "&#x%02x;", c)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// textTokens reports whether the continuation token is the last key as
// text (Tigris's XML text, Ceph's references), not opaque.
func (f *fake) textTokens() bool {
	return f.q.tigrisTextTokens || f.q.rawEchoes || f.q.tokenDecoded || f.q.tokenPlus
}

// asText is s as S3 reads a request parameter: each byte that is not part
// of valid UTF-8 becomes U+FFFD (measured on AWS, 2026-11-29).
func asText(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		r, n := utf8.DecodeRuneInString(s[i:])
		b.WriteRune(r) // RuneError for an invalid byte, n == 1
		i += n
	}
	return b.String()
}

type fakeVersion struct {
	id     string
	marker bool
	body   []byte
	seq    int // when it became a version
	mod    time.Time
}

type fakeBucket struct {
	versioned bool
	suspended bool                     // versioning suspended: new versions are "null"
	objs      map[string][]fakeVersion // by identity (fake.id), newest first
	spelling  map[string]string        // identity -> the key as put last
}

// fake is an in-process S3 serving path-style requests for its buckets.
type fake struct {
	q       quirks
	mu      sync.Mutex
	buckets map[string]*fakeBucket
	seq     int
	puts    int
	paths   []string // every request's key path, for the safety test

	// answer, if set, may answer a request instead of the fake (a fault):
	// it returns false to let the fake handle it.
	answer func(w http.ResponseWriter, r *http.Request, key string) bool
	// drop, if set, picks requests the fake handles and then cuts the
	// connection: the write is done and its answer lost.
	drop func(r *http.Request, key string) bool
}

// setAnswer and setDrop change the fault hooks under the fake's lock: a
// handler of an earlier request may still be reading them.
func (f *fake) setAnswer(fn func(w http.ResponseWriter, r *http.Request, key string) bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answer = fn
}

func (f *fake) setDrop(fn func(r *http.Request, key string) bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.drop = fn
}

func newFake(q quirks, buckets map[string]bool) *fake {
	f := &fake{q: q, buckets: map[string]*fakeBucket{}}
	for name, versioned := range buckets {
		f.buckets[name] = &fakeBucket{versioned: versioned, objs: map[string][]fakeVersion{}, spelling: map[string]string{}}
	}
	return f
}

func (f *fake) id(key string) string {
	if f.q.r2FoldNFC {
		return norm.NFC.String(key)
	}
	return key
}

// sortForm is the form keys are ordered by.
func (f *fake) sortForm(key string) string {
	switch {
	case f.q.r2Order:
		return norm.NFC.String(key) + ":7e"
	case f.q.utf16Order: // code units, big-endian: their bytes sort as the units do
		var b strings.Builder
		for _, u := range utf16.Encode([]rune(key)) {
			b.WriteByte(byte(u >> 8))
			b.WriteByte(byte(u))
		}
		return b.String()
	}
	return key
}

func (f *fake) matchPrefix(key, prefix string) bool {
	if f.q.r2NFCPrefix {
		return strings.HasPrefix(norm.NFC.String(key), norm.NFC.String(prefix))
	}
	return strings.HasPrefix(key, prefix)
}

func xmlError(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	fmt.Fprintf(w, "<Error><Code>%s</Code></Error>", code)
}

func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") == "" {
		xmlError(w, 403, "AccessDenied")
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	path := strings.TrimPrefix(r.URL.Path, "/")
	name, key, _ := strings.Cut(path, "/")
	f.paths = append(f.paths, key)
	if f.answer != nil && f.answer(w, r, key) {
		return
	}
	if f.drop != nil && f.drop(r, key) {
		f.handle(httptest.NewRecorder(), r, name, key)
		panic(http.ErrAbortHandler) // the connection is cut: the answer never arrives
	}
	f.handle(w, r, name, key)
}

// serve is the fake's answer to r, recorded, for a test that changes what
// the store sends or does; the caller holds f.mu, as an answer hook does.
func (f *fake) serve(r *http.Request, key string) *httptest.ResponseRecorder {
	name, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	rec := httptest.NewRecorder()
	f.handle(rec, r, name, key)
	return rec
}

func (f *fake) handle(w http.ResponseWriter, r *http.Request, name, key string) {
	b := f.buckets[name]
	if b == nil {
		xmlError(w, 404, "NoSuchBucket")
		return
	}
	q := r.URL.Query()
	body, _ := io.ReadAll(r.Body)
	for f.q.foldSlashes && strings.Contains(key, "//") {
		key = strings.ReplaceAll(key, "//", "/")
	}
	switch {
	case key == "" && r.Method == http.MethodGet && q.Has("versions"):
		f.listVersions(w, b, q)
	case key == "" && r.Method == http.MethodGet && q.Get("list-type") == "2":
		f.list(w, b, q)
	case key == "" && r.Method == http.MethodGet && q.Has("versioning"):
		status := ""
		switch {
		case b.versioned:
			status = "<Status>Enabled</Status>"
		case b.suspended:
			status = "<Status>Suspended</Status>"
		}
		fmt.Fprintf(w, "<VersioningConfiguration>%s</VersioningConfiguration>", status)
	case key == "" && r.Method == http.MethodHead:
	case key == "":
		xmlError(w, 501, "NotImplemented")
	case r.Method == http.MethodPut:
		f.putObject(w, r, b, key, body)
	case r.Method == http.MethodHead && f.q.folderHead && strings.HasSuffix(key, "/") && len(b.objs[f.id(key)]) == 0 && !q.Has("versionId"):
		w.Header().Set("Content-Type", "application/x-directory")
		w.Header().Set("Content-Length", "0")
		w.Header().Set("ETag", `"d41d8cd98f00b204e9800998ecf8427e-0"`)
	case r.Method == http.MethodGet || r.Method == http.MethodHead:
		vs := b.objs[f.id(key)]
		v := q.Get("versionId")
		if v != "" {
			vs = slices.DeleteFunc(slices.Clone(vs), func(x fakeVersion) bool { return x.id != v })
		}
		switch {
		case len(vs) == 0:
			xmlError(w, 404, "NoSuchKey")
			return
		case vs[0].marker && v != "": // as AWS: a marker named by id is not an object
			w.Header().Set("X-Amz-Delete-Marker", "true")
			xmlError(w, 405, "MethodNotAllowed")
			return
		case vs[0].marker:
			w.Header().Set("X-Amz-Delete-Marker", "true")
			xmlError(w, 404, "NoSuchKey")
			return
		}
		w.Header().Set("X-Amz-Version-Id", vs[0].id)
		w.Header().Set("ETag", etag(vs[0].body))
		if r.Method == http.MethodGet {
			w.Write(vs[0].body)
		}
	case r.Method == http.MethodDelete:
		id := f.id(key)
		if v := q.Get("versionId"); v != "" {
			switch {
			case !b.versioned && f.q.r2VersionIDs:
				xmlError(w, 501, "NotImplemented")
				return
			case f.q.gone400 && !slices.ContainsFunc(b.objs[id], func(x fakeVersion) bool { return x.id == v }):
				xmlError(w, 400, "InvalidArgument")
				return
			}
			b.objs[id] = slices.DeleteFunc(b.objs[id], func(x fakeVersion) bool { return x.id == v })
		} else if b.versioned || b.suspended {
			f.seq++
			m := fakeVersion{id: f.newID(), marker: true, seq: f.seq, mod: time.Now()}
			if b.suspended { // the marker replaces the null version
				m.id = "null"
				b.objs[id] = slices.DeleteFunc(b.objs[id], func(x fakeVersion) bool { return x.id == "null" })
			}
			b.objs[id] = append([]fakeVersion{m}, b.objs[id]...)
			b.spelling[id] = key
			w.Header().Set("X-Amz-Version-Id", m.id)
			w.Header().Set("X-Amz-Delete-Marker", "true")
		} else {
			delete(b.objs, id)
		}
		if len(b.objs[id]) == 0 {
			delete(b.objs, id)
			delete(b.spelling, id)
		}
		w.WriteHeader(204)
	default:
		xmlError(w, 501, "NotImplemented")
	}
}

func etag(b []byte) string {
	s := md5.Sum(b)
	return `"` + hex.EncodeToString(s[:]) + `"`
}

func (f *fake) newID() string { return fmt.Sprintf("v%06d", f.seq) }

func (f *fake) putObject(w http.ResponseWriter, r *http.Request, b *fakeBucket, key string, body []byte) {
	switch {
	case len(key) > 1024 && !(f.q.keys1025 && len(key) == 1025):
		xmlError(w, 400, "KeyTooLongError")
		return
	case strings.ContainsRune(key, 0) && !f.q.keysNUL:
		xmlError(w, 400, "InvalidArgument")
		return
	case f.q.b2Control && strings.ContainsFunc(key, func(r rune) bool { return r < 0x20 || r == 0x7f }):
		xmlError(w, 400, "InvalidRequest")
		return
	case f.q.r2Dots && slices.ContainsFunc(strings.Split(key, "/"), func(s string) bool { return s == "." || s == ".." }):
		xmlError(w, 403, "SignatureDoesNotMatch")
		return
	}
	inm, im := r.Header.Get("If-None-Match"), r.Header.Get("If-Match")
	if (inm != "" || im != "") && f.q.b2NoConditional {
		xmlError(w, 501, "NotImplemented")
		return
	}
	vs := b.objs[f.id(key)]
	exists := len(vs) > 0 && !vs[0].marker
	switch {
	case inm == "*" && exists && !f.q.ignoreIfNoneMatch:
		xmlError(w, 412, "PreconditionFailed")
		return
	case im != "" && f.q.ignoreIfMatch:
	case im != "" && !exists && f.q.ifMatchMissing412:
		xmlError(w, 412, "PreconditionFailed")
		return
	case im != "" && !exists:
		xmlError(w, 404, "NoSuchKey")
		return
	case im != "" && f.q.ifMatchQuoted412 && strings.HasPrefix(im, `"`), im != "" && im != etag(vs[0].body):
		xmlError(w, 412, "PreconditionFailed")
		return
	}
	id := f.put(b, key, body)
	if !b.versioned && f.q.r2VersionIDs {
		id = fmt.Sprintf("r2%08x", f.seq)
	}
	w.Header().Set("X-Amz-Version-Id", id)
	w.Header().Set("ETag", etag(body))
}

// put adds a version of key, the newest, and returns its id.
func (f *fake) put(b *fakeBucket, key string, body []byte) string {
	f.seq++
	f.puts++
	id := f.id(key)
	v := fakeVersion{id: f.newID(), body: body, seq: f.seq, mod: time.Now()}
	switch {
	case b.suspended: // the new version is "null", replacing the null one
		v.id = "null"
		b.objs[id] = append([]fakeVersion{v}, slices.DeleteFunc(b.objs[id], func(x fakeVersion) bool { return x.id == "null" })...)
	case !b.versioned:
		v.id = "null"
		b.objs[id] = []fakeVersion{v}
	default:
		b.objs[id] = append([]fakeVersion{v}, b.objs[id]...)
	}
	b.spelling[id] = key // R2 keeps the spelling put last
	return v.id
}

// liveKeys are the bucket's current keys under prefix, in listing order.
func (f *fake) liveKeys(b *fakeBucket, prefix string) []string {
	var keys []string
	for id, vs := range b.objs {
		if k := b.spelling[id]; len(vs) > 0 && !vs[0].marker && f.matchPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.SortFunc(keys, func(x, y string) int {
		return cmp.Or(strings.Compare(f.sortForm(x), f.sortForm(y)), strings.Compare(x, y))
	})
	return keys
}

// xmlText is s as an XML 1.0 text node can carry it: each scalar XML
// cannot hold becomes U+FFFD, as Go's xml.EscapeText writes it.
func xmlText(s string) string {
	return strings.Map(func(r rune) rune {
		if r == 0x09 || r == 0x0A || r == 0x0D || r >= 0x20 && r <= 0xD7FF || r >= 0xE000 && r <= 0xFFFD || r >= 0x10000 {
			return r
		}
		return '\uFFFD'
	}, s)
}

func (f *fake) enc(s string, asURL bool) string {
	switch {
	case !asURL:
		return s
	case f.q.literalPlus:
		return strings.ReplaceAll(url.PathEscape(s), "%2B", "+")
	}
	return url.QueryEscape(s)
}

func (f *fake) maxKeys(q url.Values) int {
	n := 1000
	if s := q.Get("max-keys"); s != "" {
		n, _ = strconv.Atoi(s)
	}
	if n > 1000 && !f.q.tigrisMaxKeys {
		n = 1000
	}
	if f.q.shortPages > 0 && n > f.q.shortPages {
		n = f.q.shortPages
	}
	return n
}

func (f *fake) list(w http.ResponseWriter, b *fakeBucket, q url.Values) {
	if f.q.fail500 {
		xmlError(w, 500, "InternalError")
		return
	}
	if f.q.error200 {
		fmt.Fprint(w, "<Error><Code>InternalError</Code></Error>")
		return
	}
	if !utf8.ValidString(q.Get("prefix")) && f.q.refuseInvalidPrefix {
		xmlError(w, 403, "SignatureDoesNotMatch") // AWS signs the U+FFFD form
		return
	}
	prefix, delim, max := asText(q.Get("prefix")), q.Get("delimiter"), f.maxKeys(q)
	if f.q.bytePrefix {
		prefix = q.Get("prefix")
	}
	bound, byToken := asText(q.Get("start-after")), false
	if t := q.Get("continuation-token"); t != "" {
		bound, byToken = t, true
		if u, err := url.QueryUnescape(t); err == nil && f.q.tokenDecoded {
			bound = u
		}
		if u, err := url.PathUnescape(t); err == nil && f.q.tokenPlus {
			bound = u
		}
		if !f.textTokens() {
			raw, err := hex.DecodeString(strings.TrimPrefix(t, "t"))
			if err != nil {
				xmlError(w, 400, "InvalidArgument")
				return
			}
			bound = string(raw)
		}
	}
	if f.q.b2Bound && len(bound) > 1023 {
		xmlError(w, 400, "InvalidRequest")
		return
	}
	keys := f.liveKeys(b, prefix)
	if f.q.invalidPrefixEmpty && !utf8.ValidString(q.Get("prefix")) {
		keys = nil
	}
	if f.q.minioFolder && !byToken && strings.HasSuffix(bound, "/") {
		stem, n := bound[:len(bound)-1], 0
		for _, k := range keys {
			if strings.HasPrefix(k, stem) && len(k) > len(stem) && k[len(stem)] < '/' {
				n++
			}
		}
		if n >= max {
			fmt.Fprintf(w, "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>")
			return
		}
	}
	after := func(k string) bool {
		switch {
		case f.q.inclusiveStartAfter && !byToken:
			return k >= bound
		case byToken && !f.textTokens():
			return f.sortForm(k) > f.sortForm(bound)
		case f.q.lsBound38 && !byToken:
			return escape(k, true) > bound
		case f.q.lsBound414 && !byToken:
			return escape(k, true) > escape(bound, true)
		case f.q.r2Order && !byToken:
			return f.sortForm(k) > bound && k != bound
		}
		return k > bound
	}
	var entries []string // keys and, with a delimiter, common prefixes (ending in delim)
	var isPrefix []bool
	truncated := false
	for _, k := range keys {
		if bound != "" && !after(k) {
			continue
		}
		entry, cp := k, false
		if delim != "" {
			rest := k[len(prefix):]
			if f.q.r2NFCPrefix {
				rest = norm.NFC.String(k)[len(norm.NFC.String(prefix)):]
			}
			if i := strings.Index(rest, delim); i >= 0 && !(f.q.markerNotRolledUp && i == len(rest)-len(delim)) {
				entry, cp = k[:len(k)-len(rest)+i+len(delim)], true
			}
		}
		if cp && len(entries) > 0 && isPrefix[len(entries)-1] && entries[len(entries)-1] == entry {
			continue
		}
		if cp && bound != "" && !byToken && entry <= bound && !f.q.boundFolder {
			continue // S3 returns no common prefix at or below start-after
		}
		if cp && bound != "" && byToken && strings.HasPrefix(bound, entry) {
			continue // the token's own folder was sent already
		}
		if len(entries) == max {
			truncated = true
			break
		}
		entries, isPrefix = append(entries, entry), append(isPrefix, cp)
	}
	if truncated && f.q.tigrisFolderMarkerEnd && delim != "" && strings.HasSuffix(prefix, delim) && entries[len(entries)-1] == prefix {
		truncated = false
	}
	if f.q.selfPrefix && delim != "" && strings.HasSuffix(prefix, delim) && bound == "" {
		entries, isPrefix = append([]string{prefix}, entries...), append([]bool{true}, isPrefix...)
	}
	encURL := q.Get("encoding-type") == "url"
	var out bytes.Buffer
	out.WriteString("<ListBucketResult>")
	if encURL && !f.q.noEncodingEcho {
		out.WriteString("<EncodingType>url</EncodingType>")
	}
	if f.q.rawEchoes {
		out.WriteString("<Prefix>" + refText(q.Get("prefix")) + "</Prefix>")
	}
	fmt.Fprintf(&out, "<IsTruncated>%v</IsTruncated><KeyCount>%d</KeyCount>", truncated, len(entries))
	var cps []string
	for i, e := range entries {
		if isPrefix[i] {
			cps = append(cps, f.enc(e, encURL))
			continue
		}
		v := b.objs[f.id(e)][0]
		out.WriteString("<Contents><Key>")
		xml.EscapeText(&out, []byte(f.enc(e, encURL)))
		fmt.Fprintf(&out, "</Key><LastModified>%s</LastModified><ETag>%s</ETag><Size>%d</Size></Contents>",
			v.mod.UTC().Format("2006-01-02T15:04:05.000Z"), html.EscapeString(etag(v.body)), len(v.body))
	}
	if f.q.b2EncodedCPOrder {
		slices.Sort(cps)
	}
	for _, c := range cps {
		out.WriteString("<CommonPrefixes><Prefix>")
		xml.EscapeText(&out, []byte(c))
		out.WriteString("</Prefix></CommonPrefixes>")
	}
	if truncated && !f.q.truncatedNoToken {
		lastEntry := entries[len(entries)-1]
		out.WriteString("<NextContinuationToken>")
		switch {
		case f.q.rawEchoes:
			out.WriteString(refText(lastEntry))
		case f.q.tokenDecoded:
			if xmlText(lastEntry) != lastEntry {
				lastEntry = url.QueryEscape(lastEntry)
			}
			xml.EscapeText(&out, []byte(lastEntry))
		case f.q.tokenPlus:
			xml.EscapeText(&out, []byte(url.QueryEscape(lastEntry)))
		case f.q.tigrisTextTokens:
			xml.EscapeText(&out, []byte(xmlText(lastEntry)))
		default:
			xml.EscapeText(&out, []byte("t"+hex.EncodeToString([]byte(lastEntry))))
		}
		out.WriteString("</NextContinuationToken>")
	}
	out.WriteString("</ListBucketResult>")
	w.Write(out.Bytes())
}

func (f *fake) listVersions(w http.ResponseWriter, b *fakeBucket, q url.Values) {
	if f.q.fail500 {
		xmlError(w, 500, "InternalError")
		return
	}
	prefix, max := q.Get("prefix"), f.maxKeys(q)
	km, vm := q.Get("key-marker"), q.Get("version-id-marker")
	if m, ok := strings.CutPrefix(km, "~"); ok && f.q.opaqueMarkers {
		b, _ := base64.RawURLEncoding.DecodeString(m)
		km = string(b)
	}
	if f.q.b2Bound && len(km) > 1023 {
		xmlError(w, 400, "InvalidRequest")
		return
	}
	var keys []string
	for id := range b.objs {
		if k := b.spelling[id]; strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	type ent struct {
		key string
		v   fakeVersion
	}
	var all []ent
	for _, k := range keys {
		for _, v := range b.objs[f.id(k)] {
			all = append(all, ent{k, v})
		}
	}
	start := 0
	if km != "" {
		start = len(all)
		for i, e := range all {
			if e.key > km || e.key == km && vm != "" && i > 0 && all[i-1].key == km && all[i-1].v.id == vm {
				start = i
				break
			}
		}
	}
	page := all[start:]
	truncated := len(page) > max
	if truncated {
		page = page[:max]
	}
	if f.q.b2MarkersFirst || f.q.tigrisVersionsFirst {
		page = slices.Clone(page)
		slices.SortStableFunc(page, func(x, y ent) int {
			rank := func(e ent) int {
				if e.v.marker == f.q.b2MarkersFirst {
					return 0
				}
				return 1
			}
			return rank(x) - rank(y)
		})
	}
	encURL := q.Get("encoding-type") == "url" && !f.q.versionKeysText && !f.q.versionKeysRaw
	// text is a key or marker as the listing writes it
	text := func(s string) string {
		if f.q.versionKeysRaw {
			return html.EscapeString(s)
		}
		var b bytes.Buffer
		xml.EscapeText(&b, []byte(s))
		return b.String()
	}
	var out bytes.Buffer
	out.WriteString("<ListVersionsResult>")
	if encURL {
		out.WriteString("<EncodingType>url</EncodingType>")
	}
	if f.q.rawEchoes {
		out.WriteString("<KeyMarker>" + refText(q.Get("key-marker")) + "</KeyMarker>")
	}
	fmt.Fprintf(&out, "<IsTruncated>%v</IsTruncated>", truncated)
	for i, e := range page {
		latest := b.objs[f.id(e.key)][0].id == e.v.id
		if f.q.b2LatestEachPage && km != "" && i == 0 {
			latest = true
		}
		tag := "Version"
		if e.v.marker {
			tag = "DeleteMarker"
		}
		fmt.Fprintf(&out, "<%s><Key>%s", tag, text(f.enc(e.key, encURL)))
		fmt.Fprintf(&out, "</Key><VersionId>%s</VersionId><IsLatest>%v</IsLatest><LastModified>2026-11-29T00:00:%02dZ</LastModified></%s>",
			e.v.id, latest, e.v.seq%60, tag)
	}
	if truncated {
		lastE := page[len(page)-1]
		if f.q.b2MarkersFirst || f.q.tigrisVersionsFirst {
			lastE = all[start+max-1]
		}
		marker := f.enc(lastE.key, encURL)
		switch {
		case f.q.tigrisTextMarkers:
			marker = xmlText(lastE.key)
		case f.q.opaqueMarkers:
			marker = "~" + base64.RawURLEncoding.EncodeToString([]byte(lastE.key))
		}
		out.WriteString("<NextKeyMarker>")
		if f.q.rawMarkers {
			out.WriteString(lastE.key)
		} else {
			out.WriteString(text(marker))
		}
		fmt.Fprintf(&out, "</NextKeyMarker><NextVersionIdMarker>%s</NextVersionIdMarker>", lastE.v.id)
	}
	out.WriteString("</ListVersionsResult>")
	w.Write(out.Bytes())
}

// memTransport carries each request to the fake in memory, as a server
// reads it off a connection: written as a client writes it and parsed back
// (the path decoded, the query as sent), the answer likewise (no body to a
// HEAD). A catalog run sends thousands of requests; a loopback connection
// costs each about a fifth more CPU under the race detector. An answer the
// fake drops, or a connection a handler takes (Hijack) and closes, comes
// back as the transport error of a cut connection.
type memTransport struct{ f *fake }

func (m memTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	var sent bytes.Buffer
	if err := req.Write(&sent); err != nil {
		return nil, err
	}
	got, err := http.ReadRequest(bufio.NewReader(&sent))
	if err != nil {
		return nil, err
	}
	w := &memWriter{ResponseRecorder: httptest.NewRecorder()}
	if w.serve(m.f, got.WithContext(req.Context())); w.cut {
		return nil, io.ErrUnexpectedEOF // the answer never arrives
	}
	if err := req.Context().Err(); err != nil {
		return nil, err // the request ended before its answer, as on a network
	}
	var answer bytes.Buffer
	if err := w.Result().Write(&answer); err != nil {
		return nil, err
	}
	return http.ReadResponse(bufio.NewReader(&answer), req)
}

// memWriter is the answer memTransport records; cut when the handler
// aborted it (drop) or took the connection.
type memWriter struct {
	*httptest.ResponseRecorder
	cut bool
}

func (w *memWriter) serve(h http.Handler, r *http.Request) {
	defer func() {
		if p := recover(); p != nil {
			if p != http.ErrAbortHandler {
				panic(p)
			}
			w.cut = true
		}
	}()
	h.ServeHTTP(w, r)
}

// Hijack hands the handler a connection whose other end is gone.
func (w *memWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	w.cut = true
	c, peer := net.Pipe()
	peer.Close()
	return c, bufio.NewReadWriter(bufio.NewReader(c), bufio.NewWriter(c)), nil
}
