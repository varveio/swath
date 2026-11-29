// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"cmp"
	"crypto/md5"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

// quirks are the deviations from S3 measured on real stores, one switch
// each. The zero value is S3 as documented; the checks must find each
// switch, and only the checks that measure it.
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
	b2MarkersFirst   bool // a versions page sends its delete markers before its versions
	b2LatestEachPage bool // a continuation page marks its first entry latest
	b2EncodedCPOrder bool // common prefixes sorted by their encoded text
	b2NoConditional  bool // If-None-Match and If-Match answer 501
	// Tigris (2026-11-29).
	tigrisTextTokens    bool // the token is the last key as XML text (U+FFFD for what XML cannot carry)
	tigrisVersionsFirst bool // a versions page sends its versions before its delete markers
	tigrisMaxKeys       bool // max-keys over 1,000 is honored
	// Tigris and R2: a multipart upload dates from its completion, not its
	// start (AWS), so it replaces a plain PUT made while it was open.
	completionOrder bool
	// Never seen; plausible ways to get S3 wrong.
	inclusiveStartAfter bool // start-after lists the bound itself
	truncatedNoToken    bool // a truncated page carries no token
	literalPlus         bool // url encoding writes a space as %20 and leaves + as it is
	ignoreIfNoneMatch   bool // If-None-Match: * overwrites
	noEncodingEcho      bool // keys are url-encoded but the answer does not say so
	fail500             bool // every listing answers 500
	// AWS, R2 and Tigris with a signed request: a prefix that is not valid
	// UTF-8 is refused. Off, the fake reads it as U+FFFD, as AWS does unsigned.
	refuseInvalidPrefix bool
	bytePrefix          bool // never seen: an invalid-UTF-8 prefix is matched as raw bytes
	// Tigris (2026-11-29): a delimited page of a folder ending on the
	// folder's marker is final, while keys follow; NextKeyMarker is the key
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
	// Legal: a page holds at most this many entries, truncated with a
	// token, whatever max-keys asks (0: max-keys).
	shortPages int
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
	seq    int // when it became a version (an upload's start, as on AWS)
	mod    time.Time
}

type fakeBucket struct {
	versioned bool
	suspended bool                     // versioning suspended: new versions are "null"
	objs      map[string][]fakeVersion // by identity (fake.id), newest first
	spelling  map[string]string        // identity -> the key as put last
}

type fakeUpload struct {
	bucket, key string
	seq         int
	parts       map[int][]byte
}

// fake is an in-process S3 serving path-style requests for its buckets.
type fake struct {
	q       quirks
	mu      sync.Mutex
	buckets map[string]*fakeBucket
	uploads map[string]*fakeUpload
	seq     int
	puts    int
	paths   []string // every request's key path, for the safety test

	// answer, if set, may answer a request instead of the fake (a fault):
	// it returns false to let the fake handle it.
	answer func(w http.ResponseWriter, r *http.Request, key string) bool
	// drop, if set, picks requests the fake handles and then cuts the
	// connection: the write is done and its answer lost.
	drop func(r *http.Request, key string) bool
	// uploadPage, if set, is how many uploads a ListMultipartUploads page holds.
	uploadPage int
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
	f := &fake{q: q, buckets: map[string]*fakeBucket{}, uploads: map[string]*fakeUpload{}}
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
	if f.q.r2Order {
		return norm.NFC.String(key) + ":7e"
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
	case key == "" && r.Method == http.MethodGet && q.Has("uploads"):
		f.listUploads(w, name, q)
	case key == "":
		xmlError(w, 501, "NotImplemented")
	case r.Method == http.MethodDelete && q.Has("uploadId"):
		if u := f.uploads[q.Get("uploadId")]; u == nil || u.bucket != name || u.key != key {
			xmlError(w, 404, "NoSuchUpload")
			return
		}
		delete(f.uploads, q.Get("uploadId"))
		w.WriteHeader(204)
	case r.Method == http.MethodPost && q.Has("uploads"):
		f.seq++
		id := strconv.Itoa(f.seq)
		f.uploads[id] = &fakeUpload{bucket: name, key: key, seq: f.seq, parts: map[int][]byte{}}
		fmt.Fprintf(w, "<InitiateMultipartUploadResult><UploadId>%s</UploadId></InitiateMultipartUploadResult>", id)
	case r.Method == http.MethodPut && q.Has("uploadId"):
		u := f.uploads[q.Get("uploadId")]
		if u == nil {
			xmlError(w, 404, "NoSuchUpload")
			return
		}
		n, _ := strconv.Atoi(q.Get("partNumber"))
		u.parts[n] = body
		w.Header().Set("ETag", etag(body))
	case r.Method == http.MethodPost && q.Has("uploadId"):
		u := f.uploads[q.Get("uploadId")]
		if u == nil {
			xmlError(w, 404, "NoSuchUpload")
			return
		}
		delete(f.uploads, q.Get("uploadId"))
		var all []byte
		for n := 1; n <= len(u.parts); n++ {
			all = append(all, u.parts[n]...)
		}
		seq := u.seq
		if f.q.completionOrder {
			seq = 0
		}
		w.Header().Set("X-Amz-Version-Id", f.put(b, key, all, seq))
		fmt.Fprint(w, "<CompleteMultipartUploadResult/>")
	case r.Method == http.MethodPut:
		f.putObject(w, r, b, key, body)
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

// listUploads answers ListMultipartUploads, f.uploadPage uploads a page
// (all, if 0), in key and then upload id order.
func (f *fake) listUploads(w http.ResponseWriter, name string, q url.Values) {
	type up struct{ key, id string }
	var all []up
	for id, u := range f.uploads {
		if u.bucket == name && strings.HasPrefix(u.key, q.Get("prefix")) {
			all = append(all, up{u.key, id})
		}
	}
	slices.SortFunc(all, func(x, y up) int { return cmp.Or(strings.Compare(x.key, y.key), strings.Compare(x.id, y.id)) })
	km, um := q.Get("key-marker"), q.Get("upload-id-marker")
	all = slices.DeleteFunc(all, func(u up) bool { return u.key < km || u.key == km && u.id <= um })
	truncated := f.uploadPage > 0 && len(all) > f.uploadPage
	if truncated {
		all = all[:f.uploadPage]
	}
	var out bytes.Buffer
	fmt.Fprintf(&out, "<ListMultipartUploadsResult><EncodingType>url</EncodingType><IsTruncated>%v</IsTruncated>", truncated)
	if truncated {
		last := all[len(all)-1]
		fmt.Fprintf(&out, "<NextKeyMarker>%s</NextKeyMarker><NextUploadIdMarker>%s</NextUploadIdMarker>", url.QueryEscape(last.key), last.id)
	}
	for _, u := range all {
		fmt.Fprintf(&out, "<Upload><Key>%s</Key><UploadId>%s</UploadId></Upload>", url.QueryEscape(u.key), u.id)
	}
	out.WriteString("</ListMultipartUploadsResult>")
	w.Write(out.Bytes())
}

func etag(b []byte) string {
	s := md5.Sum(b)
	return `"` + hex.EncodeToString(s[:]) + `"`
}

func (f *fake) newID() string { return fmt.Sprintf("v%06d", f.seq) }

func (f *fake) putObject(w http.ResponseWriter, r *http.Request, b *fakeBucket, key string, body []byte) {
	switch {
	case len(key) > 1024:
		xmlError(w, 400, "KeyTooLongError")
		return
	case strings.ContainsRune(key, 0):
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
	case im != "" && !exists:
		xmlError(w, 404, "NoSuchKey")
		return
	case im != "" && im != etag(vs[0].body):
		xmlError(w, 412, "PreconditionFailed")
		return
	}
	id := f.put(b, key, body, 0)
	if !b.versioned && f.q.r2VersionIDs {
		id = fmt.Sprintf("r2%08x", f.seq)
	}
	w.Header().Set("X-Amz-Version-Id", id)
	w.Header().Set("ETag", etag(body))
}

// put adds a version of key; seq 0 is now. It returns the version id.
func (f *fake) put(b *fakeBucket, key string, body []byte, seq int) string {
	f.seq++
	f.puts++
	if seq == 0 {
		seq = f.seq
	}
	id := f.id(key)
	v := fakeVersion{id: f.newID(), body: body, seq: seq, mod: time.Now()}
	if b.suspended { // the new version is "null", replacing the null one
		v.id = "null"
		vs := append(slices.DeleteFunc(b.objs[id], func(x fakeVersion) bool { return x.id == "null" }), v)
		slices.SortStableFunc(vs, func(x, y fakeVersion) int { return y.seq - x.seq })
		b.objs[id] = vs
	} else if !b.versioned {
		v.id = "null"
		if cur := b.objs[id]; len(cur) > 0 && cur[0].seq > seq {
			return v.id // a write that dates from earlier does not replace a later one
		}
		b.objs[id] = []fakeVersion{v}
	} else {
		vs := append(b.objs[id], v)
		slices.SortStableFunc(vs, func(x, y fakeVersion) int { return y.seq - x.seq })
		b.objs[id] = vs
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
		if !f.q.tigrisTextTokens {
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
		case byToken && !f.q.tigrisTextTokens:
			return f.sortForm(k) > f.sortForm(bound)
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
		if cp && bound != "" && !byToken && entry <= bound {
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
		tok := "t" + hex.EncodeToString([]byte(lastEntry))
		if f.q.tigrisTextTokens {
			tok = xmlText(lastEntry)
		}
		out.WriteString("<NextContinuationToken>")
		xml.EscapeText(&out, []byte(tok))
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
	encURL := q.Get("encoding-type") == "url"
	var out bytes.Buffer
	out.WriteString("<ListVersionsResult>")
	if encURL {
		out.WriteString("<EncodingType>url</EncodingType>")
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
		fmt.Fprintf(&out, "<%s><Key>", tag)
		xml.EscapeText(&out, []byte(f.enc(e.key, encURL)))
		fmt.Fprintf(&out, "</Key><VersionId>%s</VersionId><IsLatest>%v</IsLatest><LastModified>2026-11-29T00:00:%02dZ</LastModified></%s>",
			e.v.id, latest, e.v.seq%60, tag)
	}
	if truncated {
		lastE := page[len(page)-1]
		if f.q.b2MarkersFirst || f.q.tigrisVersionsFirst {
			lastE = all[start+max-1]
		}
		marker := f.enc(lastE.key, encURL)
		if f.q.tigrisTextMarkers {
			marker = xmlText(lastE.key)
		}
		out.WriteString("<NextKeyMarker>")
		if f.q.rawMarkers {
			out.WriteString(lastE.key)
		} else {
			xml.EscapeText(&out, []byte(marker))
		}
		fmt.Fprintf(&out, "</NextKeyMarker><NextVersionIdMarker>%s</NextVersionIdMarker>", lastE.v.id)
	}
	out.WriteString("</ListVersionsResult>")
	w.Write(out.Bytes())
}

// TestFakeAbortChecksKey: the fake aborts an upload only at its own bucket
// and key, so a cleanup test cannot pass on a wrong target.
func TestFakeAbortChecksKey(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("abort")
	k := tt.key("k")
	resp, err := tt.send(tt.bucket, &request{Method: http.MethodPost, Key: k, Query: [][2]string{{"uploads", ""}}})
	if err != nil {
		t.Fatal(err)
	}
	id := uploadID(resp.Body)
	for _, s := range []*store{tt.bucket, tt.vers} {
		key := k + "-other"
		if s == tt.vers {
			key = k
		}
		resp, err := tt.send(s, &request{Method: http.MethodDelete, Key: key, Query: [][2]string{{"uploadId", id}}})
		if err != nil || resp.Status != 404 {
			t.Errorf("abort at %s %q: %v %v, want 404", s.bucket, key, resp, err)
		}
	}
	if len(e.left()) != 1 {
		t.Errorf("the upload was aborted from the wrong target: %v", e.left())
	}
}
