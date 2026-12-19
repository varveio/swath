// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// listPage is a ListObjectsV2 answer, keys decoded when the store says it
// encoded them (EncodingType url), each list in the order sent.
type listPage struct {
	Keys         []string
	Objects      []listObject // the keys' metadata, in the same order
	Prefixes     []string
	Truncated    bool
	Token        string // NextContinuationToken
	KeyCount     *int
	EncodingType string
	exchanges    []int // the check's exchanges it was read from
}

type listXML struct {
	XMLName               xml.Name
	IsTruncated           bool
	NextContinuationToken string
	KeyCount              *int
	EncodingType          string
	Contents              []struct {
		Key          string
		Size         *int64
		LastModified string
		ETag         string
	}
	CommonPrefixes []struct{ Prefix string }
}

// listObject is a listed object's metadata as sent.
type listObject struct {
	Key          string
	Size         *int64 // nil when absent
	LastModified string
	ETag         string
}

// parseList parses a ListObjectsV2 body.
func parseList(body []byte) (*listPage, error) {
	var x listXML
	if err := xml.Unmarshal(body, &x); err != nil {
		return nil, fmt.Errorf("ListObjectsV2 XML: %w", err)
	}
	if x.XMLName.Local != "ListBucketResult" {
		return nil, fmt.Errorf("ListObjectsV2 answered 200 with <%s> (%s)", x.XMLName.Local, errorCode(body))
	}
	p := &listPage{Truncated: x.IsTruncated, Token: x.NextContinuationToken, KeyCount: x.KeyCount, EncodingType: x.EncodingType}
	for _, c := range x.Contents {
		k, err := decode("Key", c.Key, x.EncodingType)
		if err != nil {
			return nil, err
		}
		p.Keys = append(p.Keys, k)
		p.Objects = append(p.Objects, listObject{Key: k, Size: c.Size, LastModified: c.LastModified, ETag: c.ETag})
	}
	for _, c := range x.CommonPrefixes {
		k, err := decode("Prefix", c.Prefix, x.EncodingType)
		if err != nil {
			return nil, err
		}
		p.Prefixes = append(p.Prefixes, k)
	}
	return p, nil
}

// version is one entry of a ListObjectVersions answer.
type version struct {
	Marker bool // a DeleteMarker, not a Version
	Key    string
	ID     string
	Latest bool
}

// versionsPage is a ListObjectVersions answer, its Version and DeleteMarker
// entries in one list in the order sent.
type versionsPage struct {
	Entries                      []version
	Truncated                    bool
	NextKeyMarker, NextVersionID string
}

type versionsXML struct {
	XMLName             xml.Name
	IsTruncated         bool
	NextKeyMarker       string
	NextVersionIDMarker string `xml:"NextVersionIdMarker"`
	EncodingType        string
	// Entries gathers every other child in document order: the Version and
	// DeleteMarker entries, whose interleaving is the point.
	Entries []struct {
		XMLName   xml.Name
		Key       string
		VersionID string `xml:"VersionId"`
		IsLatest  bool
	} `xml:",any"`
}

// objectsForVersions reports whether body, a 200 answer to a versions
// listing, is an object listing: the store ignored the versions
// subresource (Apache Ozone 2.1.0's gateway), so it does not list versions.
func objectsForVersions(body []byte) bool {
	var x struct{ XMLName xml.Name }
	return xml.Unmarshal(body, &x) == nil && x.XMLName.Local == "ListBucketResult"
}

// parseVersions parses a ListObjectVersions body.
func parseVersions(body []byte) (*versionsPage, error) {
	var x versionsXML
	if err := xml.Unmarshal(body, &x); err != nil {
		return nil, fmt.Errorf("ListObjectVersions XML: %w", err)
	}
	if x.XMLName.Local != "ListVersionsResult" {
		return nil, fmt.Errorf("ListObjectVersions answered 200 with <%s> (%s)", x.XMLName.Local, errorCode(body))
	}
	p := &versionsPage{Truncated: x.IsTruncated, NextVersionID: x.NextVersionIDMarker}
	var err error
	if p.NextKeyMarker, err = decode("NextKeyMarker", x.NextKeyMarker, x.EncodingType); err != nil {
		return nil, err
	}
	for _, e := range x.Entries {
		if e.XMLName.Local != "Version" && e.XMLName.Local != "DeleteMarker" {
			continue
		}
		k, err := decode("Key", e.Key, x.EncodingType)
		if err != nil {
			return nil, err
		}
		p.Entries = append(p.Entries, version{Marker: e.XMLName.Local == "DeleteMarker", Key: k, ID: e.VersionID, Latest: e.IsLatest})
	}
	return p, nil
}

// decode undoes encoding-type=url as the AWS SDKs do (form encoding: '+'
// is a space) on the text of element elem. A value that does not decode
// is an undecodable.
func decode(elem, s, encoding string) (string, error) {
	if encoding != "url" {
		return s, nil
	}
	d, err := url.QueryUnescape(s)
	if err != nil {
		return "", &undecodable{elem, s, err}
	}
	return d, nil
}

// undecodable is a value an answer says it url-encoded (EncodingType url)
// that does not decode, such as a raw % in a key: the element holding it,
// the value as sent, and why.
type undecodable struct {
	elem, value string
	err         error
}

func (e *undecodable) Error() string {
	return fmt.Sprintf("<%s> %s does not decode (%v)", e.elem, quoteKey(e.value), e.err)
}

// errorCode is the Code of an S3 error body, "" if none.
func errorCode(body []byte) string {
	var e struct {
		XMLName xml.Name
		Code    string
	}
	if xml.Unmarshal(body, &e) != nil || e.XMLName.Local != "Error" {
		return ""
	}
	return e.Code
}

// xmlCarries reports whether XML 1.0 text can hold s: valid UTF-8 of
// characters XML allows.
func xmlCarries(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if !xmlChar(r) {
			return false
		}
	}
	return true
}

// xmlChar reports whether XML 1.0's Char allows r: tab, newline,
// carriage return, U+0020 to U+D7FF, U+E000 to U+FFFD, and U+10000 to
// U+10FFFF (so no other C0 control, surrogate, U+FFFE or U+FFFF).
func xmlChar(r rune) bool {
	switch {
	case r == '\t', r == '\n', r == '\r':
		return true
	case r < 0x20, r >= 0xD800 && r <= 0xDFFF, r == 0xFFFE, r == 0xFFFF:
		return false
	}
	return r <= unicode.MaxRune
}

// cref is a numeric character reference; badRef judges its value.
var cref = regexp.MustCompile(`&#(x[0-9a-fA-F]+|[0-9]+);`)

// literal is a CDATA section or a comment: what looks like a character
// reference in one is text.
var literal = regexp.MustCompile(`(?s)<!\[CDATA\[.*?\]\]>|<!--.*?-->`)

// badRef is the offset of the first character reference in body to a
// character XML 1.0 does not allow, or -1. References inside a CDATA
// section or a comment are not references.
func badRef(body []byte) int {
	text := literal.FindAllIndex(body, -1)
	for _, m := range cref.FindAllSubmatchIndex(body, -1) {
		if slices.ContainsFunc(text, func(l []int) bool { return l[0] <= m[0] && m[0] < l[1] }) {
			continue
		}
		num, base := string(body[m[2]:m[3]]), 10
		if h, ok := strings.CutPrefix(num, "x"); ok {
			num, base = h, 16
		}
		v, err := strconv.ParseUint(num, base, 32)
		if err != nil || v > unicode.MaxRune || !xmlChar(rune(v)) {
			return m[0]
		}
	}
	return -1
}

// unXML finds the first thing in body XML 1.0 cannot carry, raw or as a
// character reference, and the element open where it is: the innermost
// element the body before it has started and not ended, "?" if none.
func unXML(body []byte) (string, bool) {
	at := badRef(body)
	for i := 0; i < len(body) && (at < 0 || i < at); {
		r, n := utf8.DecodeRune(body[i:])
		if r == utf8.RuneError && n == 1 || !xmlChar(r) {
			at = i
			break
		}
		i += n
	}
	if at < 0 {
		return "", false
	}
	// The body before the fault is read as XML tokens, without the checks
	// that need the rest (tags matched, names resolved): it ends where the
	// fault is, or earlier at some other fault, which leaves the elements
	// open up to there.
	d := xml.NewDecoder(bytes.NewReader(body[:at]))
	var open []string
	for {
		tok, err := d.RawToken()
		if err != nil {
			break
		}
		switch e := tok.(type) {
		case xml.StartElement:
			open = append(open, e.Name.Local)
		case xml.EndElement:
			if len(open) > 0 {
				open = open[:len(open)-1]
			}
		}
	}
	if len(open) == 0 {
		return "?", true
	}
	return open[len(open)-1], true
}
