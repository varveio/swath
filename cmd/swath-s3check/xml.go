// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"net/url"
	"regexp"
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
		k, err := decode(c.Key, x.EncodingType)
		if err != nil {
			return nil, err
		}
		p.Keys = append(p.Keys, k)
		p.Objects = append(p.Objects, listObject{Key: k, Size: c.Size, LastModified: c.LastModified, ETag: c.ETag})
	}
	for _, c := range x.CommonPrefixes {
		k, err := decode(c.Prefix, x.EncodingType)
		if err != nil {
			return nil, err
		}
		p.Prefixes = append(p.Prefixes, k)
	}
	return p, nil
}

// version is one entry of a ListObjectVersions answer.
type version struct {
	Marker   bool // a DeleteMarker, not a Version
	Key      string
	ID       string
	Latest   bool
	Modified string
}

func (v version) String() string {
	kind := "version"
	if v.Marker {
		kind = "marker"
	}
	return fmt.Sprintf("%s %q %s latest=%v", kind, v.Key, v.ID, v.Latest)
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
	NextVersionIdMarker string
	EncodingType        string
	// Entries gathers every other child in document order: the Version and
	// DeleteMarker entries, whose interleaving is the point.
	Entries []struct {
		XMLName      xml.Name
		Key          string
		VersionId    string
		IsLatest     bool
		LastModified string
	} `xml:",any"`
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
	p := &versionsPage{Truncated: x.IsTruncated, NextVersionID: x.NextVersionIdMarker}
	var err error
	if p.NextKeyMarker, err = decode(x.NextKeyMarker, x.EncodingType); err != nil {
		return nil, err
	}
	for _, e := range x.Entries {
		if e.XMLName.Local != "Version" && e.XMLName.Local != "DeleteMarker" {
			continue
		}
		k, err := decode(e.Key, x.EncodingType)
		if err != nil {
			return nil, err
		}
		p.Entries = append(p.Entries, version{Marker: e.XMLName.Local == "DeleteMarker", Key: k, ID: e.VersionId, Latest: e.IsLatest, Modified: e.LastModified})
	}
	return p, nil
}

// decode undoes encoding-type=url as the AWS SDKs do (form encoding: '+'
// is a space).
func decode(s, encoding string) (string, error) {
	if encoding != "url" {
		return s, nil
	}
	d, err := url.QueryUnescape(s)
	if err != nil {
		return "", fmt.Errorf("%q: %w", s, err)
	}
	return d, nil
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

// uploadID is the UploadId of a CreateMultipartUpload answer.
func uploadID(body []byte) string {
	var r struct{ UploadId string }
	if xml.Unmarshal(body, &r) != nil {
		return ""
	}
	return r.UploadId
}

// upload is one entry of a ListMultipartUploads answer.
type upload struct{ Key, ID string }

// uploadsPage is one ListMultipartUploads page.
type uploadsPage struct {
	Uploads                           []upload
	Truncated                         bool
	NextKeyMarker, NextUploadIDMarker string
}

// parseUploads parses a ListMultipartUploads body.
func parseUploads(body []byte) (*uploadsPage, error) {
	var x struct {
		XMLName            xml.Name
		EncodingType       string
		IsTruncated        bool
		NextKeyMarker      string
		NextUploadIdMarker string
		Uploads            []struct{ Key, UploadId string } `xml:"Upload"`
	}
	if err := xml.Unmarshal(body, &x); err != nil {
		return nil, fmt.Errorf("ListMultipartUploads XML: %w", err)
	}
	if x.XMLName.Local != "ListMultipartUploadsResult" {
		return nil, fmt.Errorf("ListMultipartUploads answered <%s>", x.XMLName.Local)
	}
	p := &uploadsPage{Truncated: x.IsTruncated, NextUploadIDMarker: x.NextUploadIdMarker}
	var err error
	if p.NextKeyMarker, err = decode(x.NextKeyMarker, x.EncodingType); err != nil {
		return nil, err
	}
	for _, u := range x.Uploads {
		k, err := decode(u.Key, x.EncodingType)
		if err != nil {
			return nil, err
		}
		p.Uploads = append(p.Uploads, upload{k, u.UploadId})
	}
	return p, nil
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

// xmlChar reports whether XML 1.0 allows r: no C0 control but tab,
// newline and carriage return, not U+FFFE or U+FFFF.
func xmlChar(r rune) bool {
	switch r {
	case '\t', '\n', '\r':
		return true
	case 0xFFFE, 0xFFFF:
		return false
	}
	return r >= 0x20
}

// cref is a character reference to a character XML 1.0 does not allow.
var cref = regexp.MustCompile(`&#(x0*[0-8bBcCeEfF]|x0*1[0-9a-fA-F]|0*[0-8]|0*1[124-9]|0*2[0-9]|0*3[01]);`)

// unXML finds the first thing in body XML 1.0 cannot carry and the
// element holding it.
func unXML(body []byte) (string, bool) {
	at := -1
	if m := cref.FindIndex(body); m != nil {
		at = m[0]
	}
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
	open := bytes.LastIndexByte(body[:at], '<')
	if open < 0 {
		return "?", true
	}
	name := body[open+1 : at]
	if end := bytes.IndexAny(name, " />"); end >= 0 {
		name = name[:end]
	}
	return string(name), true
}
