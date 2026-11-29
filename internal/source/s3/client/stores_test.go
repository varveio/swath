// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/source/objhttp"
)

// storeBody reads a response another store sent (testdata/stores, whose
// PROVENANCE names each request).
func storeBody(t testing.TB, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "stores", name+".xml"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func versionKeys(pg *VersionPage) []string {
	var keys []string
	for _, v := range pg.Versions {
		keys = append(keys, v.Key)
	}
	return keys
}

// TestParseVersionsCephEchoes: Ceph RGW echoes Prefix and KeyMarker
// unencoded under encoding-type=url while it encodes keys and the
// NextKeyMarker. Nothing reads the echoes, so a "%" in them (prefix
// "50%/", key marker "50%/100%done") does not fail the page.
func TestParseVersionsCephEchoes(t *testing.T) {
	pg, err := parseVersions(storeBody(t, "ceph-versions-01"))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(versionKeys(pg), []string{"50%/100%done"}) || pg.NextKeyMarker != "50%/100%done" ||
		pg.NextVersionIDMarker != "BpcYEOW3rBVmZCWpf.PxXAb5A1MQ-lU" || pg.MarkerAsSent {
		t.Fatalf("%+v", pg)
	}
	agreeVersions(t, storeBody(t, "ceph-versions-01"))
}

// TestParseListCephToken: Ceph RGW's continuation token is the last key as
// XML text, a character reference for U+0001, and is never URL-decoded.
func TestParseListCephToken(t *testing.T) {
	pg, err := parseList(storeBody(t, "ceph-receipt-token"))
	if err != nil {
		t.Fatal(err)
	}
	const key = "s3compat/20261129T160750Z-67a8/token-resume/c\x01/x"
	if len(pg.Contents) != 1 || pg.Contents[0].Key != key || pg.NextContinuationToken != key || !pg.IsTruncated {
		t.Fatalf("%+v", pg)
	}
	// Nor is a token holding what decoding would change (LocalStack's
	// and MinIO's are base64), or the echoes, which are not read.
	pg, err = parseList([]byte(`<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated>` +
		`<Prefix>50%/</Prefix><StartAfter>100%</StartAfter><ContinuationToken>%zz</ContinuationToken>` +
		`<NextContinuationToken>a+b%41==</NextContinuationToken><Contents><Key>k</Key></Contents></ListBucketResult>`))
	if err != nil || pg.NextContinuationToken != "a+b%41==" {
		t.Fatalf("%v %+v", err, pg)
	}
}

// TestParseVersionsMotoRaw: moto sends no EncodingType echo and its keys
// and markers raw, U+0001 included (not XML 1.0): they are read as sent,
// not decoded.
func TestParseVersionsMotoRaw(t *testing.T) {
	pg, err := parseVersions(storeBody(t, "moto-receipt-versions"))
	if err != nil {
		t.Fatal(err)
	}
	const p = "s3compat/20261129T153609Z-64a5/versions-order/"
	var raw int
	for _, k := range versionKeys(pg) {
		if !strings.HasPrefix(k, p) {
			t.Fatalf("key %q", k)
		}
		if strings.HasPrefix(k, p+"x\x01") {
			raw++
		}
	}
	if raw != 3 || len(pg.Versions) != 17 || pg.IsTruncated {
		t.Fatalf("%d keys with U+0001 of %d: %q", raw, len(pg.Versions), versionKeys(pg))
	}
	pg, err = parseVersions(storeBody(t, "moto-versions-03"))
	if err != nil {
		t.Fatal(err)
	}
	if pg.NextKeyMarker != "p/x\x01" || pg.Versions[0].Key != "p/x\x01" || pg.MarkerAsSent {
		t.Fatalf("%+v", pg)
	}
}

// TestParseVersionsLocalStackMarker: LocalStack encodes <Key> under
// encoding-type=url but sends NextKeyMarker as the key itself, which
// names the page's last entry. It is read as sent: decoded, "p/a+b"
// would be "p/a b", "p/a%41" "p/aA", and "p/100%" does not decode.
func TestParseVersionsLocalStackMarker(t *testing.T) {
	for _, c := range []struct {
		body, key string
		asSent    bool
	}{
		{"localstack-receipt-versions", "s3compat/20261129T153609Z-688e/versions-order/x\x01", false},
		{"localstack-plusb", "p/a+b", true},
		{"localstack-plus-00", "p/a%41", true},
		{"localstack-pct-02", "p/100%", true},
		{"localstack-pct-00", "p/0", false},
	} {
		pg, err := parseVersions(storeBody(t, c.body))
		if err != nil {
			t.Fatalf("%s: %v", c.body, err)
		}
		last := pg.Versions[len(pg.Versions)-1]
		if pg.NextKeyMarker != c.key || last.Key != c.key || last.VersionID != pg.NextVersionIDMarker || pg.MarkerAsSent != c.asSent {
			t.Errorf("%s: marker %q (as sent %v), last entry %q %q; want %q", c.body, pg.NextKeyMarker, pg.MarkerAsSent, last.Key, last.VersionID, c.key)
		}
		agreeVersions(t, storeBody(t, c.body))
	}
}

// TestParseVersionsEncodedMarkers: a marker that was encoded is decoded,
// as AWS, Ceph RGW, MinIO, SeaweedFS and s3proxy send it: the entry's
// key (AWS's "+" a space), the common prefix a page ends at, or a marker
// of the store's own that names no entry (MinIO's suffix, SeaweedFS's
// base64).
func TestParseVersionsEncodedMarkers(t *testing.T) {
	page := func(marker, vid, entries string) string {
		return `<ListVersionsResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated>` +
			`<NextKeyMarker>` + marker + `</NextKeyMarker><NextVersionIdMarker>` + vid + `</NextVersionIdMarker>` + entries + `</ListVersionsResult>`
	}
	entry := func(key, vid string) string {
		return `<Version><Key>` + key + `</Key><VersionId>` + vid + `</VersionId></Version>`
	}
	for _, c := range []struct{ name, doc, want string }{
		{"aws space", page("p/a+b", "v", entry("p/a+b", "v")), "p/a b"},
		{"aws plus", page("p/a%2Bb", "v", entry("p/a+b", "w")+entry("p/a%2Bb", "v")), "p/a+b"},
		{"ceph", page("p%2Fa%2541", "v", entry("p%2Fa%2541", "v")), "p/a%41"},
		{"prefix", page("dir+one%2F", "", entry("a", "v")+`<CommonPrefixes><Prefix>dir+one%2F</Prefix></CommonPrefixes>`), "dir one/"},
		{"minio", page("p/a%2Bb%5Bminio_cache%3Av2%2Creturn%3A%5D", "v", entry("p/a%2Bb", "v")), "p/a+b[minio_cache:v2,return:]"},
		{"seaweedfs", page("base64:cC9hK2I", "v", entry("p/a%2Bb%01", "v")), "base64:cC9hK2I"},
	} {
		pg, err := parseVersions([]byte(c.doc))
		if err != nil || pg.NextKeyMarker != c.want || pg.MarkerAsSent {
			t.Errorf("%s: %v %q (as sent %v), want %q", c.name, err, pg.NextKeyMarker, pg.MarkerAsSent, c.want)
		}
		agreeVersions(t, []byte(c.doc))
	}
}

// TestParseVersionsRawByteMarker: a marker holding a byte no URL encoding
// leaves raw was not encoded, and is taken as sent, whatever entry it
// names (Tigris writes U+FFFD in place of a control character).
func TestParseVersionsRawByteMarker(t *testing.T) {
	doc := `<ListVersionsResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated>` +
		"<NextKeyMarker>p/a+b%41�</NextKeyMarker><NextVersionIdMarker>v</NextVersionIdMarker>" +
		`<Version><Key>p%2Fa%2Bb%2541%01</Key><VersionId>v</VersionId></Version></ListVersionsResult>`
	pg, err := parseVersions([]byte(doc))
	if err != nil || pg.NextKeyMarker != "p/a+b%41�" || !pg.MarkerAsSent {
		t.Fatalf("%v %+v", err, pg)
	}
	agreeVersions(t, []byte(doc))
}

// TestParseBadKeyEscape: a key that does not decode, in a whole document,
// is the store's error, not a cut body: an invalid page, never retried.
func TestParseBadKeyEscape(t *testing.T) {
	for _, doc := range []string{
		`<ListBucketResult><EncodingType>url</EncodingType><Contents><Key>100%</Key></Contents></ListBucketResult>`,
		`<ListBucketResult><EncodingType>url</EncodingType><Contents><Key>%4</Key></Contents></ListBucketResult>`,
		`<ListVersionsResult><EncodingType>url</EncodingType><Version><Key>100%</Key><VersionId>v</VersionId></Version></ListVersionsResult>`,
		`<ListVersionsResult><EncodingType>url</EncodingType><CommonPrefixes><Prefix>%zz/</Prefix></CommonPrefixes></ListVersionsResult>`,
	} {
		var err error
		if strings.HasPrefix(doc, "<ListBucketResult") {
			_, err = parseList([]byte(doc))
		} else {
			_, err = parseVersions([]byte(doc))
		}
		if !errors.Is(err, objhttp.ErrInvalidPage) || errors.Is(err, objhttp.ErrSyntax) || !strings.Contains(err.Error(), "invalid URL escape") {
			t.Errorf("%v\n%s", err, doc)
		}
	}
}
