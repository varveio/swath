// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"regexp"
	"strings"
)

// Shared format and identifier patterns for native report validation and
// importers. Keeping them here keeps github.com/varveio/swath/report
// dependency-light while preventing grammar drift with internal/importer.
const (
	BQProjectPattern     = `^([a-z0-9.-]+:)?[a-z][a-z0-9-]*[a-z0-9]$`
	BQDatasetPattern     = `^[A-Za-z0-9_]+$`
	GCSBucketNamePattern = `^[a-z0-9][a-z0-9._-]*[a-z0-9]$`
	BQLocationPattern    = `^[A-Za-z0-9-]+$`
	S3RegionPattern      = `^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`
)

var (
	bqProjectRe     = regexp.MustCompile(BQProjectPattern)
	bqDatasetRe     = regexp.MustCompile(BQDatasetPattern)
	gcsBucketNameRe = regexp.MustCompile(GCSBucketNamePattern)
	bqLocationRe    = regexp.MustCompile(BQLocationPattern)
	s3RegionRe      = regexp.MustCompile(S3RegionPattern)
)

// ValidBQProject reports whether s is a valid BigQuery project ID (including
// legacy domain-scoped project IDs such as example.com:logs).
func ValidBQProject(s string) bool { return bqProjectRe.MatchString(s) }

// ValidBQDataset reports whether s is a valid BigQuery dataset name.
func ValidBQDataset(s string) bool { return bqDatasetRe.MatchString(s) }

// ValidGCSBucketName reports whether s is a bare GCS bucket name.
func ValidGCSBucketName(s string) bool { return gcsBucketNameRe.MatchString(s) }

// ValidS3BucketName reports whether s uses only valid S3/objfile bucket
// characters (lowercase ASCII letters, digits, '.', '-', '_') and is not empty,
// "." or "..".
func ValidS3BucketName(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	for _, r := range s {
		if !('a' <= r && r <= 'z' || '0' <= r && r <= '9' || r == '.' || r == '-' || r == '_') {
			return false
		}
	}
	return true
}

// ValidBQLocation reports whether s is a valid BigQuery location identifier.
func ValidBQLocation(s string) bool { return bqLocationRe.MatchString(s) }

// ValidS3Region reports whether s is a valid S3 region name.
func ValidS3Region(s string) bool { return s3RegionRe.MatchString(s) }

// ValidURIScheme reports whether s is a syntactically valid RFC 3986 URI scheme.
func ValidURIScheme(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if i == 0 {
			if !isAlpha {
				return false
			}
		} else if !isAlpha && !isDigit && c != '+' && c != '-' && c != '.' {
			return false
		}
	}
	return true
}

func hasControl(s string) bool {
	return strings.ContainsFunc(s, func(r rune) bool {
		return r < 0x20 || r == 0x7f
	})
}

func hasControlOrSpace(s string) bool {
	return strings.ContainsFunc(s, func(r rune) bool {
		return r <= 0x20 || r == 0x7f
	})
}

func hasUnsafeDecodedPath(p string) bool {
	return strings.ContainsFunc(p, func(r rune) bool {
		return r == '?' || r == '#' || r == '%' || r < 0x20 || r == 0x7f
	})
}

// RedactURI redacts any remote URI that may carry credentials, userinfo,
// explicit ports, queries, fragments, or malformed/unsafe escapes, while
// leaving local filesystem paths and clean remote URIs (including literal '%'
// in S3/GCS/Azure object keys) unchanged.
func RedactURI(raw string) string {
	scheme, rest, ok := strings.Cut(raw, "://")
	if !ok {
		return raw
	}
	if !ValidURIScheme(scheme) {
		return "[redacted]"
	}
	authority, key, _ := strings.Cut(rest, "/")
	if strings.ContainsAny(raw, "?#") || strings.ContainsAny(authority, "@:") || hasControlOrSpace(authority) {
		return scheme + "://[redacted]"
	}
	if scheme == "s3" || scheme == "gs" || scheme == "az" {
		if hasControl(key) {
			return scheme + "://[redacted]"
		}
		return raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || hasUnsafeDecodedPath(u.Path) || hasControlOrSpace(u.Host) {
		return scheme + "://[redacted]"
	}
	return raw
}

// ParseBQSource validates a bq://PROJECT.DATASET BigQuery dataset URI
// (including domain-scoped project IDs) without echoing credentials.
func ParseBQSource(src string) (project, dataset string, err error) {
	rest, ok := strings.CutPrefix(src, "bq://")
	if !ok || strings.ContainsAny(rest, "?#@/%") || hasControlOrSpace(rest) {
		return "", "", errors.New("want bq://PROJECT.DATASET, the linked BigQuery dataset")
	}
	i := strings.LastIndexByte(rest, '.')
	if i < 0 || !ValidBQProject(rest[:i]) || !ValidBQDataset(rest[i+1:]) {
		return "", "", errors.New("want bq://PROJECT.DATASET, the linked BigQuery dataset")
	}
	return rest[:i], rest[i+1:], nil
}

// ParseBucketURI validates an s3:// or gs:// bucket URI, rejecting empty
// authorities, userinfo, explicit ports, queries, fragments, whitespace, and
// control characters without echoing raw secrets. Literal '%' characters in
// object keys (such as s3://reports/100%/manifest.json) are preserved.
func ParseBucketURI(src, wantScheme string) (bucket, key string, err error) {
	scheme, rest, ok := strings.Cut(src, "://")
	if !ok || scheme != wantScheme {
		return "", "", fmt.Errorf("want %s://BUCKET[/PATH]", wantScheme)
	}
	authority, key, _ := strings.Cut(rest, "/")
	switch {
	case authority == "":
		return "", "", errors.New("no bucket")
	case strings.ContainsAny(authority, "@?#:"):
		return "", "", fmt.Errorf("not a bucket name; the %s:// URI takes no credentials, port, query or fragment", scheme)
	case hasControlOrSpace(authority):
		return "", "", errors.New("not a bucket name")
	case strings.ContainsAny(src, "?#"):
		return "", "", fmt.Errorf("the %s:// URI takes no query or fragment", scheme)
	case hasControl(key):
		return "", "", fmt.Errorf("the %s:// URI contains control characters", scheme)
	}
	switch scheme {
	case "gs":
		if !ValidGCSBucketName(authority) {
			return "", "", errors.New("not a bucket name")
		}
	case "s3":
		if !ValidS3BucketName(authority) {
			return "", "", errors.New("not a bucket name")
		}
	}
	return authority, key, nil
}

// errSize refuses a size ParseSize cannot read, naming its units.
var errSize = errors.New("want a size such as 1K, 1.5GiB or 256MB: bytes, or K, M, G, T, KiB, MiB, GiB, TiB (binary) or KB, MB, GB, TB (decimal)")

// ParseSize is swath's one size syntax (filters, part sizes, and query byte
// limits): a non-negative decimal number and an optional unit, in any case:
// B or none bytes; K, M, G, T and KiB, MiB, GiB, TiB binary; KB, MB, GB, TB
// decimal. It must come to a whole number of bytes below 8EiB.
func ParseSize(text string) (int64, error) {
	s := strings.ToLower(strings.TrimSpace(text))
	i := 0
	for i < len(s) && (s[i] >= '0' && s[i] <= '9' || s[i] == '.') {
		i++
	}
	num, unit := s[:i], strings.TrimSpace(s[i:])
	mult := map[string]int64{
		"": 1, "b": 1,
		"k": 1 << 10, "kib": 1 << 10, "kb": 1e3,
		"m": 1 << 20, "mib": 1 << 20, "mb": 1e6,
		"g": 1 << 30, "gib": 1 << 30, "gb": 1e9,
		"t": 1 << 40, "tib": 1 << 40, "tb": 1e12,
	}
	m, ok := mult[unit]
	r, parsed := new(big.Rat).SetString(num)
	if num == "" || !ok || !parsed {
		return 0, errSize
	}
	r.Mul(r, new(big.Rat).SetInt64(m))
	switch {
	case !r.IsInt():
		return 0, errors.New("want a whole number of bytes: give a unit for a fraction (1.5K)")
	case !r.Num().IsInt64():
		return 0, errors.New("want a size below 8EiB")
	}
	return r.Num().Int64(), nil
}
