// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"unicode"
)

// Shared format and identifier patterns for native report validation and
// importers. Keeping them here keeps github.com/varveio/swath/report
// dependency-light while preventing grammar drift with internal/importer.
const (
	BQProjectPattern     = `^([a-z0-9.-]+:)?[a-z][a-z0-9-]*[a-z0-9]$`
	BQDatasetPattern     = `^[A-Za-z0-9_]+$`
	GCSBucketNamePattern = `^[a-z0-9]([a-z0-9._-]*[a-z0-9])?$`
	BQLocationPattern    = `^[A-Za-z0-9-]+$`
	S3RegionPattern      = `^[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`
)

var (
	bqProjectRe     = regexp.MustCompile(BQProjectPattern)
	bqDatasetRe     = regexp.MustCompile(BQDatasetPattern)
	gcsBucketNameRe = regexp.MustCompile(GCSBucketNamePattern)
	bqLocationRe    = regexp.MustCompile(BQLocationPattern)
	s3RegionRe      = regexp.MustCompile(S3RegionPattern)
	portRe          = regexp.MustCompile(`^[0-9]{1,5}$`)
	accessKeyRe     = regexp.MustCompile(`^[0-9A-Z]{20}$`)
	tenantRe        = regexp.MustCompile(`^[A-Za-z0-9_]{1,64}$`)
	tenantBucketRe  = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	s3ARNRe         = regexp.MustCompile(`^arn:[a-z0-9-]+:[a-z0-9-]+:[a-z0-9-]*:[0-9]*:[A-Za-z0-9:._-]+$`)
	amazonRe        = regexp.MustCompile(`(?i)(^|\.)amazonaws\.com(\.cn)?\.?$`)
)

// ValidBQProject reports whether s is a valid BigQuery project ID (including
// legacy domain-scoped project IDs such as example.com:logs).
func ValidBQProject(s string) bool { return bqProjectRe.MatchString(s) }

// ValidBQDataset reports whether s is a valid BigQuery dataset name.
func ValidBQDataset(s string) bool { return bqDatasetRe.MatchString(s) }

// ValidGCSBucketName reports whether s is a bare GCS bucket name.
func ValidGCSBucketName(s string) bool { return gcsBucketNameRe.MatchString(s) }

// ValidS3BucketName reports whether s can name a bucket of S3 or of a store
// that speaks its API: ASCII letters, digits, '.', '-' and '_', not "." or
// "..". Uppercase letters and '_' are in names Amazon gave before 2018. The ARN
// of an access point stands for a bucket, and holds colons. TENANT:BUCKET
// (TenantBucket) is a bucket of another tenant of a Ceph RGW.
func ValidS3BucketName(s string) bool {
	if strings.Contains(s, ":") {
		return s3ARNRe.MatchString(s) || TenantBucket(s)
	}
	if s == "" || s == "." || s == ".." {
		return false
	}
	for _, r := range s {
		if !('a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' || r == '.' || r == '-' || r == '_') {
			return false
		}
	}
	return true
}

// TenantBucket reports whether s has the form TENANT:BUCKET, as narrowly as the
// two are named, since NAME:SECRET has a colon too. TENANT is what Ceph takes
// for one, letters, digits and _, of 1 to 64 characters, but not 20 capitals
// and digits, an access key's ID. BUCKET is a name S3 gives today: 3 to 63
// lowercase letters, digits, '.' and '-', a letter or digit at each end, and
// not 3 to 5 digits, which read as a port.
func TenantBucket(s string) bool {
	tenant, bucket, _ := strings.Cut(s, ":")
	return tenantRe.MatchString(tenant) && !accessKeyRe.MatchString(tenant) && tenantBucketRe.MatchString(bucket) && !portRe.MatchString(bucket)
}

// tenants are the TENANT:BUCKET that AcceptTenant took in this process.
var tenants sync.Map

// AcceptTenant refuses a bucket TENANT:BUCKET without the endpoint of a store
// that has tenants: Amazon's has none, and what was typed may be a credential.
// One it accepts is a bucket's name from then on, which RedactRoot shows; any
// other bucket is accepted as it is.
func AcceptTenant(bucket, endpoint string) error {
	if !strings.Contains(bucket, ":") || s3ARNRe.MatchString(bucket) {
		return nil
	}
	host := endpoint
	if u, err := url.Parse(endpoint); err == nil && u.Host != "" {
		host = u.Hostname()
	}
	if host == "" || amazonRe.MatchString(host) || !TenantBucket(bucket) {
		tenants.Delete(bucket)
		return ErrTenant
	}
	tenants.Store(bucket, true)
	return nil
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

func hasControlOrSpace(s string) bool {
	return strings.ContainsFunc(s, func(r rune) bool {
		return r <= 0x20 || r == 0x7f
	})
}

// ParseBQSource validates a bq://PROJECT.DATASET BigQuery dataset URI
// (including domain-scoped project IDs) without echoing credentials.
func ParseBQSource(src string) (project, dataset string, err error) {
	scheme, rest, ok := strings.Cut(src, "://")
	if !ok || !strings.EqualFold(scheme, "bq") || strings.ContainsAny(rest, "?#@/%") || hasControlOrSpace(rest) {
		return "", "", errors.New("want bq://PROJECT.DATASET, the linked BigQuery dataset")
	}
	i := strings.LastIndexByte(rest, '.')
	if i < 0 || !ValidBQProject(rest[:i]) || !ValidBQDataset(rest[i+1:]) {
		return "", "", errors.New("want bq://PROJECT.DATASET, the linked BigQuery dataset")
	}
	return rest[:i], rest[i+1:], nil
}

var (
	errNoBucket  = errors.New("no bucket")
	errNotBucket = errors.New("not a bucket name: want letters, digits, '.', '-' and '_', with no credentials, port, query or fragment")
	// A GCS name has no capital, and a letter or digit at each end.
	errNotGCSBucket = errors.New("not a bucket name: want lowercase letters, digits, '.', '-' and '_', a letter or digit at each end, with no credentials, port, query or fragment")

	// ErrSigned refuses an address with a signed URL's query (SignedQuery).
	ErrSigned = errors.New("its path has a signed URL's query: give the address without it, and credentials by their own options (to list keys with such a name, list the prefix before it, with --include)")

	// ErrTenant refuses NAME:SECRET, and TENANT:BUCKET where it is no bucket
	// (AcceptTenant).
	ErrTenant = errors.New("a colon in a bucket's name is refused, as it may be a credential: s3://TENANT:BUCKET, a bucket of a Ceph RGW's tenant, needs that store's endpoint (--endpoint-url), a tenant of letters, digits and _, and a bucket of 3 to 63 lowercase letters, digits, . and -")
)

// ParseBucketURI splits SCHEME://BUCKET[/KEY], SCHEME in any case, for the
// scheme given, s3 or gs. It is the one reading of a bucket's address, for a
// listing's SOURCE and an import's. The key is the store's, as it is: ?, # and
// % are characters of it, and no escape is decoded. A program builds such an
// address from a key's own bytes, so the query of a signed URL is refused where
// a person types one: by registry.Lookup, and by ParseObjectURI. No error
// quotes src.
func ParseBucketURI(src, scheme string) (bucket, key string, err error) {
	got, rest, ok := strings.Cut(src, "://")
	if !ok || !strings.EqualFold(got, scheme) {
		return "", "", fmt.Errorf("want %s://BUCKET[/PATH]", scheme)
	}
	bucket, key, _ = strings.Cut(rest, "/")
	valid := ValidS3BucketName
	if scheme == "gs" {
		valid = ValidGCSBucketName
	}
	switch {
	case bucket == "":
		return "", "", errNoBucket
	case !valid(bucket) && scheme == "gs":
		return "", "", errNotGCSBucket
	case !valid(bucket):
		return "", "", errNotBucket
	}
	return bucket, key, nil
}

// separator is a ? or # of an address, or one that was percent-encoded, once or
// more.
var separator = regexp.MustCompile(`[?#]|%(?:25)*(?:3[Ff]|23)`)

// signedParam is a parameter, given a value, that is or goes with the credential
// of a signed URL: AWS's signature versions 4 (x-amz-*) and 2, GCS's
// (x-goog-*), CloudFront's, those of Azure's shared access signature, and a
// token.
var signedParam = regexp.MustCompile(`(?i)(?:^|[?#&;])\s*(?:x-amz-[a-z0-9-]+|x-goog-[a-z0-9-]+|awsaccesskeyid|googleaccessid|key-pair-id|signature|sig|se|sp|sv|sr|token|access_token|delegation)\s*=`)

// SignedQuery is where the query (or fragment) of a signed URL starts in
// address, or -1: a separator, after which signedParam is found. Both are found
// as they are and percent-encoded. A key may hold a ? of its own, which is
// none.
func SignedQuery(address string) int {
	for _, at := range separator.FindAllStringIndex(address, -1) {
		if signedParam.MatchString(unescape(address[at[1]:])) {
			return at[0]
		}
	}
	return -1
}

// unescape is s with its percent-encoding undone, however often it was applied.
// What is no escape stays.
func unescape(s string) string {
	for range 8 {
		next := escaped.ReplaceAllStringFunc(s, func(e string) string {
			b, _ := hex.DecodeString(e[1:])
			return string(b)
		})
		if next == s {
			break
		}
		s = next
	}
	return s
}

var escaped = regexp.MustCompile(`%[0-9A-Fa-f]{2}`)

// ParseObjectURI is ParseBucketURI for the address of one object, which a
// person may paste from a signed URL: a key with ? or # is refused, as its
// signature would go on into a request and its errors, and so is one with a
// control character.
func ParseObjectURI(src, scheme string) (bucket, key string, err error) {
	bucket, key, err = ParseBucketURI(src, scheme)
	switch {
	case err != nil:
		return "", "", err
	case strings.Contains(bucket, ":") && strings.Contains(unescape(key), "@"):
		return "", "", ErrTenant // NAME:SECRET@, its secret with a /
	case strings.ContainsFunc(key, unicode.IsControl):
		return "", "", errors.New("its path holds a control character")
	case SignedQuery(key) >= 0 && !strings.ContainsAny(key, "?#"): // percent-encoded
		return "", "", ErrSigned
	case strings.ContainsAny(key, "?#"):
		return "", "", fmt.Errorf("its path holds ? or #, as a signed URL does: want %s://BUCKET/PATH alone, and credentials by their own options", scheme)
	}
	return bucket, key, nil
}

// ParseBucketURL is ParseBucketURI, its errors naming u, redacted.
func ParseBucketURL(u, scheme string) (bucket, prefix string, err error) {
	bucket, prefix, err = ParseBucketURI(u, scheme)
	return bucket, prefix, addressError(u, scheme, RedactRoot(u), err)
}

// ParseObjectURL is ParseObjectURI, its errors naming u, redacted.
func ParseObjectURL(u, scheme string) (bucket, key string, err error) {
	bucket, key, err = ParseObjectURI(u, scheme)
	return bucket, key, addressError(u, scheme, RedactObject(u), err)
}

// addressError is err, the refusal of the address u, naming it as shown.
func addressError(u, scheme, shown string, err error) error {
	got, rest, ok := strings.Cut(u, "://")
	switch {
	case err == nil:
		return nil
	case !ok || !strings.EqualFold(got, scheme) || rest == "":
		article := "a"
		if scheme == "s3" {
			article = "an"
		}
		return fmt.Errorf("not %s %s://bucket[/prefix] URL: %q", article, scheme, shown)
	case errors.Is(err, errNoBucket):
		return fmt.Errorf("no bucket in %q", shown)
	}
	return fmt.Errorf("%q: %w", shown, err)
}
