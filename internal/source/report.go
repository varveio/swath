// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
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
	accessKeyRe     = regexp.MustCompile(`^A[KS]IA[0-9A-Z]{16}$`)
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
// of an access point stands for a bucket, and holds colons. TENANT:BUCKET is a
// bucket of another tenant of a Ceph RGW; what looks like a host's port after
// the colon, or an AWS access key's ID before it, is none.
func ValidS3BucketName(s string) bool {
	arn := strings.HasPrefix(s, "arn:")
	if tenant, bucket, ok := strings.Cut(s, ":"); ok && !arn {
		return !portRe.MatchString(bucket) && !accessKeyRe.MatchString(tenant) && !strings.Contains(tenant+bucket, ":") &&
			ValidS3BucketName(tenant) && ValidS3BucketName(bucket)
	}
	if s == "" || s == "." || s == ".." {
		return false
	}
	for _, r := range s {
		if !('a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' || r == '.' || r == '-' || r == '_' || arn && r == ':') {
			return false
		}
	}
	return true
}

// CheckTenant refuses TENANT:BUCKET without the endpoint of the store that has
// tenants: Amazon's has none, and what was typed may be a credential.
func CheckTenant(bucket, endpoint string) error {
	if endpoint == "" && strings.Contains(bucket, ":") && !strings.HasPrefix(bucket, "arn:") {
		return errors.New("TENANT:BUCKET names a bucket of a Ceph RGW, whose address --endpoint-url gives; a bucket of Amazon S3 has no colon in its name")
	}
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

	// ErrSigned refuses an address with a signed URL's query (SignedQuery).
	ErrSigned = errors.New("its path has a signed URL's query: give the address without it, and credentials by their own options")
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
	case !valid(bucket):
		return "", "", errNotBucket
	}
	return bucket, key, nil
}

// signedParams are the parameters of a signed URL's query, in lower case, that
// are or go with its credential: AWS's signature versions 4 (x-amz-*) and 2,
// GCS's (x-goog-*), CloudFront's and Azure's.
var signedParams = regexp.MustCompile(`^(?:x-amz-.*|x-goog-.*|awsaccesskeyid|googleaccessid|key-pair-id|signature|sig)$`)

// SignedQuery is where the query of a signed URL starts in address (its ?),
// or -1: one with a parameter of signedParams, whether or not the rest
// parses. A key may hold a ? of its own, which is none.
func SignedQuery(address string) int {
	path, query, _ := strings.Cut(address, "?")
	for kv := range strings.FieldsFuncSeq(query, func(r rune) bool { return r == '&' || r == '?' || r == ';' }) {
		name, _, given := strings.Cut(kv, "=")
		if n, err := url.QueryUnescape(name); err == nil {
			name = n
		}
		if given && signedParams.MatchString(strings.ToLower(strings.TrimSpace(name))) {
			return len(path)
		}
	}
	return -1
}

// ParseObjectURI is ParseBucketURI for the address of one object, which a
// person may paste from a signed URL: a key with ? or # is refused, as its
// signature would go on into a request and its errors, and so is one with a
// control character.
func ParseObjectURI(src, scheme string) (bucket, key string, err error) {
	bucket, key, err = ParseBucketURI(src, scheme)
	switch {
	case err != nil:
		return "", "", err
	case strings.ContainsFunc(key, unicode.IsControl):
		return "", "", errors.New("its path holds a control character")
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
