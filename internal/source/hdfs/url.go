// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// SourceKind is the dataset source's kind, an import's and a live listing's.
const SourceKind = "hdfs"

const rootScheme = SourceKind + "://"

// ValidNameservice checks a nameservice's name: letters, digits, '.',
// '-', '_' and ':'. It is a label of the dataset's source (Root), the same
// for an import and a live listing.
func ValidNameservice(ns string) error {
	if ns == "" || strings.ContainsFunc(ns, func(r rune) bool {
		return !(r >= '0' && r <= '9' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z' || strings.ContainsRune(".-_:", r))
	}) {
		return errors.New("hdfs: the nameservice is letters, digits, '.', '-', '_' and ':'")
	}
	return nil
}

// Root is the dataset source's URI of the directory keyed prefix ("" or
// "a/b/") of nameservice ns: hdfs://NS or hdfs://NS/a/b/.
func Root(ns, prefix string) string {
	if prefix == "" {
		return rootScheme + ns
	}
	return rootScheme + ns + "/" + prefix
}

// ParseURL splits hdfs://NAMESERVICE[/path] into the nameservice and the
// key prefix of the directory path names: "" for the root, else "a/b/".
// The path is literal, not percent-decoded, and UTF-8, the names WebHDFS
// carries. It names a directory of the namespace: no component is empty,
// "." or "..", none is .snapshot, and the first is not .reserved.
func ParseURL(root string) (nameservice, prefix string, err error) {
	rest, ok := strings.CutPrefix(root, rootScheme)
	if !ok {
		return "", "", errors.New("want hdfs://NAMESERVICE[/path]")
	}
	nameservice, path, _ := strings.Cut(rest, "/")
	if err := ValidNameservice(nameservice); err != nil {
		return "", "", err
	}
	if path == "" {
		return nameservice, "", nil
	}
	path = strings.TrimSuffix(path, "/")
	if err := validPath(path); err != nil {
		return "", "", err
	}
	return nameservice, path + "/", nil
}

// validPath checks a relative path p ("a/b", no leading or trailing '/')
// as ParseURL does.
func validPath(p string) error {
	if !utf8.ValidString(p) {
		return errors.New("hdfs: the path must be UTF-8")
	}
	for i, c := range strings.Split(p, "/") {
		switch {
		case c == "" || c == "." || c == "..":
			return fmt.Errorf("hdfs: path %+q: a component is empty, . or ..", p)
		case c == ".snapshot":
			return fmt.Errorf("hdfs: path %+q is in a snapshot: Swath lists the live namespace", p)
		case i == 0 && c == ".reserved":
			return fmt.Errorf("hdfs: path %+q is reserved", p)
		}
	}
	return nil
}

// KeyPrefix is the key prefix of the directory root names.
func KeyPrefix(root string) (string, error) {
	_, prefix, err := ParseURL(root)
	return prefix, err
}

// WithPrefix names the directory of prefix (prefix up to its last '/') of
// root's nameservice, or returns root when it cannot.
func WithPrefix(root, prefix string) string {
	ns, _, err := ParseURL(root)
	if err != nil {
		return root
	}
	dir := prefix[:strings.LastIndexByte(prefix, '/')+1]
	if dir != "" && validPath(dir[:len(dir)-1]) != nil {
		return root
	}
	return Root(ns, dir)
}
