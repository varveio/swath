// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/varveio/swath/internal/importer"
)

// versionFile is what an import reads of a NameNode storage directory's
// VERSION file (StorageInfo, NNStorage), Java properties beside the image
// in current/.
type versionFile struct {
	namespaceID uint32
	clusterID   string
	blockPoolID string
}

// maxVersionFile bounds what is read of a VERSION file; Hadoop writes about
// 200 bytes.
const maxVersionFile = 64 << 10

// readVersionFile reads the VERSION file at path, no more than one byte
// past maxVersionFile, for parseVersionFile to refuse.
func readVersionFile(path string) (versionFile, error) {
	f, err := openRegular("--hdfs-version-file", path)
	if err != nil {
		return versionFile{}, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, maxVersionFile+1))
	if err != nil {
		return versionFile{}, err
	}
	v, err := parseVersionFile(b)
	if err != nil {
		return v, fmt.Errorf("--hdfs-version-file %s: %w", path, err)
	}
	return v, nil
}

// openRegular opens the regular file at path, which the command line gives
// as what. Nothing else is opened: an open of a named pipe would wait for a
// writer.
func openRegular(what, path string) (*os.File, error) {
	fi, err := importer.Stat(what, path)
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, fmt.Errorf("%s %s is not a regular file", what, path)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, importer.WrapSource(err)
	}
	return f, nil
}

// parseVersionFile reads a NameNode VERSION file: storageType NAME_NODE,
// and namespaceID, clusterID and blockpoolID, each once, the last two not
// empty. Blank lines and comments (# or !) are skipped; other keys are
// ignored: cTime is when the namespace was made or upgraded, not when the
// image was saved. Values are unescaped as java.util.Properties reads them:
// Hadoop writes the file with Properties.store, which escapes ':' (in an
// IPv6 block pool ID), '=', '#' and '!' with a backslash and non-ASCII as
// \uXXXX.
func parseVersionFile(b []byte) (versionFile, error) {
	var v versionFile
	if len(b) > maxVersionFile {
		return v, fmt.Errorf("over %d bytes: Hadoop writes a few hundred", maxVersionFile)
	}
	seen := map[string]bool{}
	for line := range strings.Lines(string(b)) {
		// As Properties reads a line: the space before the key and around
		// the separator is not the value's, the space that ends it is.
		line = strings.TrimLeft(strings.TrimRight(line, "\r\n"), " \t\f")
		if line == "" || line[0] == '#' || line[0] == '!' {
			continue
		}
		k, val, ok := strings.Cut(line, "=")
		if !ok {
			return v, errors.New("a line is not key=value")
		}
		k, val = strings.TrimRight(k, " \t\f"), strings.TrimLeft(val, " \t\f")
		val, err := unescapeProperty(val)
		if err != nil {
			return v, fmt.Errorf("%s: %w", k, err)
		}
		if seen[k] {
			return v, fmt.Errorf("%s appears twice", k)
		}
		seen[k] = true
		switch k {
		case "storageType":
			if val != "NAME_NODE" {
				err = errors.New("not NAME_NODE: not a NameNode's VERSION file")
			}
		case "namespaceID":
			var n uint64
			n, err = strconv.ParseUint(val, 10, 32)
			v.namespaceID = uint32(n)
		case "clusterID":
			v.clusterID = val
		case "blockpoolID":
			v.blockPoolID = val
		}
		if (k == "clusterID" || k == "blockpoolID") && val == "" {
			err = errors.New("empty")
		}
		if err != nil {
			return v, fmt.Errorf("%s: %w", k, err)
		}
	}
	for _, k := range []string{"storageType", "namespaceID", "clusterID", "blockpoolID"} {
		if !seen[k] {
			return v, fmt.Errorf("no %s", k)
		}
	}
	return v, nil
}

// unescapeProperty undoes java.util.Properties escapes in a value: \t,
// \n, \r, \f, \uXXXX, and a backslash before any other character, which
// stands for itself. A trailing backslash, which continues the line in
// Java, is refused: Hadoop never writes one.
func unescapeProperty(s string) (string, error) {
	if !strings.Contains(s, `\`) {
		return s, nil
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' {
			b.WriteByte(s[i])
			continue
		}
		i++
		if i == len(s) {
			return "", errors.New("a line continues: not a VERSION file Hadoop writes")
		}
		switch c := s[i]; c {
		case 't':
			b.WriteByte('\t')
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 'f':
			b.WriteByte('\f')
		case 'u':
			if i+5 > len(s) {
				return "", errors.New(`a malformed \u escape`)
			}
			r, err := strconv.ParseUint(s[i+1:i+5], 16, 16)
			if err != nil {
				return "", errors.New(`a malformed \u escape`)
			}
			i += 4
			// Java writes a character outside the BMP as two escapes.
			if lo, ok := lowSurrogate(s[i+1:]); ok && r >= 0xD800 && r < 0xDC00 {
				b.WriteRune(utf16.DecodeRune(rune(r), lo))
				i += 6
				break
			}
			b.WriteRune(rune(r))
		default:
			b.WriteByte(c)
		}
	}
	return b.String(), nil
}

// lowSurrogate is the \uXXXX escape s starts with, if it is the second
// half of a surrogate pair.
func lowSurrogate(s string) (rune, bool) {
	if len(s) < 6 || s[0] != '\\' || s[1] != 'u' {
		return 0, false
	}
	r, err := strconv.ParseUint(s[2:6], 16, 16)
	return rune(r), err == nil && r >= 0xDC00 && r <= 0xDFFF
}
