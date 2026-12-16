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
)

// VersionFile is a NameNode storage directory's VERSION file
// (StorageInfo, NNStorage): Java properties beside the image in current/.
type VersionFile struct {
	NamespaceID   uint32 `json:"namespace_id"`
	ClusterID     string `json:"cluster_id"`
	BlockPoolID   string `json:"blockpool_id"`
	CTime         int64  `json:"ctime"` // the namespace's creation or upgrade time, not the checkpoint's
	LayoutVersion int32  `json:"layout_version"`
}

// maxVersionFile bounds what is read of a VERSION file; Hadoop writes about
// 200 bytes.
const maxVersionFile = 64 << 10

// readVersionFile reads the VERSION file at path, no more than one byte
// past maxVersionFile, for parseVersionFile to refuse.
func readVersionFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, maxVersionFile+1))
}

// parseVersionFile reads a NameNode VERSION file: storageType NAME_NODE,
// and namespaceID, clusterID, blockpoolID, cTime and layoutVersion, each
// once, the two IDs not empty. Blank lines and comments (# or !) are
// skipped; other keys are ignored. Values are unescaped as
// java.util.Properties reads them: Hadoop writes the file with
// Properties.store, which escapes ':' (in an IPv6 block pool ID), '=',
// '#' and '!' with a backslash and non-ASCII as \uXXXX.
func parseVersionFile(b []byte) (VersionFile, error) {
	var v VersionFile
	if len(b) > maxVersionFile {
		return v, fmt.Errorf("VERSION file over %d bytes: Hadoop writes a few hundred", maxVersionFile)
	}
	seen := map[string]bool{}
	for line := range strings.Lines(string(b)) {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' || line[0] == '!' {
			continue
		}
		k, val, ok := strings.Cut(line, "=")
		if !ok {
			return v, errors.New("VERSION file: a line is not key=value")
		}
		val, err := unescapeProperty(val)
		if err != nil {
			return v, fmt.Errorf("VERSION file: %s: %w", k, err)
		}
		if seen[k] {
			return v, fmt.Errorf("VERSION file: %s appears twice", k)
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
			v.NamespaceID = uint32(n)
		case "clusterID":
			v.ClusterID = val
		case "blockpoolID":
			v.BlockPoolID = val
		case "cTime":
			v.CTime, err = strconv.ParseInt(val, 10, 64)
		case "layoutVersion":
			var n int64
			n, err = strconv.ParseInt(val, 10, 32)
			v.LayoutVersion = int32(n)
		}
		if (k == "clusterID" || k == "blockpoolID") && val == "" {
			err = errors.New("empty")
		}
		if err != nil {
			return v, fmt.Errorf("VERSION file: %s: %w", k, err)
		}
	}
	for _, k := range []string{"storageType", "namespaceID", "clusterID", "blockpoolID", "cTime", "layoutVersion"} {
		if !seen[k] {
			return v, fmt.Errorf("VERSION file: no %s", k)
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
			b.WriteRune(rune(r))
			i += 4
		default:
			b.WriteByte(c)
		}
	}
	return b.String(), nil
}
