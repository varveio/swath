// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// VersionFile is a NameNode storage directory's VERSION file
// (StorageInfo, NNStorage): Java properties beside the image in current/.
type VersionFile struct {
	NamespaceID   uint32 `json:"namespace_id"`
	ClusterID     string `json:"cluster_id"`
	BlockpoolID   string `json:"blockpool_id"`
	CTime         int64  `json:"ctime"` // the namespace's creation or upgrade time, not the checkpoint's
	LayoutVersion int32  `json:"layout_version"`
}

// maxVersionFile bounds what is read of a VERSION file; Hadoop writes about
// 200 bytes.
const maxVersionFile = 64 << 10

// ParseVersionFile reads a NameNode VERSION file: storageType NAME_NODE,
// and namespaceID, clusterID, blockpoolID, cTime and layoutVersion, each
// once. Blank lines and comments (# or !) are skipped; other keys are
// ignored.
func ParseVersionFile(b []byte) (VersionFile, error) {
	var v VersionFile
	if len(b) > maxVersionFile {
		return v, fmt.Errorf("VERSION file of %d bytes: Hadoop writes a few hundred", len(b))
	}
	seen := map[string]bool{}
	s := bufio.NewScanner(bytes.NewReader(b))
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		if line == "" || line[0] == '#' || line[0] == '!' {
			continue
		}
		k, val, ok := strings.Cut(line, "=")
		if !ok {
			return v, errors.New("VERSION file: a line is not key=value")
		}
		if seen[k] {
			return v, fmt.Errorf("VERSION file: %s appears twice", k)
		}
		seen[k] = true
		var err error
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
			v.BlockpoolID = val
		case "cTime":
			v.CTime, err = strconv.ParseInt(val, 10, 64)
		case "layoutVersion":
			var n int64
			n, err = strconv.ParseInt(val, 10, 32)
			v.LayoutVersion = int32(n)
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
