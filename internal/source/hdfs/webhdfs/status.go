// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package webhdfs

// FileStatus is a WebHDFS FileStatus: the fields the listing reads.
type FileStatus struct {
	PathSuffix       string `json:"pathSuffix"` // the name in its directory; "" for a path's own status
	Type             string `json:"type"`       // FILE, DIRECTORY or SYMLINK
	Length           int64  `json:"length"`
	ModificationTime int64  `json:"modificationTime"` // epoch milliseconds
	AccessTime       int64  `json:"accessTime"`       // epoch milliseconds; 0 when never recorded
	Permission       string `json:"permission"`       // octal
	Owner            string `json:"owner"`
	Group            string `json:"group"`
	Replication      int32  `json:"replication"`
	FileID           int64  `json:"fileId"`
	Symlink          string `json:"symlink"` // a symlink's target
	ECBit            bool   `json:"ecBit"`   // erasure-coded: replication does not apply
}

// The FileStatus types.
const (
	TypeFile      = "FILE"
	TypeDirectory = "DIRECTORY"
	TypeSymlink   = "SYMLINK"
)

// Batch is one LISTSTATUS_BATCH page: entries in the NameNode's order
// (by their names' bytes, signed), and how many follow the last.
type Batch struct {
	Statuses  []FileStatus
	Remaining int64
}
