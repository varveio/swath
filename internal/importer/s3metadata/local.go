// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3metadata

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/varveio/swath/internal/importer"
)

// metadataJSON is an Iceberg table's metadata file, as far as the import
// reads it, with the properties AWS writes in it.
type metadataJSON struct {
	UUID      string `json:"table-uuid"`
	Current   *int64 `json:"current-snapshot-id"` // null, -1 or absent: none
	Snapshots []struct {
		ID          int64 `json:"snapshot-id"`
		Parent      int64 `json:"parent-snapshot-id"` // null or absent: none
		TimestampMS int64 `json:"timestamp-ms"`
		Summary     struct {
			Bytes string `json:"total-files-size"`
		} `json:"summary"`
	} `json:"snapshots"`
	Properties struct {
		Bucket   string `json:"aws.s3metadata.source-bucket"`
		TableARN string `json:"aws.s3metadata.table-arn"`
		Type     string `json:"aws.s3metadata.table-type"`
		Backfill string `json:"aws.s3metadata.backfill-status"`
	} `json:"properties"`
}

const metadataSuffix = ".metadata.json"

var metadataName = regexp.MustCompile(`^([0-9]{1,18})-.*\.metadata\.json$`)

// newestMetadata is the name of dir's most recent metadata file, by its
// sequence (NNNNN-UUID.metadata.json).
func newestMetadata(dir string) (string, error) {
	entries, err := os.ReadDir(filepath.Join(dir, "metadata"))
	if err != nil {
		return "", fmt.Errorf("SOURCE %s is not an Iceberg table's directory: %w", dir, err)
	}
	best, tie, newest := "", "", int64(-1)
	for _, e := range entries {
		m := metadataName.FindStringSubmatch(e.Name())
		if m == nil {
			continue
		}
		n, _ := strconv.ParseInt(m[1], 10, 64) // at most 18 digits
		switch {
		case n > newest:
			best, tie, newest = e.Name(), "", n
		case n == newest:
			tie = e.Name()
		}
	}
	if tie != "" { // only at the highest sequence: an older tie decides nothing
		return "", fmt.Errorf("SOURCE %s: %s and %s have one sequence: which is the table's newest metadata is not known", dir, best, tie)
	}
	if best == "" {
		return "", fmt.Errorf("SOURCE %s is not an Iceberg table's directory: no metadata/NNNNN-UUID%s", dir, metadataSuffix)
	}
	return best, nil
}

// openLocal is a local copy of an inventory table's directory (metadata/
// and data/), which names its bucket itself.
func openLocal(dir string) (*table, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	file, err := newestMetadata(dir)
	if err != nil {
		return nil, err
	}
	b, err := os.ReadFile(filepath.Join(dir, "metadata", file))
	if err != nil {
		return nil, err
	}
	var m metadataJSON
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("SOURCE %s: metadata/%s: %w", dir, file, err)
	}
	switch p := m.Properties; {
	case p.Bucket == "":
		return nil, fmt.Errorf("SOURCE %s: the table does not name the bucket it inventories (aws.s3metadata.source-bucket): not an S3 Metadata table", dir)
	case p.Type != "INVENTORY":
		return nil, fmt.Errorf("SOURCE %s: the S3 Metadata table's type is %s, not INVENTORY", dir, orUnknown(p.Type))
	case p.Backfill != "BACKFILL_COMPLETE":
		return nil, fmt.Errorf("SOURCE %s: the table's backfill is %s, not BACKFILL_COMPLETE: it does not hold the whole bucket", dir, orUnknown(p.Backfill))
	}
	t := &table{bucket: m.Properties.Bucket, arn: m.Properties.TableARN, uuid: m.UUID, location: dir, extensions: []importer.Extension{iceberg}}
	if m.Current != nil && *m.Current > 0 {
		t.current = *m.Current
	}
	for _, s := range m.Snapshots {
		n, _ := strconv.ParseInt(s.Summary.Bytes, 10, 64) // 0 when not given
		t.snapshots = append(t.snapshots, snapshot{s.ID, s.Parent, time.UnixMilli(s.TimestampMS).UTC(), n})
	}
	// The files' paths in the metadata are where AWS wrote them.
	scan := fmt.Sprintf("iceberg_scan(%s, version=%s, allow_moved_paths=true", importer.Quote(dir), importer.Quote(strings.TrimSuffix(file, metadataSuffix)))
	t.at = func(id int64) string {
		if id == 0 {
			return scan + ")"
		}
		return fmt.Sprintf("%s, snapshot_from_id=%d)", scan, id)
	}
	return t, nil
}
