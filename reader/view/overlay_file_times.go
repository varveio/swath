// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"context"
	"errors"
	"runtime"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/seekparquet/go/experimental/overlay"

	"github.com/varveio/swath/reader"
)

// FileTimes describes physical regular-file rows in a local overlay. Count
// includes every visible regular-file name. Newest is nil for an empty scope
// or when any file has no modification time.
type FileTimes struct {
	Count  int64
	Newest *time.Time
}

// FileTimes reads kinds and modification times under an overlay prefix.
// It returns false for a range without complete listing evidence. It does
// not deduplicate files by inode or exclude descendants at mount points.
func (o *Overlay) FileTimes(ctx context.Context, prefix []byte) (FileTimes, bool, error) {
	if err := o.base.checkPrefix(prefix); err != nil {
		return FileTimes{}, false, err
	}
	if !o.base.inScope(prefix) {
		return FileTimes{}, false, errOutOfScope
	}
	span := seekparquet.PrefixSpan(prefix)
	e, err := o.Evidence(ctx, span)
	if err != nil || e.Unlocated == nil || *e.Unlocated != 0 {
		return FileTimes{}, false, err
	}

	var total fileTimeTally
	err = o.version.Visit(ctx, seekparquet.Selection{Span: span}, func(binding overlay.Binding, selection seekparquet.Selection) error {
		if binding.Source == "" {
			return nil
		}
		inv, release, err := o.resolve(ctx, binding.Source)
		if err != nil {
			return err
		}
		if release != nil {
			defer release()
		}
		if inv == nil || !inv.rows.local {
			return invalid("an overlay source is not a local inventory")
		}
		plan, err := inv.sp.Plan(ctx, []seekparquet.Selection{selection}, nil, nil)
		if err != nil {
			return err
		}
		folded, err := seekparquet.FoldRows(ctx, inv.sp, plan.InputRowSpans(), fileTimeFold,
			seekparquet.FoldOptions{Workers: runtime.GOMAXPROCS(0), CheckKeys: true}, nil)
		if err != nil {
			return err
		}
		if folded[0].Status != seekparquet.FoldExact {
			return errUnknownTotal
		}
		mergeFileTimes(&total, &folded[0].Value)
		return nil
	})
	if errors.Is(err, errUnknownTotal) {
		return FileTimes{}, false, nil
	}
	if err != nil {
		return FileTimes{}, false, failed(ctx, err)
	}
	result := FileTimes{Count: total.count}
	if total.count > 0 && !total.missing {
		result.Newest = new(time.UnixMicro(total.newest).UTC())
	}
	return result, true, nil
}

type fileTimeTally struct {
	count, newest int64
	missing       bool
}

var fileTimeFold = seekparquet.Fold[fileTimeTally]{
	Columns: []string{"kind", "last_modified"},
	Add: func(total *fileTimeTally, batch *seekparquet.ValueBatch) error {
		kind, modified := batch.Column(0), batch.Column(1)
		if err := present(kind, "kind", seekparquet.KindByteArray); err != nil {
			return err
		}
		if err := present(modified, "last_modified", seekparquet.KindInt64); err != nil {
			return err
		}
		for i := range batch.Len() {
			key := string(kind.Bytes(i))
			if key != "file" {
				if _, ok := localKinds[key]; !ok || kind.IsNull(i) {
					return &reader.SemanticError{Kind: reader.KindRow, Column: "kind", Err: errors.New("null, or not a kind swath writes")}
				}
				continue
			}
			if modified.IsNull(i) {
				total.missing = true
			} else if value := modified.Int64(i); total.count == 0 || value > total.newest {
				total.newest = value
			}
			total.count++
		}
		return nil
	},
	Merge: mergeFileTimes,
}

func mergeFileTimes(total, part *fileTimeTally) {
	if part.count > 0 && (total.count == 0 || part.newest > total.newest) {
		total.newest = part.newest
	}
	total.count += part.count
	total.missing = total.missing || part.missing
}
