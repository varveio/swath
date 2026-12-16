// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"context"
	"fmt"
	"slices"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs/webhdfs"
)

// probe asks c's NameNodes their roles and namespace (webhdfs.Probe) and
// returns their answers and the namespace they serve: nil when none
// answered. A stop while they are asked is ctx's error. NameNodes of different block pools serve different namespaces,
// and are refused; so are NameNodes that all answered standby, which
// serve no read.
func probe(ctx context.Context, c *webhdfs.Client) ([]webhdfs.NameNode, *source.HDFSNamespace, error) {
	probed := c.Probe(ctx)
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	var first *webhdfs.NameNode
	for i := range probed {
		n := &probed[i]
		switch {
		case n.Error != "":
		case first == nil:
			first = n
		case n.BlockPoolID != first.BlockPoolID:
			return nil, nil, source.Unsupported(fmt.Errorf("hdfs: NameNodes %s and %s serve different namespaces (block pools %s and %s)",
				first.Address, n.Address, first.BlockPoolID, n.BlockPoolID))
		}
	}
	if first == nil {
		return probed, nil, nil
	}
	if !slices.ContainsFunc(probed, func(n webhdfs.NameNode) bool { return n.State != webhdfs.StateStandby }) {
		return nil, nil, source.Unsupported(fmt.Errorf("hdfs: every NameNode given is a standby (%s first), which serves no read: give the active NameNode's address, or an observer's", first.Address))
	}
	return probed, &source.HDFSNamespace{ClusterID: first.ClusterID, BlockPoolID: first.BlockPoolID}, nil
}
