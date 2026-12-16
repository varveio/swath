// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package webhdfs

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"

	"github.com/varveio/swath/internal/source/objhttp"
)

// The NameNode roles (HAServiceState, lower case as JMX gives them).
const (
	StateActive   = "active"
	StateStandby  = "standby"
	StateObserver = "observer"
)

// NameNode is what a NameNode's JMX servlet says of it and its namespace,
// or why it said nothing (Error).
type NameNode struct {
	Address     string `json:"address"`
	State       string `json:"state,omitempty"`
	ClusterID   string `json:"cluster_id,omitempty"`
	BlockPoolID string `json:"blockpool_id,omitempty"`
	Version     string `json:"software_version,omitempty"`
	Error       string `json:"error,omitempty"`
}

// jmxBeans selects the NameNodeStatus (State) and NameNodeInfo (ClusterId,
// BlockPoolId, SoftwareVersion) beans.
const jmxBeans = "Hadoop:service=NameNode,name=NameNode*"

// Probe asks every NameNode at once, one request each without retries,
// for its role and namespace, and routes reads by the answers: to the
// first active NameNode, else to the first observer, which serves reads.
// With neither, reads stay where they go unless that NameNode answered
// standby, when they move to the first that did not answer. Call it
// before the first read; it may be called again, concurrently with reads,
// to route them by the NameNodes' roles now: one that finds no NameNode
// answering leaves them be.
func (c *Client) Probe(ctx context.Context) []NameNode {
	out := make([]NameNode, len(c.nn))
	var wg sync.WaitGroup
	for i, u := range c.nn {
		wg.Go(func() { out[i] = c.jmx(ctx, u) })
	}
	wg.Wait()
	i := slices.IndexFunc(out, func(n NameNode) bool { return n.State == StateActive })
	if i < 0 {
		i = slices.IndexFunc(out, func(n NameNode) bool { return n.State == StateObserver })
	}
	if i < 0 && out[c.active.Load()].State == StateStandby {
		i = slices.IndexFunc(out, func(n NameNode) bool { return n.State != StateStandby })
	}
	if i >= 0 {
		c.active.Store(int64(i))
	}
	return out
}

// jmx is NameNode u's answer about the jmxBeans.
func (c *Client) jmx(ctx context.Context, u *url.URL) NameNode {
	n := NameNode{Address: u.String()}
	body, err := c.get(ctx, u, "/jmx?qry="+escape(jmxBeans, false))
	if err != nil {
		n.Error = objhttp.Normalize(err).Error()
		return n
	}
	var w struct {
		Beans []struct {
			Name            string `json:"name"`
			State           string `json:"State"`
			ClusterID       string `json:"ClusterId"`
			BlockPoolID     string `json:"BlockPoolId"`
			SoftwareVersion string `json:"SoftwareVersion"`
		} `json:"beans"`
	}
	if err := json.Unmarshal(body, &w); err != nil {
		n.Error = fmt.Sprintf("JMX answer: %v", err)
		return n
	}
	for _, b := range w.Beans {
		switch {
		case strings.HasSuffix(b.Name, "name=NameNodeStatus"):
			n.State = b.State
		case strings.HasSuffix(b.Name, "name=NameNodeInfo"):
			n.ClusterID, n.BlockPoolID, n.Version = b.ClusterID, b.BlockPoolID, b.SoftwareVersion
		}
	}
	if n.State == "" || n.BlockPoolID == "" {
		n.Error = "JMX answer without the NameNode's state or block pool"
	}
	return n
}
