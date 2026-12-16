// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package hdfs opens an HDFS namespace, through its NameNodes' WebHDFS
// API, as a live source.Source.
//
// Keys are paths from the namespace's root, as swath list hdfs:// writes
// them: a directory is a KindDir entry keyed with a trailing "/". A page
// lists one directory: the NameNode's order (signed bytes) is not byte
// order, so the directory is read whole and sorted, and each later page
// of it reads it whole again. A prefix is "" or a directory's key. A
// lookup is the path's GETFILESTATUS; a walk is the command's directory
// walk, the prefix's own entry first. A name that is not UTF-8, which
// WebHDFS cannot carry, fails the call (listing.ErrUnsupported).
//
// The API is experimental: it may change in any release.
package hdfs

import (
	"context"
	"fmt"
	"net/http"
	"net/url"

	"github.com/varveio/swath/internal/live"
	hdfssource "github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// Options configure an HDFS source.
type Options struct {
	// NameNodes are the HTTP addresses of every NameNode of the
	// nameservice, in any role: http(s)://host:port. Required.
	NameNodes []string
	// User is the user requests are made as (simple authentication);
	// empty is HADOOP_USER_NAME's, else the user running the program.
	User string
	// MaxRequests bounds the requests in flight at once across every call
	// on the source, through an adaptive limiter. Zero sets no bound.
	MaxRequests int
	// RequestRate caps the requests the source sends per second, retries
	// included. Zero sets no cap.
	RequestRate float64
}

// Open opens nameservice, as hdfs://NAMESERVICE names it, as a live
// source: it asks each NameNode its role and namespace, and lists
// nothing. A nameservice or NameNode address of the wrong form is
// listing.ErrInvalidRequest; NameNodes that serve different namespaces
// listing.ErrUnsupported. The caller closes the source.
func Open(ctx context.Context, nameservice string, opts Options) (*source.Source, error) {
	return open(ctx, nameservice, opts, nil)
}

// open is Open, its requests sent through hc when it is not nil.
func open(ctx context.Context, nameservice string, opts Options, hc *http.Client) (*source.Source, error) {
	if opts.MaxRequests < 0 || opts.RequestRate < 0 {
		return nil, fmt.Errorf("%w: a negative MaxRequests or RequestRate", listing.ErrInvalidRequest)
	}
	first, err := requestURL(opts.NameNodes)
	if err != nil {
		return nil, err
	}
	st, err := hdfssource.OpenLive(ctx, nameservice, hdfssource.Options{
		NameNodes:  opts.NameNodes,
		User:       opts.User,
		Workers:    opts.MaxRequests,
		Admission:  objhttp.Admission{Limiter: opts.MaxRequests > 0, RequestRate: opts.RequestRate},
		HTTPClient: hc,
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, objfile.RedactError(err)
	}
	// WebHDFS carries UTF-8 names only.
	return (*source.Source)(live.NewBucketSource(st, func(context.Context) (*url.URL, error) { return first, nil })), nil
}

// requestURL is the first NameNode's address, where requests go until
// the NameNodes say which is active.
func requestURL(nameNodes []string) (*url.URL, error) {
	nns, err := hdfssource.ParseNameNodes(nameNodes)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	return nns[0], nil
}

// init links addresses hdfs://NAMESERVICE to Open for source.Open.
func init() {
	live.Register("hdfs", live.Provider{Open: func(ctx context.Context, nameservice string, o live.Options) (*live.Source, error) {
		s, err := Open(ctx, nameservice, Options{NameNodes: o.HDFSNameNodes, User: o.HDFSUser, MaxRequests: o.MaxRequests, RequestRate: o.RequestRate})
		return (*live.Source)(s), err
	}, RequestURL: func(_ context.Context, _ string, o live.Options) (*url.URL, error) {
		return requestURL(o.HDFSNameNodes)
	}})
}
