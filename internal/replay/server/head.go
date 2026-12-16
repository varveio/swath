// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"net/http"
	"time"

	"github.com/varveio/swath/internal/replay/latency"
	"github.com/varveio/swath/internal/replay/metrics"
	"github.com/varveio/swath/internal/replay/s3"
)

// The head.requests tags: what a HEAD named and whether the fixture has
// it.
const (
	headObject   = "object"
	headBucket   = "bucket"
	headFound    = "found"
	headNotFound = "not_found"
)

// initHeadMeters creates the meters of the HEAD answers, which a server
// without --head-object does not publish.
func (s *Server) initHeadMeters() {
	s.reg.Get(metrics.RequestLatency, latency.HeadObject.String())
	s.reg.Get(metrics.HeadDelay)
	for _, target := range []string{headObject, headBucket} {
		for _, result := range []string{headFound, headNotFound} {
			s.reg.Get(metrics.HeadRequests, target, result)
		}
	}
}

// serveHead answers a HEAD on the S3 route, as S3 answers it and with no
// body: HeadObject (200 with the object's headers, s3.HeadHeaders, or 404
// NoSuchKey) for a path that names a key, and HeadBucket (200) for one
// that names only the bucket; another bucket is 404 NoSuchBucket, as for
// a listing. The caller holds the request's execution slot. An object
// HEAD is its own request shape, head_object: its own cost is
// request.latency{shape=head_object}, its injected target the profile's
// head_object delay (which the command requires the profile to name), the
// time it waited head.delay; the listing shapes' meters and
// request.stage.latency do not count it. head.requests counts the HEADs
// answered found or not found; failed and interrupted HEADs are not
// counted in it.
func (s *Server) serveHead(w http.ResponseWriter, r *http.Request, path string, arrived time.Time) {
	key, err := s3.ParseHead(path, s.cfg.Bucket)
	if err != nil {
		s.reg.Get(metrics.HeadRequests, headBucket, headNotFound).Inc()
		s.fail(w, r, arrived, err)
		return
	}
	if key == nil {
		s.reg.Get(metrics.HeadRequests, headBucket, headFound).Inc()
		h := w.Header()
		h["Content-Type"] = []string{"application/xml"}
		h["Content-Length"] = []string{"0"}
		s.respond(w, r, http.StatusOK, nil, "", arrived)
		return
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.Context()))
	defer cancel()
	defer context.AfterFunc(s.stopCtx, cancel)()

	started := time.Now()
	obj, err := s.pager.Head(ctx, key)
	if err != nil {
		if s.stopCtx.Err() != nil {
			err = errInterrupted
		}
		s.fail(w, r, arrived, err)
		return
	}
	s.reg.Get(metrics.RequestLatency, latency.HeadObject.String()).Record(time.Since(started))
	waited, ok := s.injectDelay(latency.HeadObject, s.cfg.Latency.Delay(latency.HeadObject, 0, s3.HeadLatencyKey(key)), started)
	if !ok {
		s.fail(w, r, arrived, errInterrupted)
		return
	}
	if waited > 0 {
		s.reg.Get(metrics.HeadDelay).Record(waited)
	}
	if obj == nil {
		s.reg.Get(metrics.HeadRequests, headObject, headNotFound).Inc()
		s.writeError(w, r, arrived, s3.NoSuchKey(key))
		return
	}
	s.reg.Get(metrics.HeadRequests, headObject, headFound).Inc()
	s3.HeadHeaders(w.Header(), obj)
	s.respond(w, r, http.StatusOK, nil, "", arrived)
}
