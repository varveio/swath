// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import "time"

// DefaultRequestTimeout bounds one object-store request attempt.
const DefaultRequestTimeout = 30 * time.Second

// Store is which service an object store is and whether it is asked
// unauthenticated (the command's store flag group, cli.StoreGroup, fills
// one). Each provider reads it into its own options.
type Store struct {
	// Endpoint replaces the provider's own service (an emulator, a
	// compatible store); "" is the service itself.
	Endpoint string
	// Anonymous sends no credentials: the one way an object store is
	// listed unauthenticated. Without it a source with no usable
	// credentials fails (class auth) before any listing request.
	Anonymous bool
}

// Transport is how a provider's HTTP client makes a request (the command's
// transport flag group, cli.TransportGroup, fills one).
type Transport struct {
	// Timeout bounds each request; one that exceeds it is retried.
	Timeout time.Duration
	// Trust is how the service's TLS certificate is verified.
	Trust Trust
}
