// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"testing"
	"time"

	"github.com/varveio/swath/internal/live"
)

func TestB2LookupConfig(t *testing.T) {
	uncapped := b2LookupConfig(live.ResolveAliasOptions{
		Profile:         "archive",
		CredentialsFile: "/tmp/creds",
		Anonymous:       true,
		CABundle:        "/tmp/ca.pem",
		NoVerifySSL:     true,
		RequestTimeout:  7 * time.Second,
	})
	if uncapped.Retry.Rate != nil ||
		uncapped.Profile != "archive" ||
		uncapped.CredentialsFile != "/tmp/creds" ||
		!uncapped.Anonymous ||
		uncapped.Trust.CABundle != "/tmp/ca.pem" ||
		!uncapped.Trust.NoVerify ||
		uncapped.RequestTimeout != 7*time.Second {
		t.Fatalf("uncapped config = %+v", uncapped)
	}

	capped := b2LookupConfig(live.ResolveAliasOptions{RequestRate: 0.01})
	if capped.Retry.Rate == nil {
		t.Fatal("RequestRate 0.01 produced nil Rate")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if capped.Retry.Rate.Wait(ctx) != nil || capped.Retry.Rate.Wait(ctx) == nil {
		t.Fatal("RequestRate 0.01 did not allow one immediate token and block the next")
	}
}
