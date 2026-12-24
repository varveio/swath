// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"testing"

	"github.com/varveio/swath/internal/live"
)

// all is every option source.Open takes, each set: those of other providers
// too, which must not reach this one.
var all = live.Options{Endpoint: "e", Anonymous: true, CABundle: "ca", MaxRequests: 7, RequestRate: 2.5,
	S3:    live.S3Options{Region: "r", PathStyle: true, Profile: "p", CredentialsFile: "f", Compat: "r2", RequesterPays: true, FIPS: true, DualStack: true},
	GCS:   live.GCSOptions{CredentialsFile: "g", UserProject: "u"},
	Azure: live.AzureOptions{RefuseHNS: true, AssumeFlat: true}}

// TestOptionsOf: each option of source.Open that S3 reads reaches its Open
// under its own name.
func TestOptionsOf(t *testing.T) {
	want := Options{Region: "r", Endpoint: "e", PathStyle: true, Profile: "p", CredentialsFile: "f", Anonymous: true, MaxRequests: 7, RequestRate: 2.5,
		Compat: CompatR2, RequesterPays: true, FIPS: true, DualStack: true, CABundle: "ca"}
	if got := optionsOf(all); got != want {
		t.Errorf("Open receives %+v, want %+v", got, want)
	}
}
