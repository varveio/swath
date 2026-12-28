// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/varveio/swath/internal/live"
)

// TestOptionsReachProviders: every live option of Options reaches a provider's
// Opener under its own name.
func TestOptionsReachProviders(t *testing.T) {
	// Without field names, so that a field added to Options does not
	// compile here until it is given a value.
	opts := Options{"e", true, "ca", 7, 2.5,
		S3Options{"r", true, "p", "f", "r2", true, true, true}, GCSOptions{"g", "u"}, AzureOptions{true, true}, VercelOptions{"t"},
		HDFSOptions{[]string{"https://nn1:9871"}}}
	// HDFS is listing-only; live openers receive every other group.
	want := live.Options{
		Endpoint: "e", Anonymous: true, CABundle: "ca", MaxRequests: 7, RequestRate: 2.5,
		S3:     live.S3Options{Region: "r", PathStyle: true, Profile: "p", CredentialsFile: "f", Compat: "r2", RequesterPays: true, FIPS: true, DualStack: true},
		GCS:    live.GCSOptions{CredentialsFile: "g", UserProject: "u"},
		Azure:  live.AzureOptions{RefuseHNS: true, AssumeFlat: true},
		Vercel: live.VercelOptions{TokenEnv: "t"},
	}
	if got := opts.live(); got != want {
		t.Errorf("a provider receives %+v, want %+v", got, want)
	}
	if got, want := reflect.TypeFor[live.Options]().NumField(), reflect.TypeFor[Options]().NumField()-1; got != want {
		t.Errorf("live.Options has %d fields, want %d (Options minus listing-only HDFS)", got, want)
	}

	ropts := ResolveAliasOptions{"p", "f", true, "ca", true, 1.5, 3 * time.Second}
	if got, want := fmt.Sprintf("%+v", live.ResolveAliasOptions(ropts)), fmt.Sprintf("%+v", ropts); got != want {
		t.Errorf("an alias resolver receives %s, want %s", got, want)
	}
}
