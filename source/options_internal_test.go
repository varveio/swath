// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"fmt"
	"testing"
)

// TestOptionsReachProviders: every option of Options reaches a provider's
// Opener under its own name.
func TestOptionsReachProviders(t *testing.T) {
	// Without field names, so that an option added to Options does not
	// compile here until it is given a value.
	opts := Options{"e", true, "ca", 7, 2.5,
		S3Options{"r", true, "p", "f", "r2", true, true, true}, GCSOptions{"g", "u"}, AzureOptions{true, true}, VercelOptions{"t"},
		HDFSOptions{[]string{"https://nn1:9871"}}}
	if got, want := fmt.Sprintf("%+v", opts.live()), fmt.Sprintf("%+v", opts); got != want {
		t.Errorf("a provider receives %s, want %s", got, want)
	}
}
