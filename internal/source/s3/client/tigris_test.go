// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// TestTigrisRefusesAmazonKeys: Amazon's keys, which an environment set up
// for AWS holds, are refused at Tigris's endpoint before any request, by a
// message that quotes neither; keys of another form, and Amazon's at any
// other endpoint (a local emulator's take them), are used.
func TestTigrisRefusesAmazonKeys(t *testing.T) {
	s3test.NoCredentials(t)
	for _, c := range []struct {
		id, endpoint string
		refused      bool
	}{
		{"AKIAIOSFODNN7EXAMPLE", source.TigrisEndpoint, true},
		{"ASIAIOSFODNN7EXAMPLE", "https://fly.storage.tigris.dev", true},
		{"tid_example", source.TigrisEndpoint, false},
		{"AKIAIOSFODNN7EXAMPLE", "http://127.0.0.1:9000", false},
		{"AKIAIOSFODNN7EXAMPLE", "", false},
	} {
		t.Setenv("AWS_ACCESS_KEY_ID", c.id)
		t.Setenv("AWS_SECRET_ACCESS_KEY", "the-secret")
		_, err := loadAuth(context.Background(), Config{Region: "auto", Endpoint: c.endpoint})
		var ce *objhttp.CredentialError
		if errors.As(err, &ce) != c.refused || (err != nil) != c.refused {
			t.Errorf("%s at %q: %v, want refused %v", c.id, c.endpoint, err, c.refused)
		}
		if err != nil && (strings.Contains(err.Error(), c.id) || strings.Contains(err.Error(), "the-secret")) {
			t.Errorf("the refusal quotes a key: %v", err)
		}
	}
}
