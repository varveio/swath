// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// TestStoresRefuseAmazonKeys: Amazon's keys, which an environment set up for
// AWS holds, are refused at Tigris's, Backblaze B2's and Cloudflare R2's
// endpoints before any request, by a message that names the store and quotes
// neither key; keys of another form, and Amazon's at any other endpoint (a
// local emulator's take them), are used.
func TestStoresRefuseAmazonKeys(t *testing.T) {
	s3test.NoCredentials(t)
	const b2, r2 = "https://s3.us-west-004.backblazeb2.com", "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com"
	for _, c := range []struct {
		id, endpoint string
		refused      string // the store the message names
	}{
		{"AKIAIOSFODNN7EXAMPLE", source.TigrisEndpoint, "Tigris"},
		{"ASIAIOSFODNN7EXAMPLE", "https://fly.storage.tigris.dev", "Tigris"},
		{"AKIAIOSFODNN7EXAMPLE", b2, "Backblaze B2"},
		{"ASIAIOSFODNN7EXAMPLE", b2, "Backblaze B2"},
		{"AKIAIOSFODNN7EXAMPLE", r2, "Cloudflare R2"},
		{"ASIAIOSFODNN7EXAMPLE", r2, "Cloudflare R2"},
		{"tid_example", source.TigrisEndpoint, ""},
		{"0050123456789abcdef012345", b2, ""},
		{"0123456789abcdef0123456789abcdef", r2, ""},
		{"AKIAIOSFODNN7EXAMPLE", "http://127.0.0.1:9000", ""},
		{"AKIAIOSFODNN7EXAMPLE", "", ""},
	} {
		t.Setenv("AWS_ACCESS_KEY_ID", c.id)
		t.Setenv("AWS_SECRET_ACCESS_KEY", "the-secret")
		_, err := loadAuth(context.Background(), Config{Region: "auto", Endpoint: c.endpoint})
		var ce *objhttp.CredentialError
		if refused := c.refused != ""; errors.As(err, &ce) != refused || (err != nil) != refused {
			t.Errorf("%s at %q: %v, want refused %v", c.id, c.endpoint, err, refused)
		}
		if err != nil && !strings.Contains(err.Error(), "not sent to "+c.refused+":") {
			t.Errorf("%s at %q: %v, want %s named", c.id, c.endpoint, err, c.refused)
		}
		if err != nil && (strings.Contains(err.Error(), c.id) || strings.Contains(err.Error(), "the-secret")) {
			t.Errorf("the refusal quotes a key: %v", err)
		}
	}
}

type gives struct{ aws.Credentials }

func (g gives) Retrieve(context.Context) (aws.Credentials, error)    { return g.Credentials, nil }
func (g gives) Get(context.Context) (aws.Credentials, uint64, error) { return g.Credentials, 1, nil }
func (gives) Renew(context.Context, uint64) error                    { return nil }
func (gives) Refreshes() (int64, int64)                              { return 1, 0 }

// TestStoresRefuseRefreshedKeys: a refresh that returns Amazon's keys is
// refused as the first lookup is, before the request they would sign.
func TestStoresRefuseRefreshedKeys(t *testing.T) {
	for _, store := range []string{"Tigris", ""} {
		a := &auth{store: store, credentials: gives{aws.Credentials{AccessKeyID: "ASIAEXAMPLE", SecretAccessKey: "s"}}}
		_, c, _, err := a.ready(context.Background())
		var ce *objhttp.CredentialError
		if refused := store != ""; errors.As(err, &ce) != refused || (c.AccessKeyID == "") != refused {
			t.Errorf("at %q: key %q, %v", store, c.AccessKeyID, err)
		}
	}
}
