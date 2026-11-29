// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"

	"github.com/varveio/swath/internal/replay/server"
	"github.com/varveio/swath/internal/replay/store/memstore"
)

// TestSwathReplay: swath's own replay server, serving the fixture -fixture
// writes, passes every check a read-only run makes, but one: it reads a
// prefix that is not valid UTF-8 as Java text (U+FFFD), where S3's answer
// is not measured. The checks that write are skipped.
func TestSwathReplay(t *testing.T) {
	const root = "s3compat/replay/"
	checks := catalogue(1)
	path := filepath.Join(t.TempDir(), "fixture.tsv")
	if _, err := writeFixture(path, root, checks); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	objs, err := memstore.ReadTSV(f)
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	st, err := memstore.New(objs, memstore.Options{Rollup: true})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.New(server.Config{
		Bucket: "bucket", Host: "127.0.0.1", MetricsPort: -1, MaxConcurrentRequests: server.DefaultMaxConcurrentRequests,
		ResponseBufferBudget: server.DefaultResponseBufferBudget, MaxResponseBytes: server.DefaultMaxResponseBytes,
		StopTimeout: server.DefaultStopTimeout, IdleTimeout: server.DefaultIdleTimeout, WriteTimeout: server.DefaultWriteTimeout,
		SlowRequestLog: -1, Store: st, ServingMode: "MEMORY", FixtureIdentity: "s3compat",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Listen(); err != nil {
		t.Fatal(err)
	}
	go srv.Serve()
	t.Cleanup(func() { srv.Shutdown(time.Second) })

	u, _ := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", srv.Port()))
	creds := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: canary, SecretAccessKey: "secret"}, nil
	})
	s := &store{name: "bucket", http: httpClient(10 * time.Second), signer: v4.NewSigner(func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true }),
		creds: creds, endpoint: u, region: "us-east-1", bucket: "bucket"}
	r := &runner{bucket: s, root: root, scrub: scrubber(canary, nil), timeout: 10 * time.Second, planted: func([]string) error { return nil }}
	ctx := context.Background()
	if err := r.preflight(ctx); err != nil {
		t.Fatal(err)
	}
	want := map[string]verdict{"prefix-invalid-utf8": differs}
	for _, c := range checks {
		if c.writes {
			want[c.id] = skipped
		}
	}
	for _, res := range r.run(ctx, checks) {
		w, ok := want[res.ID]
		if !ok {
			w = conforms
		}
		if res.Verdict != w {
			t.Errorf("%s: %s %v %s, want %s", res.ID, outcome(res), res.Findings, res.Error, w)
		}
	}
}
