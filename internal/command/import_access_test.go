// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/swath/internal/importer/gcsinventory/inventorytest"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/objfile/gcs/gcsfake"
	"github.com/varveio/swath/objfile/s3/s3fake"
)

// requests records what a store's fake is sent.
type requests struct {
	mu   sync.Mutex
	sent []*http.Request
}

// serve is h behind a private certificate, its requests recorded: its URL and
// the certificate's file.
func (r *requests) serve(t *testing.T, h http.Handler) (endpoint, bundle string) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		r.sent = append(r.sent, req.Clone(context.Background()))
		r.mu.Unlock()
		h.ServeHTTP(w, req)
	}))
	t.Cleanup(srv.Close)
	return tlsFront(t, srv.URL)
}

// each fails unless ok holds of every request since the last call, and there
// were some.
func (r *requests) each(t *testing.T, what string, ok func(*http.Request) bool) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.sent) == 0 {
		t.Errorf("%s: no request", what)
	}
	for _, req := range r.sent {
		if !ok(req) {
			t.Errorf("%s: %s %s, headers %v", what, req.Method, req.URL, req.Header)
		}
	}
	r.sent = nil
}

// importWith runs swath import on a kind and SOURCE with one set of flags after
// another, each into a new OUT: what it writes to stderr, and its error.
func importWith(t *testing.T, kind, src string, common ...string) func(args ...string) (string, error) {
	return func(args ...string) (string, error) {
		t.Helper()
		errs := captureStderr(t)
		err := dispatch(context.Background(), slices.Concat([]string{"import", kind, src, "-o", filepath.Join(t.TempDir(), "ds")}, common, args), io.Discard)
		return errs.String(), err
	}
}

// trusts checks the trust flags on run, whose store has a private certificate.
func trusts(t *testing.T, run func(...string) (string, error), bundle string) {
	t.Helper()
	if _, err := run(); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Errorf("an untrusted certificate: %v", err)
	}
	if stderr, err := run("--ca-bundle", bundle); err != nil || strings.Contains(stderr, source.NoVerifyWarning) {
		t.Errorf("--ca-bundle: %v, stderr %q", err, stderr)
	}
	if stderr, err := run("--no-verify-ssl"); err != nil || strings.Count(stderr, source.NoVerifyWarning) != 1 {
		t.Errorf("--no-verify-ssl: %v, stderr %q", err, stderr)
	}
}

// TestImportS3Access: swath import s3-inventory reaches an s3:// SOURCE as
// swath list with the same flags would: the trust, the credentials file, the
// requester's charge, and the AWS switches and their --no- forms.
func TestImportS3Access(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_CA_BUNDLE", "")
	local := csvInventory(t, `"bkt","a","1","2026-11-30T10:00:00.000Z"`)
	inv := s3fake.New("inv")
	for name, key := range map[string]string{"manifest.json": "cfg/manifest.json", "data/f.csv.gz": "inv/data/f.csv.gz"} {
		b, err := os.ReadFile(filepath.Join(local, name))
		if err != nil {
			t.Fatal(err)
		}
		inv.Put(key, b)
	}
	var got requests
	endpoint, bundle := got.serve(t, inv)
	const src = "s3://inv/cfg/manifest.json"
	anonymous := importWith(t, "s3-inventory", src, "--endpoint-url", endpoint, "--anonymous")
	trusts(t, anonymous, bundle)
	got.each(t, "--anonymous", func(r *http.Request) bool { return r.Header.Get("Authorization") == "" })
	t.Run("AWS_CA_BUNDLE", func(t *testing.T) {
		t.Setenv("AWS_CA_BUNDLE", bundle)
		if _, err := anonymous(); err != nil {
			t.Error(err)
		}
	})
	got.each(t, "AWS_CA_BUNDLE", func(*http.Request) bool { return true })

	file := filepath.Join(t.TempDir(), "keys")
	if err := os.WriteFile(file, []byte("[default]\naws_access_key_id = FILEKEY\naws_secret_access_key = s\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	signed := importWith(t, "s3-inventory", src, "--endpoint-url", endpoint, "--ca-bundle", bundle, "--s3-credentials-file", file)
	if _, err := signed("--s3-requester-pays"); err != nil {
		t.Error(err)
	}
	got.each(t, "--s3-credentials-file --s3-requester-pays", func(r *http.Request) bool {
		a := r.Header.Get("Authorization")
		return strings.Contains(a, "Credential=FILEKEY/") && r.Header.Get("x-amz-request-payer") == "requester" && strings.Contains(a, "x-amz-request-payer")
	})

	t.Setenv("AWS_USE_FIPS_ENDPOINT", "true")
	t.Setenv("AWS_USE_DUALSTACK_ENDPOINT", "true")
	if _, err := signed("--no-s3-dualstack"); err == nil || !strings.Contains(err.Error(), "AWS_USE_FIPS_ENDPOINT has no effect with --endpoint-url") {
		t.Errorf("AWS_USE_FIPS_ENDPOINT: %v", err)
	}
	if _, err := signed("--no-s3-fips", "--no-s3-dualstack"); err != nil {
		t.Errorf("--no-s3-fips --no-s3-dualstack: %v", err)
	}
	for _, args := range [][]string{{"--s3-credentials-file", file}, {"--s3-profile", "p"}} {
		if _, err := anonymous(args...); exitOf(err) != exitUsage || !strings.Contains(err.Error(), "--anonymous") {
			t.Errorf("--anonymous %q: %v", args, err)
		}
	}
}

// TestImportGCSAccess: swath import gcs-inventory reaches a gs:// MANIFEST as
// swath list with the same flags would: another endpoint, no credentials, the
// trust and the project billed.
func TestImportGCSAccess(t *testing.T) {
	t.Setenv("STORAGE_EMULATOR_HOST", "")
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "absent.json")) // none may be read
	s := gcsfake.New("logs-reports")
	for key, b := range gcsInventory(t, "a", "b") {
		if key = path.Base(key); key == path.Base(inventorytest.Manifest) {
			key, b = "report_manifest.json", bytes.ReplaceAll(b, []byte("gs://"+inventorytest.Dest+"/"+inventorytest.Dir), []byte("gs://logs-reports/daily/"))
		}
		s.Put("daily/"+key, b)
	}
	var got requests
	endpoint, bundle := got.serve(t, s)
	run := importWith(t, "gcs-inventory", "gs://logs-reports/daily/report_manifest.json", "--endpoint-url", endpoint+"/storage/v1/", "--anonymous")
	trusts(t, run, bundle)
	got.each(t, "--anonymous", func(r *http.Request) bool {
		return r.Header.Get("Authorization") == "" && !r.URL.Query().Has("userProject")
	})
	if _, err := run("--ca-bundle", bundle, "--gcs-billing-project", "payer-1"); err != nil {
		t.Error(err)
	}
	got.each(t, "--gcs-billing-project", func(r *http.Request) bool { return r.URL.Query().Get("userProject") == "payer-1" })
	if _, err := run("--gcs-credentials-file", bundle); exitOf(err) != exitUsage || !strings.Contains(err.Error(), "--anonymous") {
		t.Errorf("--anonymous --gcs-credentials-file: %v", err)
	}
	if _, err := importWith(t, "gcs-inventory", "x_manifest.json")("--ca-bundle", bundle); exitOf(err) != exitUsage || !strings.Contains(err.Error(), "for a gs:// MANIFEST") {
		t.Errorf("a local MANIFEST: %v", err)
	}
}
