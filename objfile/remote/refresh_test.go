// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package remote

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// TestOpenDestinationS3RefreshesAhead: a destination's expiring
// credentials (web identity through STS here) are refreshed ahead of their
// expiry: ones valid for 4 seconds are replaced after 3.
func TestOpenDestinationS3RefreshesAhead(t *testing.T) {
	awsEnv(t)
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	cfg := filepath.Join(dir, "config")
	if err := os.WriteFile(token, []byte("jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg, []byte("[profile dst]\nrole_arn = arn:aws:iam::111111111111:role/w\nweb_identity_token_file = "+token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", cfg)
	// The client is in a synctest bubble, whose time the test tells the STS
	// here outside it (now), and keeps no connection, whose reads would never
	// be idle to the bubble.
	var calls atomic.Int32
	var now atomic.Pointer[time.Time]
	sts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := calls.Add(1)
		exp := now.Load().Add(4 * time.Second).UTC().Format(time.RFC3339Nano)
		fmt.Fprintf(w, `<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials>
<AccessKeyId>AKWEB%d</AccessKeyId><SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken><Expiration>%s</Expiration>
</Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`, i, exp)
	}))
	sts.Config.SetKeepAlivesEnabled(false)
	sts.Start()
	t.Cleanup(sts.Close)
	t.Setenv("AWS_ENDPOINT_URL_STS", sts.URL)
	_, url, auth := s3Destination(t)
	signed := func(key string) bool {
		found := false
		auth.Range(func(k, _ any) bool {
			found = found || strings.HasPrefix(k.(string), "AWS4-HMAC-SHA256 Credential="+key+"/")
			return !found
		})
		return found
	}
	synctest.Test(t, func(t *testing.T) {
		d, err := OpenDestination(t.Context(), "s3://bkt/ds", Options{Endpoint: url, Profile: "dst", Region: "us-east-1"})
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		put := func(name string) {
			t.Helper()
			at := time.Now()
			now.Store(&at)
			if _, err := d.Writer().PutIfAbsent(t.Context(), name, []byte(name)); err != nil {
				t.Fatal(err)
			}
		}
		put("a")
		if !signed("AKWEB1") || signed("AKWEB2") {
			t.Fatal("the first write was not signed with the first credentials")
		}
		time.Sleep(3*time.Second - 1)
		put("b")
		if signed("AKWEB2") || calls.Load() != 1 {
			t.Fatalf("before 3 seconds: %d STS calls, AKWEB2 signed %v", calls.Load(), signed("AKWEB2"))
		}
		time.Sleep(1)
		put("c")
		if !signed("AKWEB2") || calls.Load() != 2 {
			t.Fatalf("after 3 seconds: %d STS calls, AKWEB2 signed %v", calls.Load(), signed("AKWEB2"))
		}
	})
}
