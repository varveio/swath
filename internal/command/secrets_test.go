// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

// anyStore answers every S3 and GCS listing with one page of no keys, and
// anything else with 404. It returns its address and the requests it was sent.
func anyStore(t *testing.T) (endpoint string, requests func() string) {
	t.Helper()
	var mu sync.Mutex
	var seen strings.Builder
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen.WriteString(r.Method + " " + r.RequestURI + "\n")
		mu.Unlock()
		switch {
		case r.URL.Query().Has("list-type"):
			w.Header().Set("Content-Type", "application/xml")
			w.Write([]byte(`<?xml version="1.0"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>b</Name><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`))
		case strings.HasSuffix(r.URL.Path, "/o"):
			w.Header().Set("Content-Type", "application/json")
			w.Write([]byte(`{"kind":"storage#objects"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() string { mu.Lock(); defer mu.Unlock(); return seen.String() }
}

// noCloud keeps the configuration and credentials of the machine out of a run.
func noCloud(t *testing.T) {
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	for _, v := range []string{"AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_PROFILE"} {
		t.Setenv(v, "")
	}
}

// TestSecretsInAddresses: a secret typed in an address, as the signature of a
// signed URL or as user information, is in nothing a command writes (stdout,
// stderr, the report, the dataset and its state) and in no request, wherever
// the address is given.
func TestSecretsInAddresses(t *testing.T) {
	const canary = "CANARYSECRET"
	noCloud(t)
	endpoint, requests := anyStore(t)
	addresses := []string{
		"s3://b/p?X-Amz-Signature=" + canary, "S3://b?list-type=2&X-Amz-Signature=" + canary, "s3://b/p?AWSAccessKeyId=a&Signature=" + canary,
		"s3://b/p?X-Amz-Credential=" + canary, "s3://b/p?X-Amz-Security-Token=" + canary, "s3://b/p?token=" + canary, "s3://b/p?se=1&sp=r&sv=1&sr=c&sig=" + canary,
		"s3://b/p#X-Amz-Signature=" + canary, "s3://b/p%3FX-Amz-Signature=" + canary, "s3://b/p%3fX-Amz-Signature%3D" + canary, "s3://b/p%23Signature=" + canary, "s3://b/p%253Ftoken%253D" + canary,
		"gs://b/p?X-Goog-Signature=" + canary, "gs://b/p#X-Goog-Signature=" + canary, "gs://b/p%3FX-Goog-Signature=" + canary, "gs://b/p?token=" + canary,
		"az://acct/c/p?sv=1&sig=" + canary, "az://acct/c/p#sig=" + canary, "az://acct/c/p%3Fsv=1&sig=" + canary, "r2://b/p?sig=" + canary,
		"hdfs://nn/p?delegation=" + canary, "https://acct.blob.core.windows.net/c/p?sv=1&sig=" + canary, "https://b.s3.amazonaws.com/p?X-Amz-Signature=" + canary,
		// User information, plain and percent-encoded, and a secret with a /.
		"s3://u:" + canary + "@b/p", "s3://" + canary + "@b/p", "s3://u%3A" + canary + "%40b/p", "s3://" + canary + "%40b", "s3://u:x/" + canary + "@b/p", "s3://minio:abc/" + canary + "@b/p",
		"s3:///u:" + canary + "@b/p", "gs://u:" + canary + "@b/p", "r2://u:" + canary + "@b/p", "hdfs://u:" + canary + "@nn:8020/p", "hdfs://u%3A" + canary + "%40nn/p", "https://u:" + canary + "@h/b",
		// NAME:SECRET, without the @.
		"s3://minio:" + canary + "/p", "s3://minio:" + canary, "s3://minio:" + canary + "/m/manifest.json", "s3://AKIAIOSFODNN7EXAMPLE:" + canary + "/p", "r2://u:" + canary + "/p", "gs://u:" + canary + "/p", "hdfs://u:" + canary + "/p",
		// A URL without its slashes, which reads as a local path.
		"s3:/b/p?X-Amz-Signature=" + canary, "s3:/b?X-Amz-Signature=" + canary, "s3:/minio:" + canary + "/p", "gs:/b/p?X-Goog-Signature=" + canary,
		"s3:b/p?X-Amz-Signature=" + canary, "https:/b.s3.amazonaws.com/p?X-Amz-Signature=" + canary, "t3:b/p#token=" + canary,
		// An address without its scheme's colon, which reads as a local path: whatever
		// follows the two slashes, and user information after a scheme and one (NAME a
		// drive's letter), after // (NAME a scheme), after another word and //, first (an
		// email address), before the scheme, and encoded.
		"s3//minio:" + canary + "/p", "s3/a:/" + canary + "@b", "//http:" + canary + "@b", "s4//minio:" + canary + "@b/p", "me@example.org:" + canary + "@b", "minio:" + canary + "@s3://b", "minio%3A" + canary + "%40b",
		// A NAME and SECRET that read as a host with its port, and a path, once in a URL.
		"hdfs:/k:8020/" + canary + "@nn", "https:k:443/" + canary + "@h",
		// "://" that starts no URL: after a scheme and a slash, after a word with a dot, and after no word.
		"s3/minio://" + canary + "@b", "a.b://" + canary + "@c", "://" + canary + "@b", "x?X-Amz-Signature=" + canary + "//://k@b",
	}
	saved := []string{"./x.parquet?X-Amz-Signature=" + canary, "x%3Fsig=" + canary} // a local file, under its signed URL's name
	parent, dataset := filepath.Dir(t.TempDir()), filepath.Join(t.TempDir(), "ds")  // the parent of every directory check runs in
	var failed bytes.Buffer
	if code := Main(t.Context(), "", []string{"list", parent, "-o", dataset}, &bytes.Buffer{}, &failed); code != exitOK {
		t.Fatalf("list %s: exit %d, %s", parent, code, failed.String())
	}
	commands := [][]string{
		{"list", "ADDRESS", "-o", "ds", "--report", "r.json", "--anonymous", "--endpoint-url", endpoint},
		{"list", "ADDRESS", "-o", "ds", "--report", "r.json", "-v", "--log-format", "json"},
		{"list", "ADDRESS", "-o", "ds", "--report", "r.json", "--s3-profile", "none"},
		{"list", "ADDRESS", "-o", "s3://out/x", "--output-endpoint-url", endpoint, "--work-dir", "w", "--report", "r.json", "--anonymous", "--endpoint-url", endpoint},
		{"list", "src", "-o", "ADDRESS", "--work-dir", "w", "--report", "r.json"},
		{"list", "src", "-o", "ADDRESS", "--output-endpoint-url", endpoint, "--work-dir", "w", "--report", "r.json"},
		{"list", "src", "-o", "s3://b/x", "--work-dir", "ADDRESS", "--report", "r.json"},
		{"list", "s3://b", "-o", "ds", "--anonymous", "--endpoint-url", endpoint, "--seed-from", "ADDRESS", "--report", "r.json"},
		{"list", "src", "--report", "ADDRESS"},
		{"du", "ADDRESS", "--anonymous"},
		{"du", "--from-dataset", "ADDRESS"},
		{"du", "--from-dataset", dataset, "ADDRESS"},
		{"show", "ADDRESS"},
		{"show", "--raw", "ADDRESS"},
		{"resume", "ADDRESS", "--report", "r.json", "-v"},
		{"ADDRESS"},
		{"import", "listing", "src", "-o", "ADDRESS", "--source-uri", "https://example.org/", "--work-dir", "w", "--report", "r.json"},
		{"import", "listing", "src", "-o", "ds", "--source-uri", "https://example.org/", "--work-dir", "ADDRESS", "--report", "r.json"},
		{"import", "listing", "src", "-o", "ds", "--source-uri", "https://example.org/", "--report", "ADDRESS"},
		{"import", "s3-inventory", "src", "-o", "ds", "--seed-from", "ADDRESS", "--report", "r.json"},
		{"import", "s3-inventory", "ADDRESS", "-o", "ds", "--report", "r.json", "--anonymous", "--endpoint-url", endpoint},
		{"import", "gcs-inventory", "ADDRESS", "-o", "ds", "--report", "r.json", "--anonymous", "--endpoint-url", endpoint + "/storage/v1/"},
		{"import", "listing", "src", "-o", "ds", "--source-uri", "ADDRESS", "--report", "r.json"},
		{"import", "gcs-insights", "bq://proj.d", "--bucket", "b", "--staging", "ADDRESS", "-o", "ds", "--report", "r.json"},
		{"import", "gcs-insights", "bq://proj.d", "--bucket", "ADDRESS", "-o", "ds", "--report", "r.json"},
		{"list", "s3://b", "-o", "ds", "--anonymous", "--endpoint-url", "ADDRESS", "--report", "r.json"},
		{"list", "s3://b", "-o", "ds", "--anonymous", "--endpoint-url", endpoint, "--ca-bundle", "ADDRESS", "--report", "r.json"},
		{"list", "s3://b", "-o", "ds", "--endpoint-url", endpoint, "--s3-credentials-file", "ADDRESS", "--report", "r.json"},
		{"list", "gs://b", "-o", "ds", "--gcs-credentials-file", "ADDRESS", "--report", "r.json"},
		{"list", "src", "-o", "s3://out/x", "--output-gcs-credentials-file", "ADDRESS", "--work-dir", "w", "--report", "r.json"},
		{"list", "src", "-o", "gs://out/x", "--output-gcs-credentials-file", "ADDRESS", "--work-dir", "w", "--report", "r.json"},
		{"list", "src", "-o", "s3://out/x", "--output-endpoint-url", "ADDRESS", "--work-dir", "w", "--report", "r.json"},
		{"diag", "list", "src", "-o", "ds", "--trace-out", "ADDRESS", "--report", "r.json"},
		{"import", "hdfs-fsimage", "src", "-o", "ds", "--hdfs-nameservice", "ADDRESS", "--report", "r.json"},
		{"import", "hdfs-fsimage", "src", "-o", "ds", "--hdfs-nameservice", "nn", "--hdfs-version-file", "ADDRESS", "--report", "r.json"},
		{"import", "listing", "src", "-o", "ds", "--source-uri", "https://example.org/", "--duckdb", "ADDRESS", "--report", "r.json"},
	}
	sources := [][]string{
		{"list", "ADDRESS", "-o", "ds", "--report", "r.json", "-v"},
		{"show", "ADDRESS"},
	}
	for _, k := range importKinds {
		c := []string{"import", k.Name, "ADDRESS", "-o", "ds", "--report", "r.json", "-v"}
		switch k.Name {
		case "listing":
			c = append(c, "--source-uri", "https://example.org/")
		case "gcs-insights":
			c = append(c, "--bucket", "b")
		}
		sources = append(sources, c, append(slices.Clone(c), "--log-format", "json"))
	}
	blocked := false // a file s3: is in the directory: what is below it is no name of a file, as on Windows
	check := func(c []string, address string) {
		dir := t.TempDir()
		t.Chdir(dir)
		if err := os.MkdirAll("src/a", 0o755); err != nil {
			t.Fatal(err)
		}
		if blocked {
			for _, scheme := range []string{"s3:", "gs:", "https:"} {
				if err := os.WriteFile(scheme, nil, 0o644); err != nil {
					t.Skip(err)
				}
			}
		}
		args := slices.Clone(c)
		args[slices.Index(args, "ADDRESS")] = address
		var stdout, stderr bytes.Buffer
		if code := Main(t.Context(), "", args, &stdout, &stderr); code == exitOK {
			t.Errorf("%q: exit 0, want it refused", args)
		}
		wrote := map[string]string{"stdout": stdout.String(), "stderr": stderr.String()}
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				wrote["the name of "+filepath.Base(path)] = path
				return err
			}
			b, err := os.ReadFile(path)
			wrote[path] = path + string(b)
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		for where, text := range wrote {
			if strings.Contains(text, canary) {
				t.Errorf("%q: the secret is in %s: %s", args, where, text)
			}
		}
	}
	for _, a := range addresses {
		for _, c := range slices.Concat(commands, sources) {
			check(c, a)
		}
	}
	for _, a := range saved {
		for _, c := range sources {
			check(c, a)
		}
	}
	check([]string{"list", "src", "-o", "ADDRESS", "--report", "r.json"}, "nodir/x?X-Amz-Signature="+canary+".tsv")
	if runtime.GOOS != "windows" {
		blocked = true
		for _, a := range addresses {
			for _, c := range commands {
				check(c, a)
			}
		}
	}
	if sent := requests(); strings.Contains(sent, canary) {
		t.Errorf("the secret is in a request:\n%s", sent)
	}
}

// TestSignedAddress: the refusal says what to give instead, and a ? or # of
// the key's own is listed.
func TestSignedAddress(t *testing.T) {
	noCloud(t)
	endpoint, requests := anyStore(t)
	list := func(root string) (int, string) {
		var stderr bytes.Buffer
		code := Main(t.Context(), "", []string{"list", root, "--anonymous", "--endpoint-url", endpoint, "-o", filepath.Join(t.TempDir(), "ds")}, &bytes.Buffer{}, &stderr)
		return code, stderr.String()
	}
	if code, text := list("s3://b/p?x-id=GetObject&X-Amz-Signature=abc"); code != exitUsage || !strings.Contains(text, `root "s3://b/p?[redacted]": its path has a signed URL's query: give the address without it, and credentials by their own options`) {
		t.Errorf("exit %d, %s", code, text)
	}
	if requests() != "" {
		t.Errorf("a refused address was asked for: %s", requests())
	}
	if code, text := list("s3://b/what?signature#1"); code != exitOK || !strings.Contains(requests(), "prefix=what%3Fsignature%231") {
		t.Errorf("exit %d, %s; requests %s", code, text, requests())
	}
}

// TestTenantBucket: s3://TENANT:BUCKET is a bucket of a Ceph RGW's tenant, on
// that store's endpoint alone; BUCKET:PORT is no bucket anywhere.
func TestTenantBucket(t *testing.T) {
	noCloud(t)
	endpoint, requests := anyStore(t)
	run := func(args ...string) (int, string) {
		var stderr bytes.Buffer
		code := Main(context.Background(), "", append(args, "--anonymous", "-o", filepath.Join(t.TempDir(), "ds"), "--report", filepath.Join(t.TempDir(), "r.json")), &bytes.Buffer{}, &stderr)
		return code, stderr.String()
	}
	if code, text := run("list", "s3://tenant:bkt/p/", "--endpoint-url", endpoint); code != exitOK || !strings.Contains(requests(), "GET /tenant%3Abkt?") {
		t.Errorf("exit %d, %s; requests %s", code, text, requests())
	}
	if _, text := run("import", "s3-inventory", "s3://tenant:bkt/p/", "--endpoint-url", endpoint); !strings.Contains(requests(), "GET /tenant%3Abkt/p/manifest.json") {
		t.Errorf("%s; requests %s", text, requests())
	}
	asked := requests()
	for _, args := range [][]string{
		{"list", "s3://tenant:bkt/p/"}, {"import", "s3-inventory", "s3://tenant:bkt/p/"}, // of Amazon's
		{"list", "s3://b:9/p"}, {"list", "s3://b:9/p", "--endpoint-url", endpoint}, {"import", "s3-inventory", "s3://b:9/p", "--endpoint-url", endpoint},
		{"list", "s3://tenant:Bkt/p/", "--endpoint-url", endpoint}, {"list", "s3://my.tenant:bkt/p/", "--endpoint-url", endpoint}, {"import", "s3-inventory", "s3://tenant:Bkt/p/", "--endpoint-url", endpoint},
		{"list", "s3://tenant:bkt/x@b/p", "--endpoint-url", endpoint}, {"import", "s3-inventory", "s3://tenant:bkt/x@b/p", "--endpoint-url", endpoint},
	} {
		if code, text := run(args...); code != exitUsage || !strings.Contains(text, "TENANT:BUCKET") && !strings.Contains(text, `"s3://[redacted]"`) {
			t.Errorf("%q: exit %d, %s", args, code, text)
		}
	}
	if requests() != asked {
		t.Errorf("a refused bucket was asked for: %s", requests())
	}
}
