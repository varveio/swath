// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/swath/internal/command"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader/listing"
	live "github.com/varveio/swath/source"
	_ "github.com/varveio/swath/source/s3"
)

// noEndpoint clears the variables a listing takes an S3 endpoint from.
func noEndpoint(t *testing.T) {
	for _, v := range []string{"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"} {
		t.Setenv(v, "")
	}
}

// TestConnectionArgs: each option of source.Options, set alone, reaches a
// listing of every scheme that reads it as the flag here, and changes
// nothing for the others. An option source.Options gains fails here until
// this table says which schemes read it.
func TestConnectionArgs(t *testing.T) {
	noEndpoint(t)
	value := map[string]any{"string": "v", "bool": true, "int": 7, "float64": 2.5}
	reads := map[string]map[string]string{
		"Region":          {"s3": "--s3-region=v"},
		"Endpoint":        {"s3": "--endpoint-url=v", "gs": "--endpoint-url=v", "az": "--endpoint-url=v"},
		"PathStyle":       {"s3": "--s3-path-style"},
		"Profile":         {"s3": "--s3-profile=v"},
		"CredentialsFile": {"s3": "refused", "gs": "--gcs-credentials-file=v"},
		"Anonymous":       {"s3": "--anonymous", "gs": "--anonymous", "az": "--anonymous"},
		"UserProject":     {"gs": "--gcs-billing-project=v"},
		"MaxRequests":     {"s3": "--workers=7", "gs": "--workers=7", "az": "--workers=7", "vercel": "--workers=7"},
		"RequestRate":     {"s3": "--request-rate=2.5", "gs": "--request-rate=2.5", "az": "--request-rate=2.5", "vercel": "--request-rate=2.5"},
		"AzureRefuseHNS":  {"az": "--azure-refuse-hns"},
		"S3Compat":        {"s3": "--s3-compat=v"},
		"S3RequesterPays": {"s3": "--s3-requester-pays"},
		"S3FIPS":          {"s3": "--s3-fips=true"},
		"S3DualStack":     {"s3": "--s3-dualstack=true"},
		"AzureAssumeFlat": {"az": "--azure-assume-flat"},
		"CABundle":        {"s3": "--ca-bundle=v", "gs": "--ca-bundle=v", "az": "--ca-bundle=v", "vercel": "--ca-bundle=v"},
	}
	none := map[string][]string{"s3": {"--no-s3-path-style", "--s3-fips=false", "--s3-dualstack=false"}, "gs": nil, "az": nil, "vercel": nil}

	flags := command.ListFlags()
	ty := reflect.TypeFor[live.Options]()
	for i := range ty.NumField() {
		field := ty.Field(i)
		schemes, ok := reads[field.Name]
		if !ok {
			t.Errorf("source.Options.%s: connectionArgs is not known to pass it to a listing", field.Name)
			continue
		}
		for scheme, zero := range none {
			opts := live.Options{}
			reflect.ValueOf(&opts).Elem().Field(i).Set(reflect.ValueOf(value[field.Type.Kind().String()]))
			got, err := connectionArgs(&ListOptions{Source: scheme + "://b/p", Connection: &opts})
			want := schemes[scheme]
			if want == "refused" {
				if err == nil {
					t.Errorf("%s, %s: %q, want it refused", scheme, field.Name, got)
				}
				continue
			}
			var added []string
			for _, a := range got {
				if !slices.Contains(zero, a) {
					added = append(added, a)
				}
				if name, _, _ := strings.Cut(strings.TrimPrefix(a, "--"), "="); !slices.Contains(flags, name) {
					t.Errorf("%s, %s: swath list takes no %s", scheme, field.Name, a)
				}
			}
			if err != nil || strings.Join(added, " ") != want {
				t.Errorf("%s, %s: adds %q (%v), want %q", scheme, field.Name, added, err, want)
			}
		}
	}
	for scheme, want := range none {
		if got, err := connectionArgs(&ListOptions{Source: scheme + "://b", Connection: &live.Options{}}); err != nil || !slices.Equal(got, want) {
			t.Errorf("%s, no options: %q, %v; want %q", scheme, got, err, want)
		}
	}
}

// TestConnectionRefused: a connection a listing cannot be given as
// source.Open takes it is ErrUsage, before anything is sent or written.
func TestConnectionRefused(t *testing.T) {
	const elsewhere = "http://127.0.0.1:1"
	for _, tc := range []struct {
		name string
		env  map[string]string
		opts ListOptions
		want string
	}{
		{"a field that says the same", nil, ListOptions{Source: "s3://b", S3Region: "r", Connection: &live.Options{Region: "r"}}, "Connection with S3Region"},
		{"a switch that is off", nil, ListOptions{Source: "s3://b", S3PathStyle: new(false), Connection: &live.Options{}}, "Connection with S3PathStyle"},
		{"two bounds on requests", nil, ListOptions{Source: "s3://b", Workers: 2, Connection: &live.Options{MaxRequests: 4}}, "Connection with Workers"},
		{"no limiter under a bound", nil, ListOptions{Source: "s3://b", NoAdaptiveLimit: true, Connection: &live.Options{MaxRequests: 4}}, "Connection with NoAdaptiveLimit"},
		{"a bearer token", nil, ListOptions{Source: "s3://b", S3BearerTokenCommand: elsewhere, Connection: &live.Options{}}, "Connection with S3BearerTokenCommand"},
		{"a SAS", nil, ListOptions{Source: "az://a/c", AzureSASToken: elsewhere, Connection: &live.Options{}}, "Connection with AzureSASToken"},
		{"a SAS in the address", nil, ListOptions{Source: "az://a/c/p?sig=" + elsewhere, Connection: &live.Options{}}, "the source address has a query"},
		{"no certificate check", nil, ListOptions{Source: "gs://b", NoVerifySSL: true, Connection: &live.Options{}}, "Connection with NoVerifySSL"},
		{"a local source", nil, ListOptions{Source: "/data", Connection: &live.Options{}}, "is not an s3://"},
		{"a service URL", nil, ListOptions{Source: "https://a.blob.core.windows.net/c", Connection: &live.Options{}}, "is not an s3://"},
		{"a held root", nil, ListOptions{Root: &HeldRoot{}, Connection: &live.Options{}}, "Connection with Root"},
		{"an S3 credentials file", nil, ListOptions{Source: "s3://b", Connection: &live.Options{CredentialsFile: "f"}}, "Connection.CredentialsFile"},
		{"an endpoint in the environment", map[string]string{"AWS_ENDPOINT_URL": elsewhere}, ListOptions{Source: "s3://b", Connection: &live.Options{}}, "AWS_ENDPOINT_URL is set"},
		{"an S3 endpoint in the environment", map[string]string{"AWS_ENDPOINT_URL_S3": elsewhere}, ListOptions{Source: "s3://b", Connection: &live.Options{}}, "AWS_ENDPOINT_URL_S3 is set"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3test.NoCredentials(t)
			noEndpoint(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			tc.opts.Output = filepath.Join(t.TempDir(), "ds")
			r, err := List(context.Background(), tc.opts)
			want := ListResult{Status: ListFailed, Class: "usage", ExitCode: 2}
			if r != want || !errors.Is(err, ErrUsage) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("%+v, %v; want %+v, ErrUsage %q", r, err, want, tc.want)
			}
			if strings.Contains(err.Error(), elsewhere) {
				t.Fatalf("the error quotes the endpoint: %v", err)
			}
		})
	}

	// Refused only where the listing would read them.
	noEndpoint(t)
	t.Setenv("AWS_ENDPOINT_URL", elsewhere)
	if _, err := connectionArgs(&ListOptions{Source: "gs://b", Connection: &live.Options{}}); err != nil {
		t.Errorf("gs with AWS_ENDPOINT_URL: %v", err)
	}
	if _, err := connectionArgs(&ListOptions{Source: "s3://b", Connection: &live.Options{Endpoint: "http://h"}}); err != nil {
		t.Errorf("s3 with an Endpoint and AWS_ENDPOINT_URL: %v", err)
	}
	t.Setenv("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "TRUE")
	if _, err := connectionArgs(&ListOptions{Source: "s3://b", Connection: &live.Options{}}); err != nil {
		t.Errorf("s3 with AWS_ENDPOINT_URL ignored: %v", err)
	}
}

// TestConnectionSameStore: one connection value given to source.Open and
// to a listing reaches the same store with the same requests' addressing
// and requester-pays header, whatever the environment says of FIPS, and
// reads the same keys.
func TestConnectionSameStore(t *testing.T) {
	s3test.NoCredentials(t)
	noEndpoint(t)
	t.Setenv("AWS_USE_FIPS_ENDPOINT", "true")
	keys := []string{"logs/a", "logs/b/c", "logs/d", "other"}
	var mu sync.Mutex
	seen := map[string]int{}
	h := s3test.Handler(s3test.Backend(t, keys))
	endpoint := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen[r.URL.Path+" payer="+r.Header.Get("x-amz-request-payer")]++
		mu.Unlock()
		h.ServeHTTP(w, r)
	}))
	requests := func() []string {
		mu.Lock()
		defer mu.Unlock()
		var out []string
		for k := range seen {
			out = append(out, k)
		}
		clear(seen)
		slices.Sort(out)
		return out
	}
	conn := live.Options{Endpoint: endpoint, Region: "us-east-1", PathStyle: true, Anonymous: true, S3RequesterPays: true, MaxRequests: 2}

	src, err := live.Open(context.Background(), "s3://"+s3test.Name, conn)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	var walked []string
	if _, err := src.Walk(context.Background(), listing.WalkRequest{Prefix: []byte("logs/")}, func(b listing.WalkBatch) error {
		for _, e := range b.Entries {
			walked = append(walked, string(e.Key))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(walked)
	liveRequests := requests()

	var stdout, stderr bytes.Buffer
	r, err := List(context.Background(), ListOptions{Source: "s3://" + s3test.Name + "/logs/", Connection: &conn,
		Format: "tsv", Columns: []string{"key"}, NoHeader: true, Stdout: &stdout, Stderr: &stderr})
	if err != nil || !r.Complete {
		t.Fatalf("%+v, %v: %s", r, err, stderr.String())
	}
	want := []string{"logs/a", "logs/b/c", "logs/d"}
	if listed := strings.Fields(stdout.String()); !slices.Equal(walked, want) || !slices.Equal(listed, want) {
		t.Errorf("walked %q, listed %q; want %q", walked, listed, want)
	}
	listRequests := requests()
	if len(liveRequests) != 1 || !strings.HasSuffix(liveRequests[0], " payer=requester") || !slices.Equal(liveRequests, listRequests) {
		t.Errorf("requests: live %q, listing %q; want one form, with the requester-pays header", liveRequests, listRequests)
	}
}
