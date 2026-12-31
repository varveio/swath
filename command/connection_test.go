// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/command"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source/hdfs/hdfstest"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader/listing"
	live "github.com/varveio/swath/source"
	_ "github.com/varveio/swath/source/hdfs"
	_ "github.com/varveio/swath/source/s3"
)

// noEndpoint clears the variables a listing takes an S3 endpoint from.
func noEndpoint(t *testing.T) {
	for _, v := range []string{"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"} {
		t.Setenv(v, "")
	}
}

// eachOption calls do with every option of source.Options set alone, by
// name ("Endpoint", "S3.Region").
func eachOption(do func(name string, opts live.Options)) {
	value := map[reflect.Kind]any{reflect.String: "v", reflect.Bool: true, reflect.Int: 7, reflect.Float64: 2.5, reflect.Slice: []string{"v"}}
	var walk func(path []int, name string, ty reflect.Type)
	walk = func(path []int, name string, ty reflect.Type) {
		for i := range ty.NumField() {
			f, at := ty.Field(i), append(slices.Clone(path), i)
			if f.Type.Kind() == reflect.Struct {
				walk(at, name+f.Name+".", f.Type)
				continue
			}
			var opts live.Options
			reflect.ValueOf(&opts).Elem().FieldByIndex(at).Set(reflect.ValueOf(value[f.Type.Kind()]))
			do(name+f.Name, opts)
		}
	}
	walk(nil, "", reflect.TypeFor[live.Options]())
}

// noConnection are the schemes of the command's sources that a Connection
// is refused for, each with the reason.
var noConnection = map[string]string{
	"": "a local path has no connection",
}

// connectionSchemes are the schemes of the command's other sources.
func connectionSchemes() []string {
	var schemes []string
	for _, f := range registry.Factories() {
		if _, ok := noConnection[f.Scheme]; !ok {
			schemes = append(schemes, f.Scheme)
		}
	}
	return schemes
}

// refusedOptions are options of source.Options that connectionArgs refuses
// for a scheme rather than silently ignoring (for example Anonymous on
// providers that cannot send unauthenticated requests).
var refusedOptions = map[string][]string{
	"Anonymous": {"hdfs", "vercel"},
}

// connectionFlags are the swath list flags Connection gives.
func connectionFlags(t *testing.T) []string {
	noEndpoint(t)
	var flags []string
	eachOption(func(name string, opts live.Options) {
		for _, scheme := range connectionSchemes() {
			args, err := connectionArgs(t.Context(), &ListOptions{Source: scheme + "://b/p", Connection: &opts})
			if slices.Contains(refusedOptions[name], scheme) {
				if err == nil {
					t.Errorf("%s, %s: expected refusal, got %q", scheme, name, args)
				}
				continue
			}
			if err != nil {
				t.Errorf("%s, %s: %v", scheme, name, err)
			}
			for _, a := range args {
				flag, _, _ := strings.Cut(strings.TrimPrefix(a, "--"), "=")
				flags = append(flags, flag)
			}
		}
	})
	return flags
}

// TestConnectionArgs: each option of source.Options, set alone, reaches a
// listing of every scheme that reads it as the flag here, and changes
// nothing for the others. An option source.Options gains fails here until
// this table says which schemes read it, and a source the command gains
// fails here until connectionArgs takes its scheme or noConnection says why
// it has no connection.
func TestConnectionArgs(t *testing.T) {
	noEndpoint(t)
	reads := map[string]map[string]string{
		"Endpoint":            {"s3": "--endpoint-url=v", "gs": "--endpoint-url=v", "az": "--endpoint-url=v"},
		"Anonymous":           {"s3": "--anonymous", "gs": "--anonymous", "az": "--anonymous"},
		"CABundle":            {"s3": "--ca-bundle=v", "gs": "--ca-bundle=v", "az": "--ca-bundle=v", "vercel": "--ca-bundle=v", "hdfs": "--ca-bundle=v"},
		"MaxRequests":         {"s3": "--workers=7", "gs": "--workers=7", "az": "--workers=7", "vercel": "--workers=7", "hdfs": "--workers=7"},
		"RequestRate":         {"s3": "--request-rate=2.5", "gs": "--request-rate=2.5", "az": "--request-rate=2.5", "vercel": "--request-rate=2.5", "hdfs": "--request-rate=2.5"},
		"S3.Region":           {"s3": "--s3-region=v"},
		"S3.PathStyle":        {"s3": "--s3-path-style"},
		"S3.Profile":          {"s3": "--s3-profile=v"},
		"S3.CredentialsFile":  {"s3": "--s3-credentials-file=v"},
		"S3.Compat":           {"s3": "--s3-compat=v"},
		"S3.RequesterPays":    {"s3": "--s3-requester-pays"},
		"S3.FIPS":             {"s3": "--s3-fips"},
		"S3.DualStack":        {"s3": "--s3-dualstack"},
		"GCS.CredentialsFile": {"gs": "--gcs-credentials-file=v"},
		"GCS.UserProject":     {"gs": "--gcs-billing-project=v"},
		"Azure.RefuseHNS":     {"az": "--azure-refuse-hns"},
		"Azure.AssumeFlat":    {"az": "--azure-assume-flat"},
		"Vercel.TokenEnv":     {"vercel": "--vercel-token-env=v"},
		"HDFS.NameNodes":      {"hdfs": "--hdfs-namenode=v"},
	}
	// The flags a listing is given for no options at all.
	none := map[string][]string{"s3": {"--no-s3-path-style", "--no-s3-fips", "--no-s3-dualstack"}}
	schemes := connectionSchemes()
	for _, scheme := range schemes {
		if got, err := connectionArgs(t.Context(), &ListOptions{Source: scheme + "://b", Connection: &live.Options{}}); err != nil || !slices.Equal(got, none[scheme]) {
			t.Errorf("%s, no options: %q, %v; want %q", scheme, got, err, none[scheme])
		}
	}
	for scheme, reason := range noConnection {
		if !slices.ContainsFunc(registry.Factories(), func(f registry.Factory) bool { return f.Scheme == scheme }) {
			t.Errorf("noConnection names %q, which the command does not list", scheme)
		}
		if got, err := connectionArgs(t.Context(), &ListOptions{Source: scheme + "://b", Connection: &live.Options{}}); err == nil {
			t.Errorf("%q takes a Connection as %q, and is in noConnection (%s)", scheme, got, reason)
		}
	}

	flags := command.ListFlags()
	eachOption(func(name string, opts live.Options) {
		want, ok := reads[name]
		if !ok {
			t.Errorf("source.Options.%s: connectionArgs is not known to pass it to a listing", name)
			return
		}
		for _, scheme := range schemes {
			got, err := connectionArgs(t.Context(), &ListOptions{Source: scheme + "://b/p", Connection: &opts})
			if slices.Contains(refusedOptions[name], scheme) {
				if err == nil {
					t.Errorf("%s, %s: expected refusal, got %q", scheme, name, got)
				}
				continue
			}
			var added []string
			for _, a := range got {
				if !slices.Contains(none[scheme], a) {
					added = append(added, a)
				}
				if flag, _, _ := strings.Cut(strings.TrimPrefix(a, "--"), "="); !slices.Contains(flags, flag) {
					t.Errorf("%s, %s: swath list takes no %s", scheme, name, a)
				}
			}
			if err != nil || strings.Join(added, " ") != want[scheme] {
				t.Errorf("%s, %s: adds %q (%v), want %q", scheme, name, added, err, want[scheme])
			}
		}
	})
	for _, c := range []struct {
		name, scheme string
		opts         live.Options
		want         []string
	}{
		// source.Open reads no credentials for an anonymous connection.
		{"anonymous with credentials", "s3", live.Options{Anonymous: true, S3: live.S3Options{Region: "r", Profile: "p", CredentialsFile: "f"}},
			[]string{"--s3-region=r", "--no-s3-path-style", "--no-s3-fips", "--no-s3-dualstack", "--anonymous"}},
		{"anonymous with credentials", "gs", live.Options{Anonymous: true, GCS: live.GCSOptions{CredentialsFile: "f"}}, []string{"--anonymous"}},
		{"repeated namenodes preserve order", "hdfs", live.Options{CABundle: "/ca.pem", HDFS: live.HDFSOptions{NameNodes: []string{"https://nn2.example:9871", "https://nn1.example:9871"}}},
			[]string{"--hdfs-namenode=https://nn2.example:9871", "--hdfs-namenode=https://nn1.example:9871", "--ca-bundle=/ca.pem"}},
	} {
		if got, err := connectionArgs(t.Context(), &ListOptions{Source: c.scheme + "://b", Connection: &c.opts}); err != nil || !slices.Equal(got, c.want) {
			t.Errorf("%s, %s: %q, %v; want %q", c.scheme, c.name, got, err, c.want)
		}
	}
}

// TestConnectionRefused: a connection a listing cannot be given as
// source.Open takes it is ErrUsage, before anything is sent or written.
func TestConnectionRefused(t *testing.T) {
	const elsewhere = "http://127.0.0.1:1"
	dir := t.TempDir()
	config, credentials := filepath.Join(dir, "config"), filepath.Join(dir, "credentials")
	for name, text := range map[string]string{
		config:      "[profile store]\nendpoint_url = " + elsewhere + "\n[profile plain]\nregion = r\n[profile half]\naws_access_key_id = ID\nendpoint_url = " + elsewhere + "\n",
		credentials: "[file]\nendpoint_url = " + elsewhere + "\n",
	} {
		if err := os.WriteFile(name, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	profiles := map[string]string{"AWS_CONFIG_FILE": config}
	for _, tc := range []struct {
		name string
		env  map[string]string
		opts ListOptions
		want string
	}{
		{"two bounds on requests", nil, ListOptions{Source: "s3://b", Workers: 2, Connection: &live.Options{MaxRequests: 4}}, "Connection.MaxRequests with Workers"},
		{"no limiter under a bound", nil, ListOptions{Source: "s3://b", NoAdaptiveLimit: true, Connection: &live.Options{MaxRequests: 4}}, "Connection.MaxRequests with Workers or NoAdaptiveLimit"},
		{"hdfs namenodes in both places", nil, ListOptions{Source: "hdfs://analytics", HDFSNameNodes: []string{"http://nn1:9870"}, Connection: &live.Options{HDFS: live.HDFSOptions{NameNodes: []string{"http://nn2:9870"}}}}, "Connection.HDFS.NameNodes with HDFSNameNodes"},
		{"anonymous hdfs", nil, ListOptions{Source: "hdfs://analytics", Connection: &live.Options{Anonymous: true, HDFS: live.HDFSOptions{NameNodes: []string{"https://nn1.example:9871"}}}}, "Anonymous Connection is not supported for hdfs://"},
		{"anonymous vercel", nil, ListOptions{Source: "vercel://store_parity", Connection: &live.Options{Anonymous: true}}, "Anonymous Connection is not supported for vercel://"},
		{"a local source", nil, ListOptions{Source: "/data", Connection: &live.Options{}}, "is not an s3://"},
		{"a service URL", nil, ListOptions{Source: "https://a.blob.core.windows.net/c", Connection: &live.Options{}}, "is not an s3://"},
		{"a held root", nil, ListOptions{Root: &HeldRoot{}, Connection: &live.Options{}}, "Connection with Root"},
		{"an anonymous credentials file without a region", nil, ListOptions{Source: "s3://b", Connection: &live.Options{Anonymous: true, S3: live.S3Options{CredentialsFile: "f"}}}, "give the Region"},
		{"an anonymous profile without its region", nil, ListOptions{Source: "s3://b", Connection: &live.Options{Anonymous: true, S3: live.S3Options{Profile: "p"}}}, "give the Region"},
		{"an endpoint in the environment", map[string]string{"AWS_ENDPOINT_URL": elsewhere}, ListOptions{Source: "s3://b", Connection: &live.Options{}}, "AWS_ENDPOINT_URL is set"},
		{"an S3 endpoint in the environment", map[string]string{"AWS_ENDPOINT_URL_S3": elsewhere}, ListOptions{Source: "s3://b", Connection: &live.Options{}}, "AWS_ENDPOINT_URL_S3 is set"},
		{"a profile's endpoint", profiles, ListOptions{Source: "s3://b", Connection: &live.Options{S3: live.S3Options{Profile: "store"}}}, "the profile's endpoint_url is set"},
		{"a credentials file's endpoint", profiles, ListOptions{Source: "s3://b", Connection: &live.Options{S3: live.S3Options{Profile: "file", CredentialsFile: credentials}}}, "the profile's endpoint_url is set"},
		{"the environment's profile's endpoint, anonymous", map[string]string{"AWS_CONFIG_FILE": config, "AWS_PROFILE": "store"},
			ListOptions{Source: "s3://b", Connection: &live.Options{Anonymous: true, S3: live.S3Options{Region: "r", Profile: "plain"}}}, "the profile's endpoint_url is set"},
		{"the same beside half a key pair", map[string]string{"AWS_CONFIG_FILE": config, "AWS_PROFILE": "half"},
			ListOptions{Source: "s3://b", Connection: &live.Options{Anonymous: true}}, "the profile's endpoint_url is set"},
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
	if _, err := connectionArgs(t.Context(), &ListOptions{Source: "gs://b", Connection: &live.Options{}}); err != nil {
		t.Errorf("gs with AWS_ENDPOINT_URL: %v", err)
	}
	if _, err := connectionArgs(t.Context(), &ListOptions{Source: "s3://b", Connection: &live.Options{Endpoint: "http://h"}}); err != nil {
		t.Errorf("s3 with an Endpoint and AWS_ENDPOINT_URL: %v", err)
	}
	t.Setenv("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "TRUE")
	if _, err := connectionArgs(t.Context(), &ListOptions{Source: "s3://b", Connection: &live.Options{}}); err != nil {
		t.Errorf("s3 with AWS_ENDPOINT_URL ignored: %v", err)
	}
	t.Setenv("AWS_CONFIG_FILE", config)
	if _, err := connectionArgs(t.Context(), &ListOptions{Source: "s3://b", Connection: &live.Options{S3: live.S3Options{Profile: "store"}}}); err != nil {
		t.Errorf("s3 with the profile's endpoint ignored: %v", err)
	}
	noEndpoint(t)
	t.Setenv("AWS_PROFILE", "store")
	if _, err := connectionArgs(t.Context(), &ListOptions{Source: "s3://b", Connection: &live.Options{S3: live.S3Options{Profile: "plain"}}}); err != nil {
		t.Errorf("s3 with another profile than the environment's: %v", err)
	}
}

// TestConnectionRefusedCanceled: a call whose context has ended returns
// canceled and runs nothing, also with a Connection a listing refuses, as
// with a refused flag: cancellation comes before the options.
func TestConnectionRefusedCanceled(t *testing.T) {
	s3test.NoCredentials(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for name, opts := range map[string]ListOptions{
		"a refused Connection": {Source: "s3://b", Workers: 2, Connection: &live.Options{MaxRequests: 4}},
		"a refused flag":       {Source: "s3://b", Workers: -1},
	} {
		opts.Output = filepath.Join(t.TempDir(), "ds")
		r, err := List(ctx, opts)
		if r.Status != ListCanceled || !errors.Is(err, context.Canceled) || errors.Is(err, ErrUsage) {
			t.Errorf("%s: %+v, %v", name, r, err)
		}
		if _, err := List(context.Background(), opts); !errors.Is(err, ErrUsage) {
			t.Errorf("%s, not canceled: %v", name, err)
		}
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
	conn := live.Options{Endpoint: endpoint, Anonymous: true, MaxRequests: 2, S3: live.S3Options{Region: "us-east-1", PathStyle: true, RequesterPays: true}}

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

// TestConnectionCredentialsFile: a live read and a listing given one
// connection sign with its S3 credentials file.
func TestConnectionCredentialsFile(t *testing.T) {
	s3test.NoCredentials(t)
	noEndpoint(t)
	file := filepath.Join(t.TempDir(), "credentials")
	if err := os.WriteFile(file, []byte("[default]\naws_access_key_id = AKIAFROMFILE\naws_secret_access_key = secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var signed, other atomic.Int64
	h := s3test.Handler(s3test.Backend(t, []string{"a"}))
	endpoint := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.Header.Get("Authorization"), "Credential=AKIAFROMFILE/") {
			signed.Add(1)
		} else {
			other.Add(1)
		}
		h.ServeHTTP(w, r)
	}))
	conn := live.Options{Endpoint: endpoint, S3: live.S3Options{Region: "us-east-1", PathStyle: true, CredentialsFile: file}}

	src, err := live.Open(t.Context(), "s3://"+s3test.Name, conn)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if _, err := src.Page(t.Context(), listing.PageRequest{Limit: 10}); err != nil || signed.Swap(0) == 0 {
		t.Fatalf("a live page: %v, or not signed from the file", err)
	}
	out := filepath.Join(t.TempDir(), "ds")
	if r, err := List(t.Context(), ListOptions{Source: "s3://" + s3test.Name, Connection: &conn, Output: out}); err != nil || !r.Complete || signed.Load() == 0 || other.Load() != 0 {
		t.Fatalf("a listing: %+v, %v; %d requests signed from the file, %d not", r, err, signed.Load(), other.Load())
	}
}

// TestConnectionHDFS: decoded HDFS options round-trip through Connection into
// swath list, preserving NameNode order across standby failover, and
// HDFSNameNodes still works alongside Connection when Connection.HDFS.NameNodes
// is empty.
func TestConnectionHDFS(t *testing.T) {
	t.Setenv("HDFS_DELEGATION_TOKEN", "")
	t.Setenv("HADOOP_USER_NAME", "tester")

	ns := hdfstest.New()
	ns.Add("/warehouse/", "/warehouse/a.parquet", "/warehouse/b.parquet")
	ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool {
		if r.NameNode == 0 {
			hdfstest.Exception(w, http.StatusForbidden, "StandbyException", "Operation category READ is not supported in state standby")
			return true
		}
		return false
	}
	nn0 := ns.NameNode(t, 0)
	nn1 := ns.NameNode(t, 1)

	conn, err := live.DecodeOptionValues("hdfs", map[string][]string{
		"namenode": {nn0.URL, nn1.URL},
	})
	if err != nil {
		t.Fatalf("DecodeOptionValues: %v", err)
	}
	conn.MaxRequests = 2

	var stdout, stderr bytes.Buffer
	r, err := List(t.Context(), ListOptions{
		Source:     "hdfs://analytics/warehouse/",
		Connection: &conn,
		Format:     "tsv",
		Columns:    []string{"key"},
		NoHeader:   true,
		Stdout:     &stdout,
		Stderr:     &stderr,
	})
	if err != nil || !r.Complete {
		t.Fatalf("hdfs list with Connection: %+v, %v: %s", r, err, stderr.String())
	}
	want := []string{"warehouse/a.parquet", "warehouse/b.parquet"}
	if got := strings.Fields(stdout.String()); !slices.Equal(got, want) {
		t.Errorf("listed %q, want %q", got, want)
	}
	reqs := ns.Requests()
	if len(reqs) < 2 || reqs[0].NameNode != 0 || reqs[1].NameNode != 1 {
		t.Errorf("requests = %+v, want nn0 standby then failover to nn1", reqs)
	}

	// Connection without HDFS.NameNodes composes cleanly with ListOptions.HDFSNameNodes.
	stdout.Reset()
	stderr.Reset()
	r, err = List(t.Context(), ListOptions{
		Source:        "hdfs://analytics/warehouse/",
		HDFSNameNodes: []string{nn1.URL},
		Connection:    &live.Options{MaxRequests: 2},
		Format:        "tsv",
		Columns:       []string{"key"},
		NoHeader:      true,
		Stdout:        &stdout,
		Stderr:        &stderr,
	})
	if err != nil || !r.Complete {
		t.Fatalf("hdfs list with HDFSNameNodes + Connection: %+v, %v: %s", r, err, stderr.String())
	}
	if got := strings.Fields(stdout.String()); !slices.Equal(got, want) {
		t.Errorf("listed %q, want %q", got, want)
	}
}

// TestConnectionHDFSAnonymousRefused: requesting Anonymous on HDFS fails with
// ErrUsage before opening HDFS or sending any request with ambient credentials
// (HDFS_DELEGATION_TOKEN / HADOOP_USER_NAME).
func TestConnectionHDFSAnonymousRefused(t *testing.T) {
	const token = "SAMPLESECRET_DELEGATION_TOKEN"
	t.Setenv("HDFS_DELEGATION_TOKEN", token)
	t.Setenv("HADOOP_USER_NAME", "tester")

	ns := hdfstest.New()
	ns.Add("/warehouse/", "/warehouse/a.parquet")
	nn := ns.TLSNameNode(t, 0)

	r, err := List(t.Context(), ListOptions{
		Source:     "hdfs://analytics/warehouse/",
		Connection: &live.Options{Anonymous: true, HDFS: live.HDFSOptions{NameNodes: []string{nn.URL}}},
		Output:     filepath.Join(t.TempDir(), "ds"),
	})
	want := ListResult{Status: ListFailed, Class: "usage", ExitCode: 2}
	if r != want || !errors.Is(err, ErrUsage) || !strings.Contains(err.Error(), "Anonymous Connection is not supported for hdfs://") {
		t.Fatalf("got (%+v, %v), want (%+v, ErrUsage)", r, err, want)
	}
	if strings.Contains(err.Error(), token) {
		t.Errorf("error leaked delegation token: %v", err)
	}
	if reqs := ns.Requests(); len(reqs) != 0 {
		t.Errorf("sent %d HTTP requests to NameNode despite Anonymous refusal: %+v", len(reqs), reqs)
	}
}
