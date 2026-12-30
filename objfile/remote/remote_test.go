// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package remote

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/objfile/azblob/azfake"
	"github.com/varveio/swath/objfile/internal/objfiletest"
	"github.com/varveio/swath/objfile/internal/ranged"
)

const secret = "secret-key-never-recorded"

var data = bytes.Repeat([]byte("0123456789abcdef"), 512)

// store serves the object ds/obj of bucket (or container) bkt on the S3,
// GCS (JSON metadata and alt=media reads) and Azure Blob APIs. With shiftRest set,
// a ranged read's body is cut half way and every later read shifted by one
// byte.
type store struct {
	shiftRest bool
	reads     atomic.Int32
	// barrier, if set, makes the first barrier ranged reads wait until
	// all of them have arrived.
	barrier int32
	arrived chan struct{}
}

func (s *store) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if name, ok := strings.CutPrefix(r.URL.Path, "/storage/v1/b/bkt/o/"); ok {
		if name != "ds/obj" {
			http.Error(w, `{"error":{"code":404}}`, http.StatusNotFound)
			return
		}
		if r.URL.Query().Get("alt") != "media" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"bucket": "bkt", "name": name, "size": strconv.Itoa(len(data)), "generation": "7"})
			return
		}
	} else if r.URL.Path != "/bkt/ds/obj" {
		w.Header().Set("x-ms-error-code", "BlobNotFound")
		http.Error(w, "NoSuchKey", http.StatusNotFound)
		return
	}
	w.Header().Set("ETag", `"e1"`)
	w.Header().Set("X-Goog-Generation", "7")
	w.Header().Set("x-ms-blob-type", "BlockBlob")
	w.Header().Set("Last-Modified", "Thu, 01 Jan 1970 00:00:00 GMT")
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		return
	}
	rng := r.Header.Get("Range")
	if rng == "" {
		rng = r.Header.Get("x-ms-range")
	}
	var start, end int
	if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err != nil || end >= len(data) {
		http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	read := s.reads.Add(1)
	if read <= s.barrier {
		if read == s.barrier {
			close(s.arrived)
		}
		select {
		case <-s.arrived:
		case <-r.Context().Done():
			return
		}
	}
	if s.shiftRest && read > 1 {
		start, end = start+1, end+1
	}
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
	w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
	w.WriteHeader(http.StatusPartialContent)
	if s.shiftRest && read == 1 {
		_, _ = w.Write(data[start : start+(end-start+1)/2])
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}
	_, _ = w.Write(data[start : end+1])
}

// isolate points every provider's default configuration at nothing on this
// machine.
func isolate(t *testing.T) {
	for _, v := range []string{"AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE"} {
		t.Setenv(v, t.TempDir()+"/none")
	}
	for _, v := range []string{"AWS_PROFILE", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_CA_BUNDLE", "STORAGE_EMULATOR_HOST", "GOOGLE_APPLICATION_CREDENTIALS"} {
		t.Setenv(v, "")
	}
}

// server serves st, counting the connections made to it.
type server struct {
	*httptest.Server
	conns  atomic.Int32  // connections ever opened
	closed chan struct{} // one value for each that has closed
}

func serve(t *testing.T, st *store) *server {
	srv := unstarted(st)
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

// serveTLS is serve with a certificate no system root signs, and the PEM
// file that holds it.
func serveTLS(t *testing.T, st *store) (*server, string) {
	t.Helper()
	srv := unstarted(st)
	srv.Config.ErrorLog = log.New(io.Discard, "", 0) // the handshakes a client without the bundle breaks off
	srv.StartTLS()
	t.Cleanup(srv.Close)
	bundle := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return srv, bundle
}

func unstarted(st *store) *server {
	srv := &server{Server: httptest.NewUnstartedServer(st), closed: make(chan struct{}, 1024)}
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			srv.conns.Add(1)
		case http.StateClosed, http.StateHijacked:
			srv.closed <- struct{}{}
		}
	}
	return srv
}

// check opens ds/obj through location's Store (Open, or OpenWith with o),
// pinned under its scope, reads it, closes the Store, which must close its
// connections to srv, and returns the Store's scope and the snapshot.
func check(t *testing.T, srv *server, location string, o *Options) (string, []byte) {
	t.Helper()
	ctx := context.Background()
	var s *Store
	var err error
	if o == nil {
		s, err = Open(ctx, location)
	} else {
		s, err = OpenWith(ctx, location, *o)
	}
	if err != nil {
		t.Fatal(err)
	}
	p := objfile.Pin(objfile.Limit(s, 4), s.Scope())
	f, err := p.Open(ctx, "obj")
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 1000)
	if _, err := f.ReadAt(got, 100); err != nil || !bytes.Equal(got, data[100:1100]) {
		t.Fatalf("ReadAt: %v", err)
	}
	if _, err := p.Open(ctx, "missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open(missing) = %v, want fs.ErrNotExist", err)
	}
	// Every attempt is observed, through the wrappers, with the store's
	// name for it (the prefix included), and the Store says so.
	if !s.ReportsIO() || !p.ReportsIO() || !f.(objfile.IOReporter).ReportsIO() {
		t.Fatal("the Store, its pinned Opener or its Object does not report complete observation")
	}
	obs := &objfiletest.Observer{}
	octx := objfile.WithObserver(ctx, obs)
	g, err := p.Open(octx, "obj")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.WithContext(octx).ReadAt(got, 100); err != nil {
		t.Fatal(err)
	}
	reqs, ends := obs.Events()
	if len(reqs) != 2 || len(ends) != 2 || reqs[0].Kind != objfile.MetadataRequest || reqs[1] != (objfile.Request{Kind: objfile.RangeRequest, Name: "ds/obj", Off: 100, Len: 1000}) ||
		ends[1] != (objfile.RequestResult{Bytes: 1000}) || reqs[0].Name != "ds/obj" {
		t.Fatalf("observed %+v, %+v; want the metadata request and the range", reqs, ends)
	}
	snap, err := p.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(snap, []byte(secret)) || strings.Contains(s.Scope(), secret) {
		t.Fatalf("a credential is in the scope or snapshot: %s", snap)
	}
	if int(srv.conns.Load()) == len(srv.closed) {
		t.Fatal("no connection to the server is open")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for n := range srv.conns.Load() {
		select {
		case <-srv.closed:
		case <-time.After(10 * time.Second):
			t.Fatalf("%d connections open after Close", srv.conns.Load()-n)
		}
	}
	return s.Scope(), snap
}

func TestOpenS3(t *testing.T) {
	isolate(t)
	srv := serve(t, &store{})
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDTEST")
	t.Setenv("AWS_SECRET_ACCESS_KEY", secret)
	scope, snap := check(t, srv, "s3://bkt/ds", nil)
	if want := "s3://bkt/ds/ at " + srv.URL; scope != want {
		t.Errorf("Scope = %q, want %q", scope, want)
	}
	want := `{"version":1,"scope":"s3://bkt/ds/ at ` + srv.URL + `","objects":{"obj":{"size":8192,"identity":"\"e1\""}}}`
	if string(snap) != want {
		t.Errorf("Snapshot = %s, want %s", snap, want)
	}
}

func TestOpenGCS(t *testing.T) {
	isolate(t)
	srv := serve(t, &store{})
	u, _ := url.Parse(srv.URL)
	t.Setenv("STORAGE_EMULATOR_HOST", u.Host)
	if scope, _ := check(t, srv, "gs://bkt/ds/", nil); scope != "gs://bkt/ds/ at "+u.Host {
		t.Errorf("Scope = %q", scope)
	}

	// The Store's client checks every ranged answer (ranged.Transport): the
	// rest of a body cut short, requested again, is shifted.
	shifted := serve(t, &store{shiftRest: true})
	u, _ = url.Parse(shifted.URL)
	t.Setenv("STORAGE_EMULATOR_HOST", u.Host)
	s, err := Open(context.Background(), "gs://bkt/ds/")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	f, err := s.Open(context.Background(), "obj")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ReadAt(make([]byte, 1000), 100); err == nil {
		t.Error("a shifted range was accepted")
	}
}

// TestOpenWithS3: an endpoint, profile and region the Options give are
// the Store's, path-style; the environment's endpoint is not sent a request.
func TestOpenWithS3(t *testing.T) {
	isolate(t)
	st := &store{}
	srv := serve(t, st)
	other := serve(t, &store{})
	t.Setenv("AWS_ENDPOINT_URL_S3", other.URL)
	cfg := t.TempDir() + "/config"
	if err := os.WriteFile(cfg, []byte("[profile src]\naws_access_key_id = AKIDSRC\naws_secret_access_key = "+secret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", cfg)
	var signed atomic.Value
	srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signed.Store(r.Header.Get("Authorization"))
		st.ServeHTTP(w, r)
	})
	scope, _ := check(t, srv, "s3://bkt/ds", &Options{Endpoint: srv.URL, Profile: "src", Region: "eu-west-3"})
	if want := "s3://bkt/ds/ at " + srv.URL; scope != want {
		t.Errorf("Scope = %q, want %q", scope, want)
	}
	if a, _ := signed.Load().(string); !strings.HasPrefix(a, "AWS4-HMAC-SHA256 Credential=AKIDSRC/") || !strings.Contains(a, "/eu-west-3/s3/") {
		t.Errorf("a request signed %q", a)
	}
	if other.conns.Load() != 0 {
		t.Error("the environment's endpoint was sent a request")
	}
}

// TestOpenWithS3CABundle: a CA bundle the AWS configuration names
// (AWS_CA_BUNDLE, or a profile's ca_bundle) is what the Store trusts, signed
// or anonymous, and what the credential chain does: an endpoint whose
// certificate it holds is read, every attempt still observed (check), and
// without it the same endpoint is refused.
func TestOpenWithS3CABundle(t *testing.T) {
	isolate(t)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDTEST")
	t.Setenv("AWS_SECRET_ACCESS_KEY", secret)
	for name, o := range map[string]Options{"signed": {}, "anonymous": {Anonymous: true}} {
		t.Run(name, func(t *testing.T) {
			srv, bundle := serveTLS(t, &store{})
			o.Endpoint = srv.URL
			s, err := OpenWith(t.Context(), "s3://bkt/ds", o)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			var unknown x509.UnknownAuthorityError
			if _, err := s.Open(t.Context(), "obj"); !errors.As(err, &unknown) {
				t.Fatalf("Open without the bundle = %v, want an unknown authority", err)
			}
			t.Setenv("AWS_CA_BUNDLE", bundle)
			check(t, srv, "s3://bkt/ds", &o)
		})
	}

	// A program that turned HTTP/2 off for its default transport reads
	// without it, bundle or not, also where the endpoint offers it.
	for _, with := range []bool{false, true} {
		t.Run(fmt.Sprintf("http2 off, bundle %t", with), func(t *testing.T) {
			srv := unstarted(&store{})
			srv.EnableHTTP2 = true
			srv.StartTLS()
			t.Cleanup(srv.Close)
			cert := &pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}
			tr := &http.Transport{TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{}}
			if with {
				bundle := filepath.Join(t.TempDir(), "ca.pem")
				if err := os.WriteFile(bundle, pem.EncodeToMemory(cert), 0o600); err != nil {
					t.Fatal(err)
				}
				t.Setenv("AWS_CA_BUNDLE", bundle)
			} else {
				roots := x509.NewCertPool()
				roots.AddCert(srv.Certificate())
				tr.TLSClientConfig = &tls.Config{RootCAs: roots}
			}
			defer func(d http.RoundTripper) { http.DefaultTransport = d }(http.DefaultTransport)
			http.DefaultTransport = tr
			check(t, srv, "s3://bkt/ds", &Options{Endpoint: srv.URL})
		})
	}

	// The profile's bundle, and credentials the chain asks a token service
	// for that only the bundle trusts, over a connection it does not keep.
	t.Run("profile", func(t *testing.T) {
		srv, bundle := serveTLS(t, &store{})
		var asked atomic.Int32
		sts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			asked.Add(1)
			if !r.Close {
				t.Error("the token service's connection is kept, and Store.Close does not close it")
			}
			fmt.Fprintf(w, `<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials>
<AccessKeyId>AKWEB</AccessKeyId><SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken><Expiration>%s</Expiration>
</Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`, time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
		}))
		sts.StartTLS()
		t.Cleanup(sts.Close)
		dir := t.TempDir()
		token, cfg := filepath.Join(dir, "token"), filepath.Join(dir, "config")
		if err := os.WriteFile(token, []byte("jwt"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cfg, []byte("[profile src]\nrole_arn = arn:aws:iam::111111111111:role/r\nweb_identity_token_file = "+token+"\nca_bundle = "+bundle+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("AWS_CONFIG_FILE", cfg)
		t.Setenv("AWS_ACCESS_KEY_ID", "")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "")
		t.Setenv("AWS_ENDPOINT_URL_STS", sts.URL)
		check(t, srv, "s3://bkt/ds", &Options{Endpoint: srv.URL, Profile: "src"})
		if asked.Load() != 1 {
			t.Errorf("the token service was asked %d times, want 1", asked.Load())
		}
	})
}

// TestOpenWithGCSEmulator: an emulator the Options name is reached without
// credentials, STORAGE_EMULATOR_HOST unset.
func TestOpenWithGCSEmulator(t *testing.T) {
	isolate(t)
	srv := serve(t, &store{})
	u, _ := url.Parse(srv.URL)
	if scope, _ := check(t, srv, "gs://bkt/ds/", &Options{Endpoint: u.Host, Emulator: true}); scope != "gs://bkt/ds/ at "+u.Host {
		t.Errorf("Scope = %q", scope)
	}
}

// TestOpenWithAzure: on the endpoint the Options give, the account its first
// path segment, every request carries the SAS, which neither the scope nor
// the snapshot holds.
func TestOpenWithAzure(t *testing.T) {
	isolate(t)
	st := &store{}
	srv := serve(t, st)
	srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path, ok := strings.CutPrefix(r.URL.Path, "/acct/")
		if !ok || r.URL.Query().Get("sig") != secret {
			http.Error(w, "unauthorized", http.StatusForbidden)
			return
		}
		r.URL.Path = "/" + path
		st.ServeHTTP(w, r)
	})
	scope, _ := check(t, srv, "az://acct/bkt/ds", &Options{Endpoint: srv.URL, SAS: "?sv=2026-06-06&sp=rl&sig=" + secret})
	if want := "az://acct/bkt/ds/ at " + srv.URL; scope != want {
		t.Errorf("Scope = %q, want %q", scope, want)
	}
}

// TestOpenWithAnonymous: no request of an anonymous Store carries a
// credential, given in the Options or in the environment, or waits for one
// to be found, and its scope is a signed Store's: a snapshot recorded
// under that scope restores.
func TestOpenWithAnonymous(t *testing.T) {
	missing := t.TempDir() + "/none.json"
	for _, tc := range []struct {
		name, location, path string
		env                  map[string]string
		o                    Options
	}{
		{"s3 environment", "s3://bkt/ds", "", map[string]string{"AWS_ACCESS_KEY_ID": "AKIDTEST", "AWS_SECRET_ACCESS_KEY": secret, "AWS_SESSION_TOKEN": secret}, Options{Region: "eu-west-3"}},
		{"gs file", "gs://bkt/ds", "/storage/v1/", nil, Options{CredentialsFile: missing}},
		{"gs environment", "gs://bkt/ds", "/storage/v1/", map[string]string{"GOOGLE_APPLICATION_CREDENTIALS": missing}, Options{}},
		{"az SAS", "az://acct/bkt/ds", "", nil, Options{SAS: "%zz&sig=" + secret}},
		{"az environment", "az://acct/bkt/ds", "", map[string]string{"AZURE_TENANT_ID": "t", "AZURE_CLIENT_ID": "c", "AZURE_CLIENT_SECRET": secret}, Options{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			st := &store{}
			srv := serve(t, st)
			srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "" || r.Header.Get("X-Amz-Security-Token") != "" || strings.Contains(r.URL.RawQuery, "sig=") {
					t.Errorf("%s %s carries a credential", r.Method, r.URL.Path)
				}
				r.URL.Path = strings.TrimPrefix(r.URL.Path, "/acct")
				st.ServeHTTP(w, r)
			})
			tc.o.Anonymous, tc.o.Endpoint = true, srv.URL+tc.path
			scope, _ := check(t, srv, tc.location, &tc.o)
			want := tc.location + "/ at " + tc.o.Endpoint
			if scope != want {
				t.Errorf("Scope = %q, want %q", scope, want)
			}
			s, err := OpenWith(t.Context(), tc.location, tc.o)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			signed := `{"version":1,"scope":"` + want + `","objects":{}}`
			if _, err := objfile.Restore(s, s.Scope(), []byte(signed)); err != nil {
				t.Errorf("restoring a signed Store's snapshot: %v", err)
			}
		})
	}
}

// TestOpenWithAnonymousRefused: a private bucket read anonymously fails
// with the store's status, and the refusal is asked for once: no retry, no
// second try with credentials.
func TestOpenWithAnonymousRefused(t *testing.T) {
	for _, tc := range []struct {
		name, location, path string
		status               int
	}{
		{"s3", "s3://bkt/ds", "", http.StatusForbidden},
		{"gs", "gs://bkt/ds", "/storage/v1/", http.StatusUnauthorized},
		{"az", "az://acct/bkt/ds", "", http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			t.Setenv("AWS_ACCESS_KEY_ID", "AKIDTEST")
			t.Setenv("AWS_SECRET_ACCESS_KEY", secret)
			var asked atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				asked.Add(1)
				if r.Header.Get("Authorization") != "" {
					t.Errorf("%s %s carries a credential", r.Method, r.URL.Path)
				}
				http.Error(w, "", tc.status)
			}))
			t.Cleanup(srv.Close)
			s, err := OpenWith(t.Context(), tc.location, Options{Anonymous: true, Region: "eu-west-3", Endpoint: srv.URL + tc.path})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			_, err = objfile.Pin(s, s.Scope()).Open(t.Context(), "obj")
			// The Azure SDK's error has the status as a field.
			var status interface{ HTTPStatusCode() int }
			var az *azcore.ResponseError
			if got := errors.As(err, &status) && status.HTTPStatusCode() == tc.status || errors.As(err, &az) && az.StatusCode == tc.status; !got {
				t.Fatalf("opening an object: %v, want the store's %d", err, tc.status)
			}
			if n := asked.Load(); n != 1 {
				t.Errorf("the store was asked %d times, want 1", n)
			}
		})
	}
}

// TestOpenWithAzureFake: a dataset in the Azure fake (a manifest and a
// part) reads through OpenWith on the fake's endpoint, under the dataset's
// prefix.
func TestOpenWithAzureFake(t *testing.T) {
	isolate(t)
	f := azfake.New("acct", "ctr")
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	f.Put("ds/manifest.json", []byte(`{"parts":["part-00000.parquet"]}`))
	part := f.Put("ds/part-00000.parquet", data)
	ctx := context.Background()
	s, err := OpenWith(ctx, "az://acct/ctr/ds", Options{Endpoint: srv.URL + "/", SAS: "sv=2026-06-06&sp=rl&sig=" + secret})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	o := objfile.Pin(objfile.Limit(s, 4), s.Scope())
	m, _, err := o.ReadObject(ctx, "manifest.json", 1<<10)
	if err != nil || string(m) != `{"parts":["part-00000.parquet"]}` {
		t.Fatalf("manifest %q: %v", m, err)
	}
	obj, err := o.OpenSized(ctx, "part-00000.parquet", int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	defer obj.Close()
	got := make([]byte, 1000)
	if _, err := obj.ReadAt(got, 4000); err != nil || !bytes.Equal(got, data[4000:5000]) {
		t.Fatalf("ReadAt: %v", err)
	}
	if obj.Identity() != part.ETag {
		t.Errorf("identity %q, the fake's ETag %q", obj.Identity(), part.ETag)
	}
}

// azureRedirect serves an account "acct" that answers every request with
// status, its Location the same request, SAS included, on a second server:
// an azfake container "ctr" holding ds/obj, which would serve it. It
// returns the account's endpoint and the requests the second server
// received.
func azureRedirect(t *testing.T, status int) (string, *atomic.Int32) {
	t.Helper()
	var reached atomic.Int32
	f := azfake.New("acct", "ctr")
	f.Put("ds/obj", data)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached.Add(1)
		f.ServeHTTP(w, r)
	}))
	t.Cleanup(target.Close)
	account := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+r.URL.RequestURI(), status)
	}))
	t.Cleanup(account.Close)
	return account.URL + "/", &reached
}

// refusedRedirect fails t unless err is the redirect's answer, carrying its
// status, and quotes no signature, which the answer's body echoes.
func refusedRedirect(t *testing.T, what string, err error, status int) {
	t.Helper()
	var re *azcore.ResponseError
	if !errors.As(err, &re) || re.StatusCode != status {
		t.Errorf("%s: error %v; want the answer, status %d", what, err, status)
	}
	if err != nil && strings.Contains(fmt.Sprintf("%+v", err), secret) {
		t.Errorf("%s: the error quotes the signature: %v", what, err)
	}
}

// TestOpenWithAzureRefusesRedirect: a redirect from the account's endpoint
// is the answer, not followed: a metadata request, a whole read and a
// ranged read fail with its status, and the host it names receives no
// request, so no SAS.
func TestOpenWithAzureRefusesRedirect(t *testing.T) {
	isolate(t)
	signed := Options{SAS: "sv=2026-06-06&sp=rl&sig=" + secret}
	for _, tc := range []struct {
		status int
		o      Options
	}{
		{http.StatusTemporaryRedirect, signed},
		{http.StatusFound, signed},
		{http.StatusTemporaryRedirect, Options{Anonymous: true}},
	} {
		t.Run(fmt.Sprintf("%d/anonymous=%t", tc.status, tc.o.Anonymous), func(t *testing.T) {
			status := tc.status
			endpoint, reached := azureRedirect(t, status)
			ctx := context.Background()
			tc.o.Endpoint = endpoint
			s, err := OpenWith(ctx, "az://acct/ctr/ds", tc.o)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			_, err = s.Open(ctx, "obj")
			refusedRedirect(t, "Open", err, status)
			_, _, err = s.ReadObject(ctx, "obj", 1<<20)
			refusedRedirect(t, "ReadObject", err, status)
			obj, err := s.OpenSized(ctx, "obj", int64(len(data)))
			if err == nil {
				_, err = obj.ReadAt(make([]byte, 1000), 100)
				obj.Close()
			}
			refusedRedirect(t, "ReadAt", err, status)
			if n := reached.Load(); n != 0 {
				t.Errorf("the redirect's target received %d requests", n)
			}
		})
	}
}

func TestOpenRefusesLocation(t *testing.T) {
	for _, bad := range []string{"s3://bkt/ds?x=1", "file:///tmp/ds", "az://acct"} {
		if s, err := Open(context.Background(), bad); err == nil {
			s.Close()
			t.Errorf("Open(%q) succeeded", bad)
		}
	}
}

// TestOpenRefusesCredentialEndpoint: an endpoint the environment sets or the
// Options give with user information, a query or a fragment is refused, as
// is a SAS that is not a query string, and neither is quoted in the error.
func TestOpenRefusesCredentialEndpoint(t *testing.T) {
	isolate(t)
	t.Setenv("AWS_REGION", "us-east-1")
	for _, c := range []struct{ env, location, endpoint string }{
		{"AWS_ENDPOINT_URL_S3", "s3://bkt/ds", "https://user:" + secret + "@s3.example.com"},
		{"AWS_ENDPOINT_URL_S3", "s3://bkt/ds", "https://s3.example.com/?token=" + secret},
		{"STORAGE_EMULATOR_HOST", "gs://bkt/ds", "http://user:" + secret + "@localhost:9000"},
		{"STORAGE_EMULATOR_HOST", "gs://bkt/ds", "localhost:9000/?key=" + secret},
		{"AWS_ENDPOINT_URL", "s3://bkt/ds", "https://s3.example.com/#"},
		{"AWS_ENDPOINT_URL_S3", "s3://bkt/ds", "https://s3.example.com/#"},
		{"STORAGE_EMULATOR_HOST", "gs://bkt/ds", "localhost:9000/#"},
		{"AWS_ENDPOINT_URL_S3", "s3://bkt/ds", "https://127.0.0.1/%3Fsig=" + secret + "%0A"},
		{"AWS_ENDPOINT_URL_S3", "s3://bkt/ds", "https://127.0.0.1/%253Fsig=" + secret + "%25"},
	} {
		t.Setenv(c.env, c.endpoint)
		s, err := Open(context.Background(), c.location)
		if err == nil {
			s.Close()
			t.Errorf("%s=%s: Open succeeded, scope %q", c.env, c.endpoint, s.Scope())
		} else if strings.Contains(err.Error(), secret) {
			t.Errorf("%s: the error quotes the credential: %v", c.env, err)
		}
		t.Setenv(c.env, "")
	}
	for _, c := range []struct{ location, endpoint, sas string }{
		{"s3://bkt/ds", "https://user:" + secret + "@s3.example.com", ""},
		{"gs://bkt/ds", "https://storage.example.com/storage/v1/?key=" + secret, ""},
		{"az://acct/ctr", "https://user:" + secret + "@blob.example.com", ""},
		{"az://acct/ctr", "https://blob.example.com/?sig=" + secret, ""},
		{"az://acct/ctr", "https://blob.example.com/#" + secret, ""},
		{"az://acct/ctr", "https://blob.example.com", "sig=%zz" + secret},
	} {
		s, err := OpenWith(context.Background(), c.location, Options{Endpoint: c.endpoint, SAS: c.sas})
		if err == nil {
			s.Close()
			t.Errorf("Options{Endpoint: %s}: OpenWith succeeded, scope %q", c.endpoint, s.Scope())
		} else if strings.Contains(err.Error(), secret) {
			t.Errorf("%s: the error quotes the credential: %v", c.location, err)
		}
	}
}

// TestOpenGCSCredentialsOutliveContext: the GCS credentials fetch each token
// with the context of the request that needs it, not the one the Store was
// opened with. With user credentials (application-default login), a Store
// opened with a context then cancelled still refreshes its token and reads;
// cancelling a read during its token exchange cancels the exchange.
//
// Every token is expired when it arrives, so every request exchanges the
// refresh token in the request, with the request's context. A token that
// aged by the clock instead (one second, then a sleep) was refreshed in the
// background close to expiry, with a context of the library's own: a
// background refresh that finished late left the blocked read a valid
// token and the blocked exchange a background one, which no cancel
// reaches.
func TestOpenGCSCredentialsOutliveContext(t *testing.T) {
	isolate(t)
	st := &store{}
	srv := serve(t, st)
	var authorized atomic.Int32 // requests that carried the token
	srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		authorized.Add(1)
		st.ServeHTTP(w, r)
	})

	// User credentials exchange their refresh token at Google's fixed token
	// endpoint, over http.DefaultTransport; the test's transport dials that
	// endpoint's address to tokens.
	var exchanges atomic.Int32
	var block atomic.Bool
	arrived, cancelled := make(chan struct{}, 1), make(chan struct{}, 1)
	tokens := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm() // the server sees the client go only after the body is read
		if r.URL.Path != "/token" || r.Form.Get("refresh_token") != "refresh" {
			http.Error(w, "bad token request", http.StatusBadRequest)
			return
		}
		exchanges.Add(1)
		if block.Load() {
			arrived <- struct{}{}
			<-r.Context().Done()
			cancelled <- struct{}{}
			// No answer: an empty 200 written once the client has gone can
			// still reach it (the transport takes an answer that races its
			// cancel), and the library reads it as a token response that
			// does not parse.
			panic(http.ErrAbortHandler)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"tok","token_type":"Bearer","expires_in":-1}`))
	}))
	t.Cleanup(tokens.Close)
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = nil // a proxy from the environment would carry the token request past the dialer below
	tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr == "oauth2.googleapis.com:443" {
			addr = tokens.Listener.Addr().String()
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	defer func(d http.RoundTripper) { http.DefaultTransport = d }(http.DefaultTransport)
	http.DefaultTransport = tr

	file := t.TempDir() + "/adc.json"
	if err := os.WriteFile(file, []byte(`{"type":"authorized_user","client_id":"c","client_secret":"s","refresh_token":"refresh"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", file)
	openCtx, cancelOpen := context.WithCancel(context.Background())
	s, err := OpenWith(openCtx, "gs://bkt/ds", Options{Endpoint: srv.URL + "/storage/v1/"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	cancelOpen()

	f, err := s.Open(context.Background(), "obj")
	if err != nil {
		t.Fatalf("Open after the opening context ended: %v", err)
	}
	got := make([]byte, 1000)
	if _, err := f.ReadAt(got, 100); err != nil || !bytes.Equal(got, data[100:1100]) {
		t.Fatalf("ReadAt after the opening context ended: %v", err)
	}
	if n, m := exchanges.Load(), authorized.Load(); n < 2 || n != m {
		t.Fatalf("%d token exchanges for %d requests, want one for each, at least two", n, m)
	}

	block.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := s.Open(ctx, "obj"); done <- err }()
	select {
	case <-arrived:
	case <-time.After(10 * time.Second):
		t.Fatal("no token exchange")
	}
	cancel()
	select {
	case <-cancelled:
	case <-time.After(10 * time.Second):
		tokens.CloseClientConnections() // so the cleanup does not wait on the handler
		t.Fatal("cancelling the request did not cancel its token exchange")
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Errorf("Open = %v, want context.Canceled", err)
	}
}

// TestPoolKeepsBurst: after a burst of 16 concurrent ranged requests (a
// default batch's), a second burst finds its connections open.
func TestPoolKeepsBurst(t *testing.T) {
	isolate(t)
	st := &store{barrier: 16, arrived: make(chan struct{})}
	srv := serve(t, st)
	t.Setenv("AWS_ENDPOINT_URL_S3", srv.URL)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDTEST")
	t.Setenv("AWS_SECRET_ACCESS_KEY", secret)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	s, err := Open(ctx, "s3://bkt/ds")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	o, err := objfile.Batch(s, objfile.BatchPolicy{DisableGapBridging: true})
	if err != nil {
		t.Fatal(err)
	}
	f, err := o.Open(ctx, "obj")
	if err != nil {
		t.Fatal(err)
	}
	burst := func() {
		var rs []objfile.Range
		for i := range 16 {
			rs = append(rs, objfile.Range{Off: int64(i) * 500, Buf: make([]byte, 10)})
		}
		if err := objfile.ReadRanges(ctx, f, rs); err != nil {
			t.Fatal(err)
		}
	}
	burst() // all 16 in flight at once (the barrier)
	before := srv.conns.Load()
	if before < 16 {
		t.Fatalf("%d connections for 16 requests in flight", before)
	}
	burst()
	if n := srv.conns.Load() - before; n != 0 {
		t.Fatalf("the second burst opened %d new connections, want 0", n)
	}
}

func TestSizeTransport(t *testing.T) {
	tr := &http.Transport{MaxIdleConns: 10, MaxIdleConnsPerHost: 2, MaxConnsPerHost: 8}
	sizeTransport(tr, 64)
	if tr.MaxIdleConns != 64 || tr.MaxIdleConnsPerHost != 64 || tr.MaxConnsPerHost != 8 {
		t.Fatalf("sized %d idle, %d idle per host, %d per host; want 64, 64 and the active ceiling 8 kept",
			tr.MaxIdleConns, tr.MaxIdleConnsPerHost, tr.MaxConnsPerHost)
	}
	tr = &http.Transport{MaxIdleConnsPerHost: 100}
	sizeTransport(tr, 64)
	if tr.MaxIdleConns != 0 || tr.MaxIdleConnsPerHost != 100 {
		t.Fatalf("a larger pool or an unlimited one was lowered: %d, %d", tr.MaxIdleConns, tr.MaxIdleConnsPerHost)
	}
}

// TestObservingOwnership: Close forgets exactly the owned client's
// registration before releasing it, including when the client's close fails.
func TestObservingOwnership(t *testing.T) {
	for _, closeErr := range []error{nil, errors.New("close failed")} {
		client, other := &http.Client{}, &http.Client{}
		ranged.SetObserving(other, true)
		t.Cleanup(func() { ranged.SetObserving(client, false); ranged.SetObserving(other, false) })
		s := &Store{close: func() error {
			if ranged.Observing(client) {
				t.Error("client still registered during close")
			}
			return closeErr
		}}
		s.observing(client)
		if !ranged.Observing(client) {
			t.Fatal("owned client not registered")
		}
		if err := s.Close(); !errors.Is(err, closeErr) {
			t.Fatalf("Close = %v, want %v", err, closeErr)
		}
		if ranged.Observing(client) || !ranged.Observing(other) {
			t.Fatal("Close forgot the wrong clients")
		}
	}
}
