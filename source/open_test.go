// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"runtime/debug"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
	_ "github.com/varveio/swath/source/s3"
)

// TestOpenRegistered: an s3:// address opens through the s3 package this
// test links, with source.Options reaching it.
func TestOpenRegistered(t *testing.T) {
	s3test.NoCredentials(t)
	endpoint := s3test.Bucket(t, []string{"a.txt"})
	ctx := context.Background()

	src, err := source.Open(ctx, "s3://"+s3test.Name+"/", source.Options{Endpoint: endpoint, Anonymous: true, S3: source.S3Options{PathStyle: true, Region: "us-east-1"}})
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	page, err := src.Page(ctx, listing.PageRequest{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Entries) != 1 || string(page.Entries[0].Key) != "a.txt" {
		t.Errorf("entries %v, want a.txt", page.Entries)
	}
}

// TestOpenS3Compat: S3Compat reaches the s3 package as its Compat. A
// bucket on the R2 fake, behind a host name that does not say R2, pages
// in byte order and walks every key once only when S3Compat says r2:
// without it the page is R2's order, which the page check refuses. A
// value that names no store is ErrInvalidRequest.
func TestOpenS3Compat(t *testing.T) {
	s3test.NoCredentials(t)
	keys := []string{"a.jpg", "a.jpg.orig", "d/", "d/0", "e\u0301", "f"}
	endpoint := s3test.Serve(t, s3test.NewR2(keys))
	ctx := context.Background()
	opts := source.Options{Endpoint: endpoint, Anonymous: true, S3: source.S3Options{PathStyle: true, Region: "auto"}}

	plain, err := source.Open(ctx, "s3://"+s3test.Name, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	if _, err := plain.Page(ctx, listing.PageRequest{Limit: 10}); !errors.Is(err, listing.ErrInvalidPage) {
		t.Fatalf("a page of R2 opened without S3.Compat: %v, want ErrInvalidPage (the fixture is not in byte order)", err)
	}

	opts.S3.Compat = "r2"
	src, err := source.Open(ctx, "s3://"+s3test.Name, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	page, err := src.Page(ctx, listing.PageRequest{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range page.Entries {
		got = append(got, string(e.Key))
	}
	if want := []string{"a.jpg", "a.jpg.orig", "d/", "e\u0301", "f"}; !slices.Equal(got, want) || page.Next != "" {
		t.Fatalf("page %q (next %q), want %q", got, page.Next, want)
	}
	got = nil
	if _, err := src.Walk(ctx, listing.WalkRequest{Workers: 1}, func(b listing.WalkBatch) error {
		for _, e := range b.Entries {
			got = append(got, string(e.Key))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if slices.Sort(got); !slices.Equal(got, keys) {
		t.Fatalf("walk %q, want %q", got, keys)
	}

	opts.S3.Compat = "r3"
	if _, err := source.Open(ctx, "s3://"+s3test.Name, opts); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Fatalf("S3Compat r3: %v, want ErrInvalidRequest", err)
	}
}

// TestOpenUnlinked: a known scheme whose package the program does not
// import is ErrUnsupported, naming what is linked and the import to add.
func TestOpenUnlinked(t *testing.T) {
	for _, tc := range []struct{ address, pkg string }{{"gs://bkt", "gcs"}, {"vercel://store_AbC123", "vercel"}, {"hdfs://analytics", "hdfs"}} {
		_, err := source.Open(context.Background(), tc.address, source.Options{})
		if !errors.Is(err, listing.ErrUnsupported) {
			t.Fatalf("%s: err %v, want ErrUnsupported", tc.address, err)
		}
		scheme, _, _ := strings.Cut(tc.address, "//")
		if _, err := source.DecodeOptions(strings.TrimSuffix(scheme, ":"), nil); !errors.Is(err, listing.ErrUnsupported) {
			t.Errorf("%s: DecodeOptions %v, want ErrUnsupported", tc.address, err)
		}
		if _, err := source.DecodeOptionValues(strings.TrimSuffix(scheme, ":"), nil); !errors.Is(err, listing.ErrUnsupported) {
			t.Errorf("%s: DecodeOptionValues %v, want ErrUnsupported", tc.address, err)
		}
		for _, want := range []string{scheme + "//", "compiled in: s3", `import _ "github.com/varveio/swath/source/` + tc.pkg + `"`} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("err %q does not say %q", err, want)
			}
		}
	}
}

// TestProtocolsLinked: only a protocol whose provider the program imports
// is described.
func TestProtocolsLinked(t *testing.T) {
	if got := source.Protocols(); len(got) != 1 || got[0].Name != "s3" {
		t.Errorf("Protocols %+v, want s3 alone", got)
	}
}

// TestOpenInvalid: an address of an unknown scheme, with a key prefix, an
// empty name, a query or fragment, or of the wrong shape is
// ErrInvalidRequest, whether or not its provider is linked.
func TestOpenInvalid(t *testing.T) {
	for _, address := range []string{
		"ftp://bkt",
		"bkt",
		"s3://bkt/logs/",
		"gs://bkt/a",
		"az://account",
		"az://account/container/logs",
		"gs://",
		"s3:///",
		"az:///container",
		"az://account/",
		"gs://bkt?userProject=p",
		"s3://bkt#frag",
		"vercel://",
		"vercel://store_AbC123/uploads",
	} {
		if _, err := source.Open(context.Background(), address, source.Options{}); !errors.Is(err, listing.ErrInvalidRequest) {
			t.Errorf("%s: err %v, want ErrInvalidRequest", address, err)
		}
	}
}

func TestDescribeS3(t *testing.T) {
	s3test.NoCredentials(t)
	fake := s3test.Handler(s3test.Backend(t, nil))
	for _, tc := range []struct {
		name               string
		status             int
		region, wantRegion string
		wantErr            error
	}{
		{"region", http.StatusOK, "EU-WEST-2", "eu-west-2", nil},
		{"no region", http.StatusOK, "", "", nil},
		{"redirect", http.StatusMovedPermanently, "EU-WEST-2", "eu-west-2", nil},
		{"temporary redirect", http.StatusTemporaryRedirect, "EU-WEST-2", "eu-west-2", nil},
		{"permanent redirect", http.StatusPermanentRedirect, "EU-WEST-2", "eu-west-2", nil},
		{"unavailable", http.StatusServiceUnavailable, "", "", listing.ErrUnavailable},
		{"head unsupported", http.StatusMethodNotAllowed, "", "", nil},
		{"missing bucket", http.StatusNotFound, "", "", listing.ErrNotFound},
		{"denied", http.StatusForbidden, "EU-WEST-2", "", listing.ErrAuth},
		{"other failure", http.StatusBadRequest, "", "", listing.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			endpoint := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				if r.Method != http.MethodHead || r.URL.RequestURI() != "/"+s3test.Name {
					t.Errorf("request = %s %s, want HEAD /%s", r.Method, r.URL.RequestURI(), s3test.Name)
				}
				if tc.region != "" {
					w.Header().Set("X-Amz-Bucket-Region", tc.region)
				}
				switch tc.status {
				case http.StatusMovedPermanently, http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
					w.Header().Set("Location", "/redirect-target")
				}
				if tc.status != http.StatusOK && (tc.status != http.StatusServiceUnavailable || n == 1) {
					w.WriteHeader(tc.status)
					return
				}
				fake.ServeHTTP(w, r)
			}))
			src, err := source.Open(t.Context(), "s3://"+s3test.Name, source.Options{Endpoint: endpoint, Anonymous: true, S3: source.S3Options{PathStyle: true, Region: "us-east-1"}})
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()

			got, err := src.Describe(t.Context())
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("Describe error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr == nil && (got.Location != tc.wantRegion || got.LocationKind != "" ||
				len(got.ExtraLocations) != 0 || got.RequestURL == nil ||
				got.RequestURL.Scheme+"://"+got.RequestURL.Host != endpoint) {
				t.Errorf("Describe = %+v, want location %q at %s with no kind or extra locations", got, tc.wantRegion, endpoint)
			}
			if n := calls.Load(); n != 1 {
				t.Errorf("S3 requests = %d, want 1", n)
			}
		})
	}
}

// TestPlacementFailureDetailsWithoutAnswer: a placement failure that had no
// answer gives status 0 through wrapping, and keeps its class sentinel and
// its DNS flags; one joined after another failure gives its own details;
// any other error, an observer's, one with a look-alike method and one
// whose As answers for a saved placement failure included, gives false.
func TestPlacementFailureDetailsWithoutAnswer(t *testing.T) {
	expired, cancel := context.WithDeadline(context.Background(), time.Time{})
	defer cancel()
	timeout := objhttp.Timeout(expired, context.Background(), time.Second, expired.Err())
	dns := &net.DNSError{IsNotFound: true, Name: "bucket.example", Err: "no such host"}

	for _, tc := range []struct {
		name string
		err  error
		want source.PlacementFailure
		ok   bool
	}{
		{"timeout", objhttp.PlacementError(timeout, "GCS"), source.PlacementFailure{Class: source.FailureTimeout, Transient: true}, true},
		{"permanent DNS", objhttp.PlacementError(dns, "S3"), source.PlacementFailure{Class: source.FailureOther, Transient: true}, true},
		{"unknown class", objhttp.PlacementError(&objhttp.Failure{Status: 418, Class: "teapot", Cause: dns}, "S3"), source.PlacementFailure{Status: 418, Class: source.FailureOther}, true},
		{"observer attempt", objhttp.AttemptError(&objhttp.Failure{Status: 403, Class: objhttp.ClassAccessDenied, Cause: dns}, "S3"), source.PlacementFailure{}, false},
		{"other error", fmt.Errorf("%w: example", listing.ErrUnavailable), source.PlacementFailure{}, false},
		{"look-alike", lookalike{}, source.PlacementFailure{}, false},
		{"As answering for a saved failure", forwarder{objhttp.PlacementError(
			&objhttp.Failure{Status: 503, Transient: true, Cause: dns}, "GCS",
		)}, source.PlacementFailure{}, false},
		{"joined after an attempt", errors.Join(
			objhttp.AttemptError(&objhttp.Failure{Status: 403, Class: objhttp.ClassAccessDenied, Cause: dns}, "S3"),
			objhttp.PlacementError(&objhttp.Failure{Status: 503, Class: objhttp.ClassThrottle, Transient: true, Cause: dns}, "S3"),
		), source.PlacementFailure{Status: 503, Class: source.FailureThrottle, Transient: true}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wrapped := fmt.Errorf("caller: %w", tc.err)
			if got, ok := source.PlacementFailureDetails(wrapped); got != tc.want || ok != tc.ok {
				t.Errorf("PlacementFailureDetails(%v) = %+v, %t, want %+v, %t", wrapped, got, ok, tc.want, tc.ok)
			}
		})
	}

	err := fmt.Errorf("caller: %w", objhttp.PlacementError(dns, "S3"))
	var kept *net.DNSError
	if !errors.Is(err, listing.ErrUnavailable) || !errors.As(err, &kept) || !kept.IsNotFound || kept.Name != "" {
		t.Errorf("wrapped DNS placement failure %v lost its class or DNS flags: %#v", err, kept)
	}
}

// TestPlacementFailureDetailsDeepChain: a long chain of plain wrappers,
// walked on a small goroutine stack, gives false when it ends in another
// error and the details when it ends in a placement failure, the leftmost
// of a join.
func TestPlacementFailureDetailsDeepChain(t *testing.T) {
	defer debug.SetMaxStack(debug.SetMaxStack(1 << 20))
	placement := objhttp.PlacementError(&objhttp.Failure{Status: 503, Class: objhttp.ClassThrottle, Transient: true}, "S3")

	for _, tc := range []struct {
		name string
		end  error
		want source.PlacementFailure
		ok   bool
	}{
		{"other error", listing.ErrUnavailable, source.PlacementFailure{}, false},
		{"placement failure", placement, source.PlacementFailure{Status: 503, Class: source.FailureThrottle, Transient: true}, true},
		{"first of two joined", errors.Join(plainWrapper{placement}, objhttp.PlacementError(&objhttp.Failure{Status: 403}, "S3")),
			source.PlacementFailure{Status: 503, Class: source.FailureThrottle, Transient: true}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.end
			for range 30_000 {
				err = plainWrapper{err}
			}
			if got, ok := source.PlacementFailureDetails(err); got != tc.want || ok != tc.ok {
				t.Errorf("PlacementFailureDetails = %+v, %t, want %+v, %t", got, ok, tc.want, tc.ok)
			}
		})
	}
}

// TestFailureClasses: each class objhttp labels a failure with is a
// FailureClass of the same name.
func TestFailureClasses(t *testing.T) {
	for _, class := range []objhttp.Class{
		objhttp.ClassAuth, objhttp.ClassAccessDenied, objhttp.ClassThrottle, objhttp.ClassTimeout, objhttp.ClassParse,
		objhttp.ClassUnsupported, objhttp.ClassNotFound, objhttp.ClassRegionRedirect, objhttp.ClassOther,
	} {
		got, ok := source.PlacementFailureDetails(objhttp.PlacementError(&objhttp.Failure{Status: 400, Class: class}, "S3"))
		if !ok || string(got.Class) != string(class) {
			t.Errorf("class %q gives %+v, %t", class, got, ok)
		}
	}
}

// lookalike is an unrelated error with a method that reports placement
// details.
type lookalike struct{}

func (lookalike) Error() string { return "look-alike" }

func (lookalike) PlacementFailure() (int, string, bool, bool) {
	return 403, string(source.FailureAccessDenied), false, true
}

// forwarder is an unrelated error, wrapping nothing, whose As answers for
// a saved error.
type forwarder struct{ saved error }

func (forwarder) Error() string { return "forwarder" }

func (f forwarder) As(target any) bool { return errors.As(f.saved, target) }

// plainWrapper wraps one error and has no other method.
type plainWrapper struct{ err error }

func (plainWrapper) Error() string   { return "wrapper" }
func (w plainWrapper) Unwrap() error { return w.err }
