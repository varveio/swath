// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package plains3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// serve is a client of a store that answers with h.
func serve(t *testing.T, o Options, h http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	o.Endpoint, o.Region, o.Credentials = srv.URL, "us-east-1", credentials.NewStaticCredentialsProvider("AKIDTEST", "secret", "")
	c, err := New(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// page is a ListObjectsV2 answer; a key is written as given.
func page(encoded bool, token string, keys ...string) string {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>bkt</Name>`)
	if encoded {
		b.WriteString("<EncodingType>url</EncodingType>")
	}
	fmt.Fprintf(&b, "<IsTruncated>%t</IsTruncated>", token != "")
	if token != "" {
		fmt.Fprintf(&b, "<NextContinuationToken>%s</NextContinuationToken>", token)
	}
	for i, k := range keys {
		fmt.Fprintf(&b, `<Contents><Key>%s</Key><Size>%d</Size><ETag>"e%d"</ETag><StorageClass>STANDARD</StorageClass><LastModified>2026-12-30T00:00:0%d.000Z</LastModified></Contents>`, k, i+1, i, i)
	}
	return b.String() + "</ListBucketResult>"
}

// A walk follows the continuation tokens, asks for URL-encoded keys and
// decodes them with form semantics, as the AWS SDKs do: '+' is a space, %2B
// a '+', %01 a control character. It keeps the store's order.
func TestWalk(t *testing.T) {
	var asked []string
	c := serve(t, Options{}, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		asked = append(asked, strings.Join([]string{r.URL.Path, q.Get("list-type"), q.Get("prefix"), q.Get("start-after"), q.Get("max-keys"), q.Get("encoding-type"), q.Get("continuation-token")}, "|"))
		if q.Get("continuation-token") == "" {
			fmt.Fprint(w, page(true, "t1", "p/%01ctl", "p/a+b", "p/a%2Bb"))
			return
		}
		fmt.Fprint(w, page(true, "", "p/%C3%A9", "p/b"))
	})
	var pages []Page
	err := Walk{Client: c, Bucket: "bkt", Prefix: "p/", StartAfter: "p/", MaxKeys: 3}.Each(context.Background(), func(p Page) error {
		pages = append(pages, p)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, p := range pages {
		for _, e := range p.Entries {
			keys = append(keys, e.Key)
		}
	}
	// "p/é" before "p/b" is this store's order, not byte order: a walk
	// reports, it does not sort.
	if want := []string{"p/\x01ctl", "p/a b", "p/a+b", "p/é", "p/b"}; !slices.Equal(keys, want) {
		t.Errorf("keys %q, want %q", keys, want)
	}
	if want := []string{"/bkt|2|p/|p/|3|url|", "/bkt|2|p/|p/|3|url|t1"}; !slices.Equal(asked, want) {
		t.Errorf("requests %q, want %q", asked, want)
	}
	if len(pages) != 2 || pages[0].Last || !pages[1].Last || pages[0].Raw {
		t.Fatalf("pages %+v: want two URL-encoded pages, the second the last", pages)
	}
	e := pages[0].Entries[1]
	if e.Size != 2 || e.ETag != "e1" || e.Class != "STANDARD" || e.Modified.Second() != 1 {
		t.Errorf("entry %+v: want size 2, ETag e1 without quotes, STANDARD, second 1", e)
	}
	if c.Sent() != 2 {
		t.Errorf("%d requests counted, want 2", c.Sent())
	}
}

// A store that does not encode although asked to has its keys taken as
// they are.
func TestWalkRaw(t *testing.T) {
	c := serve(t, Options{}, func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, page(false, "", "p/a+b", "p/a%2Bb")) })
	var raw bool
	var keys []string
	err := Walk{Client: c, Bucket: "bkt"}.Each(context.Background(), func(p Page) error {
		raw = p.Raw
		for _, e := range p.Entries {
			keys = append(keys, e.Key)
		}
		return nil
	})
	if err != nil || !raw || !slices.Equal(keys, []string{"p/a+b", "p/a%2Bb"}) {
		t.Fatalf("raw %t, keys %q, err %v: want the two keys as written, marked raw", raw, keys, err)
	}
}

// A truncated page whose continuation token is empty, or one already
// followed (the one the request carried, or an earlier one), ends the walk
// with an error instead of a loop or a silent stop.
func TestWalkRefusesBadTokens(t *testing.T) {
	for name, tc := range map[string]struct {
		next map[string]string // the token each request's token is answered with
		want int               // the page that returns the bad token
	}{
		"empty":    {map[string]string{"": "t1", "t1": ""}, 2},
		"repeated": {map[string]string{"": "t1", "t1": "t1"}, 2},
		"cycle":    {map[string]string{"": "t1", "t1": "t2", "t2": "t1"}, 3},
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			c := serve(t, Options{}, func(w http.ResponseWriter, r *http.Request) {
				calls++
				// The store ends its listing on the fifth page, so a walk that
				// follows a bad token stops instead of looping, and fails below.
				fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>bkt</Name><IsTruncated>%t</IsTruncated><NextContinuationToken>%s</NextContinuationToken><Contents><Key>p/%d</Key><Size>0</Size></Contents></ListBucketResult>`,
					calls < 5, tc.next[r.URL.Query().Get("continuation-token")], calls)
			})
			entries, err := Walk{Client: c, Bucket: "bkt", MaxKeys: 1}.All(context.Background())
			if err == nil || calls != tc.want {
				t.Fatalf("err %v after %d requests and %d entries: want an error on page %d", err, calls, len(entries), tc.want)
			}
		})
	}
}

// An answer that does not say whether more follows is no listing: the SDK
// reads an empty body, or another document, as an empty one.
func TestWalkRefusesWhatIsNoListing(t *testing.T) {
	for _, body := range []string{"", "<OtherResult/>", `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>bkt</Name></ListBucketResult>`} {
		c := serve(t, Options{NoRetries: true}, func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, body) })
		pages := 0
		err := Walk{Client: c, Bucket: "bkt"}.Each(context.Background(), func(Page) error { pages++; return nil })
		if err == nil || !strings.Contains(err.Error(), "page 1 is no listing") || pages != 0 {
			t.Errorf("%q: err %v, %d pages; want it refused", body, err, pages)
		}
	}
}

// A redirect is not followed: a PUT that became a GET would report the
// success of the GET.
func TestPutFollowsNoRedirect(t *testing.T) {
	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusTemporaryRedirect} {
		var asked []string
		c := serve(t, Options{NoRetries: true}, func(w http.ResponseWriter, r *http.Request) {
			if asked = append(asked, r.Method+" "+r.URL.Path); r.URL.Path == "/bkt/k" {
				w.Header().Set("Location", "/other")
				w.WriteHeader(status)
				return
			}
			w.Header().Set("ETag", `"other"`)
		})
		etag, err := Writer{Client: c, Bucket: "bkt"}.Put(context.Background(), Object{Key: "k", Body: []byte("x")})
		if err == nil || !slices.Equal(asked, []string{"PUT /bkt/k"}) {
			t.Errorf("%d: ETag %q, err %v after %q; want an error after the PUT alone", status, etag, err, asked)
		}
	}
}

// The cap refuses the request after the last one allowed, and does not send it.
func TestRequestCap(t *testing.T) {
	served := 0
	c := serve(t, Options{MaxRequests: 2, NoRetries: true}, func(w http.ResponseWriter, r *http.Request) {
		served++
		fmt.Fprint(w, page(true, fmt.Sprintf("t%d", served), "k"))
	})
	entries, err := Walk{Client: c, Bucket: "bkt"}.All(context.Background())
	if !errors.Is(err, ErrRequestCap) || served != 2 || c.Sent() != 2 || len(entries) != 2 {
		t.Fatalf("err %v, %d served, %d counted, %d entries: want ErrRequestCap after two requests", err, served, c.Sent(), len(entries))
	}
}

// NoRetries makes a call one attempt; without it the SDK retries a 503.
func TestNoRetries(t *testing.T) {
	for _, tc := range []struct {
		noRetries bool
		want      int
	}{{true, 1}, {false, 2}} {
		served := 0
		c := serve(t, Options{NoRetries: tc.noRetries}, func(w http.ResponseWriter, r *http.Request) {
			if served++; served == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			fmt.Fprint(w, page(true, ""))
		})
		_, err := Walk{Client: c, Bucket: "bkt"}.All(context.Background())
		if served != tc.want || (err == nil) == tc.noRetries {
			t.Errorf("NoRetries %t: %d requests, err %v; want %d", tc.noRetries, served, err, tc.want)
		}
	}
}

// uploads records what a writer asks of a store, and answers it.
type uploads struct {
	mu       sync.Mutex
	asked    []string
	failPart bool
}

func (u *uploads) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	q := r.URL.Query()
	u.mu.Lock()
	defer u.mu.Unlock()
	op := r.Method + " " + r.URL.Path
	switch {
	case q.Has("uploads"):
		op += " create"
		fmt.Fprint(w, `<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>`)
	case q.Has("partNumber"):
		op += " part " + q.Get("partNumber") + " of " + q.Get("uploadId")
		w.Header().Set("ETag", `"p1"`)
		if u.failPart {
			w.WriteHeader(http.StatusInternalServerError)
		}
	case r.Method == http.MethodDelete:
		op += " abort " + q.Get("uploadId")
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPost:
		op += " complete " + q.Get("uploadId")
		fmt.Fprint(w, `<CompleteMultipartUploadResult><ETag>"abc-1"</ETag></CompleteMultipartUploadResult>`)
	default:
		w.Header().Set("ETag", `"abc"`)
	}
	u.asked = append(u.asked, fmt.Sprintf("%s [%d bytes, class %q, if-none-match %q, owner %q]", op, len(body),
		r.Header.Get("X-Amz-Storage-Class"), r.Header.Get("If-None-Match"), r.Header.Get("X-Amz-Expected-Bucket-Owner")))
}

// A writer names the class, the owner and the create-only condition on the
// requests that take them, and an upload is one part.
func TestPut(t *testing.T) {
	u := &uploads{}
	c := serve(t, Options{NoRetries: true}, u.ServeHTTP)
	w := Writer{Client: c, Bucket: "bkt", Owner: "123456789012", Class: types.StorageClassStandard, CreateOnly: true}
	for _, o := range []Object{{Key: "a/b", Body: []byte("xyz")}, {Key: "m", Body: []byte("four"), Multipart: true}} {
		etag, err := w.Put(context.Background(), o)
		if want := map[bool]string{false: "abc", true: "abc-1"}[o.Multipart]; err != nil || etag != want {
			t.Fatalf("%s: ETag %q, err %v; want %q", o.Key, etag, err, want)
		}
	}
	want := []string{
		`PUT /bkt/a/b [3 bytes, class "STANDARD", if-none-match "*", owner "123456789012"]`,
		`POST /bkt/m create [0 bytes, class "STANDARD", if-none-match "", owner "123456789012"]`,
		`PUT /bkt/m part 1 of u1 [4 bytes, class "", if-none-match "", owner "123456789012"]`,
	}
	if len(u.asked) != 4 || !slices.Equal(u.asked[:3], want) {
		t.Fatalf("requests\n%s\nwant\n%s\nand a completion", strings.Join(u.asked, "\n"), strings.Join(want, "\n"))
	}
	if got := u.asked[3]; !strings.HasPrefix(got, `POST /bkt/m complete u1 [`) || !strings.HasSuffix(got, `class "", if-none-match "*", owner "123456789012"]`) {
		t.Errorf("last request %s: want a create-only completion of u1", got)
	}

	// Without them, none is sent.
	u.asked = nil
	if _, err := (Writer{Client: c, Bucket: "bkt"}).Put(context.Background(), Object{Key: "k"}); err != nil {
		t.Fatal(err)
	}
	if want := []string{`PUT /bkt/k [0 bytes, class "", if-none-match "", owner ""]`}; !slices.Equal(u.asked, want) {
		t.Errorf("requests %q, want %q", u.asked, want)
	}
}

// An upload whose part fails is aborted, and the part's failure is the error.
func TestPutAbortsFailedUpload(t *testing.T) {
	u := &uploads{failPart: true}
	c := serve(t, Options{NoRetries: true}, u.ServeHTTP)
	_, err := Writer{Client: c, Bucket: "bkt"}.Put(context.Background(), Object{Key: "m", Body: []byte("x"), Multipart: true})
	if err == nil || len(u.asked) != 3 || !strings.HasPrefix(u.asked[2], "DELETE /bkt/m abort u1 ") {
		t.Fatalf("err %v, requests %q: want the part's failure and then an abort of u1", err, u.asked)
	}
}

// An upload that the cap ends is aborted past the cap, and the abort is
// counted. An abort that fails too is an error of its own, which tells of the
// upload and does not pass for the failure that began it.
func TestPutAbortsPastTheCap(t *testing.T) {
	for _, tc := range []struct {
		name  string
		abort bool // the store takes it
	}{{"aborted", true}, {"not aborted", false}} {
		t.Run(tc.name, func(t *testing.T) {
			u := &uploads{}
			c := serve(t, Options{NoRetries: true, MaxRequests: 2}, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete && !tc.abort {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
				u.ServeHTTP(w, r)
			})
			_, err := Writer{Client: c, Bucket: "bkt"}.Put(context.Background(), Object{Key: "m", Body: []byte("x"), Multipart: true})
			if len(u.asked) != 3 || !strings.HasPrefix(u.asked[2], "DELETE /bkt/m abort u1 ") || c.Sent() != 3 {
				t.Errorf("requests %q, %d counted; want an abort of u1 as the third", u.asked, c.Sent())
			}
			var left *UnabortedUpload
			if errors.As(err, &left) == tc.abort || errors.Is(err, ErrRequestCap) != tc.abort {
				t.Errorf("err %v: want the cap's, or else one of an upload left behind", err)
			}
			if !tc.abort && (left == nil || left.UploadID != "u1" || left.Key != "m" || !errors.Is(left.Err, ErrRequestCap) || left.Abort == nil) {
				t.Errorf("err %#v: want upload u1 of m, the cap and the abort's failure", left)
			}
		})
	}
}

// Requests refused at the cap are never in the count, however many race.
func TestCapCountsWhatIsSent(t *testing.T) {
	c := &counter{max: 1}
	if !c.take(false) || c.take(false) || c.n.Load() != 1 || !c.take(true) || c.n.Load() != 2 {
		t.Fatalf("%d counted: want one within the cap, one refused and one past it", c.n.Load())
	}
	c = &counter{max: 5}
	var taken atomic.Int64
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50_000 {
				if c.take(false) {
					taken.Add(1)
				}
			}
		})
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	for counting := true; counting; {
		select {
		case <-done:
			counting = false
		default:
		}
		if n := c.n.Load(); n > 5 {
			t.Fatalf("%d counted, over the cap of 5", n)
		}
	}
	if taken.Load() != 5 {
		t.Errorf("%d requests taken, want 5", taken.Load())
	}
}

// Fill without a worker is refused, as nothing would ever take an object.
func TestFillNeedsAWorker(t *testing.T) {
	objects := func(yield func(Object) bool) { yield(Object{Key: "a"}) }
	if err := Fill(context.Background(), objects, 0, func(context.Context, Object) error { return nil }); err == nil {
		t.Error("Fill with no workers wrote")
	}
}

// Fill stops at the first error: no object after it is begun.
func TestFillStopsAtFirstError(t *testing.T) {
	boom := errors.New("boom")
	var put []string
	err := Fill(context.Background(), func(yield func(Object) bool) {
		for _, k := range []string{"a", "b", "c", "d"} {
			if !yield(Object{Key: k}) {
				return
			}
		}
	}, 1, func(_ context.Context, o Object) error {
		if put = append(put, o.Key); o.Key == "b" {
			return boom
		}
		return nil
	})
	if !errors.Is(err, boom) || !slices.Equal(put, []string{"a", "b"}) {
		t.Fatalf("err %v after %q: want boom after a and b", err, put)
	}
}

// Whatever ended a fill, an upload that could not be aborted is told of: the
// caller's cancellation, or another object's failure, came first.
func TestFillTellsOfUploadsLeft(t *testing.T) {
	boom := errors.New("boom")
	for _, tc := range []struct {
		name  string
		abort bool  // the store takes it
		first error // what ended the fill; nil: the upload's own failure
	}{{"the upload", false, nil}, {"canceled", false, context.Canceled}, {"another failure", false, boom}, {"canceled and aborted", true, context.Canceled}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			begun := make(chan struct{}) // the part is with the store
			u := &uploads{}
			c := serve(t, Options{NoRetries: true}, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Query().Has("partNumber"):
					io.Copy(io.Discard, r.Body) // the server sees the client leave only then
					close(begun)
					if tc.first == nil {
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					<-r.Context().Done()
				case r.Method == http.MethodDelete && !tc.abort:
					w.WriteHeader(http.StatusServiceUnavailable)
				default:
					u.ServeHTTP(w, r)
				}
			})
			w := Writer{Client: c, Bucket: "bkt"}
			err := Fill(ctx, slices.Values([]Object{{Key: "m", Body: []byte("x"), Multipart: true}, {Key: "b"}}), 2, func(ctx context.Context, o Object) error {
				if o.Key == "m" {
					_, err := w.Put(ctx, o)
					return err
				}
				<-begun
				switch tc.first {
				case boom:
					return boom
				case context.Canceled:
					cancel()
				}
				return nil
			})
			var left *UnabortedUpload
			if err == nil || tc.first != nil && !errors.Is(err, tc.first) || errors.As(err, &left) == tc.abort {
				t.Fatalf("err %v: want %v, and an upload left: %t", err, tc.first, !tc.abort)
			}
			if !tc.abort && (left.Key != "m" || left.UploadID != "u1" || strings.Count(err.Error(), "upload u1 of") != 1) {
				t.Errorf("err %v: want it to name upload u1 of m, once", err)
			}
		})
	}
}

// The package's listing is what swath's is held to, so it links none of the
// module's code: a bug they shared would pass.
func TestIndependent(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", ".").Output()
	if err != nil {
		t.Fatal(err)
	}
	const self = "github.com/varveio/swath/internal/plains3"
	deps := strings.Fields(string(out))
	if !slices.Contains(deps, self) || !slices.Contains(deps, "github.com/aws/aws-sdk-go-v2/service/s3") {
		t.Fatalf("go list -deps does not see the package and its SDK: %d packages", len(deps))
	}
	for _, d := range deps {
		if strings.HasPrefix(d, "github.com/varveio/swath/") && d != self {
			t.Errorf("plains3 depends on %s", d)
		}
	}
}
