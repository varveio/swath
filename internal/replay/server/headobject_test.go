// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/internal/replay/latency"
	"github.com/varveio/swath/internal/replay/metrics"
	"github.com/varveio/swath/internal/replay/store"
	"github.com/varveio/swath/internal/replay/store/memstore"
)

// headStore holds a STANDARD object with every field, a GLACIER one, one
// whose fields are null, keys that only a prefix or a longer key would
// match, and a key with a space and non-ASCII bytes.
func headStore(t *testing.T) store.Store {
	t.Helper()
	size, glacierSize := int64(1234), int64(7)
	when := time.Date(2026, 11, 7, 9, 30, 15, 987_000_000, time.UTC)
	etag, standard, glacier := "0123abcd", "STANDARD", "GLACIER"
	st, err := memstore.New([]store.Object{
		{Key: []byte("logs/a"), Size: &size, LastModified: &when, ETag: &etag, StorageClass: &standard},
		{Key: []byte("logs/a/b"), Size: &glacierSize, LastModified: &when, ETag: &etag, StorageClass: &glacier},
		{Key: []byte("logs/null")},
		{Key: []byte("dir/é x")},
	}, memstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func head(t *testing.T, s *Server, target string) response {
	t.Helper()
	return do(t, "HEAD", fmt.Sprintf("http://127.0.0.1:%d%s", s.Port(), target))
}

// TestHeadObjectAnswersFromTheFixture: with HeadObject, a HEAD of a key
// the fixture holds is 200 with its size, quoted ETag, Last-Modified to
// the second, Accept-Ranges and a storage class other than STANDARD, and
// no body; a key it does not hold, a prefix of one included, is a bodiless
// 404; the key is the path after the bucket, percent-decoded; the bucket
// itself is HeadBucket's 200 and another bucket a 404. Each counts in
// head.requests and an object HEAD in request.latency{head_object}, and
// none in a listing shape.
func TestHeadObjectAnswersFromTheFixture(t *testing.T) {
	cfg := config(headStore(t))
	cfg.HeadObject = true
	s := start(t, cfg)
	for _, c := range []struct {
		target, length, etag, modified, class string
		status                                int
	}{
		{"/bucket/logs/a", "1234", `"0123abcd"`, "Sat, 07 Nov 2026 09:30:15 GMT", "", 200},
		{"/bucket/logs/a?versionId=x", "1234", `"0123abcd"`, "Sat, 07 Nov 2026 09:30:15 GMT", "", 200},
		{"/bucket/logs/a/b", "7", `"0123abcd"`, "Sat, 07 Nov 2026 09:30:15 GMT", "GLACIER", 200},
		{"/bucket/logs/null", "0", "", "Thu, 01 Jan 1970 00:00:00 GMT", "", 200},
		{"/bucket/dir/%C3%A9%20x", "0", "", "Thu, 01 Jan 1970 00:00:00 GMT", "", 200},
		{"/bucket/logs/", "", "", "", "", 404},
		{"/bucket/logs", "", "", "", "", 404},
		{"/bucket/logs/a/", "", "", "", "", 404},
		{"/bucket/missing", "", "", "", "", 404},
	} {
		r := head(t, s, c.target)
		if r.status != c.status || r.body != "" || r.header.Get("x-amz-request-id") != "S3LISTINGREPLAY" {
			t.Errorf("%s: %d %q %v", c.target, r.status, r.body, r.header)
			continue
		}
		if c.status != 200 {
			continue
		}
		if r.header.Get("Content-Length") != c.length || r.header.Get("ETag") != c.etag || r.header.Get("Last-Modified") != c.modified ||
			r.header.Get("Accept-Ranges") != "bytes" || r.header.Get("x-amz-storage-class") != c.class || r.header.Get("Content-Type") != "" {
			t.Errorf("%s: headers %v", c.target, r.header)
		}
	}
	for _, c := range []struct {
		target string
		status int
	}{{"/bucket", 200}, {"/bucket/", 200}, {"/bucket?list-type=2", 200}, {"/other", 404}, {"/other/logs/a", 404}} {
		if r := head(t, s, c.target); r.status != c.status || r.body != "" {
			t.Errorf("%s: %d %q", c.target, r.status, r.body)
		}
	}
	if count(s, metrics.HeadRequests, "object", "found") != 5 || count(s, metrics.HeadRequests, "object", "not_found") != 4 ||
		count(s, metrics.HeadRequests, "bucket", "found") != 3 || count(s, metrics.HeadRequests, "bucket", "not_found") != 2 ||
		count(s, metrics.RequestLatency, "head_object") != 9 || count(s, metrics.HTTPRequests) != 14 {
		t.Errorf("meters: %s", s.reg.AppendMeters(nil))
	}
	for _, shape := range latency.Shapes {
		if n := count(s, metrics.RequestLatency, shape.String()); n != 0 {
			t.Errorf("a HEAD counted as %s: %d", shape, n)
		}
	}
	// A listing is served as without HeadObject.
	if r := get(t, s, "/bucket/logs/a?list-type=2&prefix=logs/"); r.status != 200 || !strings.Contains(r.body, "<Key>logs/a/b</Key>") {
		t.Errorf("listing: %d %s", r.status, r.body)
	}
}

// TestHeadIsRefusedWithoutHeadObject: without HeadObject a HEAD is the
// 405 every method but GET gets, on an object and on the bucket, with no
// head_object or head.requests meter.
func TestHeadIsRefusedWithoutHeadObject(t *testing.T) {
	s := start(t, config(headStore(t)))
	for _, target := range []string{"/bucket/logs/a", "/bucket"} {
		if r := head(t, s, target); r.status != 405 || r.body != "" {
			t.Errorf("%s: %d %q", target, r.status, r.body)
		}
	}
	meters := string(s.reg.AppendMeters(nil))
	if strings.Contains(meters, "head_object") || strings.Contains(meters, metrics.HeadRequests.Name) {
		t.Errorf("HEAD meters without HeadObject: %s", meters)
	}
}

// TestHeadObjectTakesItsOwnDeadline: an object HEAD waits out the
// profile's head_object target, as a listing waits out its shape's, and
// records the wait in head.delay, never in the listing pages' delay stage.
func TestHeadObjectTakesItsOwnDeadline(t *testing.T) {
	cfg := config(headStore(t))
	cfg.HeadObject = true
	cfg.Latency, _ = latency.Parse("worker_page=5ms,head_object=120ms", 0, 1)
	s := start(t, cfg)
	began := time.Now()
	if r := head(t, s, "/bucket/logs/a"); r.status != 200 {
		t.Fatal(r.status)
	}
	if took := time.Since(began); took < 120*time.Millisecond {
		t.Errorf("took %v: want the 120ms head_object target", took)
	}
	if count(s, metrics.RequestStageLatency, "s3", "delay") != -1 || count(s, metrics.HeadDelay) != 1 || count(s, metrics.InjectOverrun, "head_object") != -1 {
		t.Errorf("meters: %s", s.reg.AppendMeters(nil))
	}
}

// headWith sends a HEAD with headers (name, value pairs).
func headWith(t *testing.T, s *Server, target string, headers ...string) response {
	t.Helper()
	req, _ := http.NewRequest("HEAD", fmt.Sprintf("http://127.0.0.1:%d%s", s.Port(), target), nil)
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return response{resp.StatusCode, resp.Header, ""}
}

// TestHeadObjectIgnoresRangesConditionsAndVersions: a HEAD's Range and
// conditional headers and its query (partNumber, versionId) are not read:
// an unsatisfiable range, a failing If-Match or If-None-Match and an
// absent part all answer the object's 200 as a plain HEAD does; an object
// whose fixture ETag is null answers without an ETag header.
func TestHeadObjectIgnoresRangesConditionsAndVersions(t *testing.T) {
	cfg := config(headStore(t))
	cfg.HeadObject = true
	s := start(t, cfg)
	plain := headWith(t, s, "/bucket/logs/a")
	for _, c := range []struct {
		target  string
		headers []string
	}{
		{"/bucket/logs/a", []string{"Range", "bytes=999999-"}},
		{"/bucket/logs/a", []string{"If-Match", `"nomatch"`}},
		{"/bucket/logs/a", []string{"If-None-Match", `"0123abcd"`}},
		{"/bucket/logs/a", []string{"If-Modified-Since", "Sun, 01 Jan 2040 00:00:00 GMT"}},
		{"/bucket/logs/a?partNumber=7", nil},
		{"/bucket/logs/a?versionId=nosuch", nil},
	} {
		r := headWith(t, s, c.target, c.headers...)
		if r.status != 200 || r.header.Get("Content-Length") != plain.header.Get("Content-Length") ||
			r.header.Get("ETag") != plain.header.Get("ETag") || r.header.Get("Content-Range") != "" {
			t.Errorf("%s %q: %d %v", c.target, c.headers, r.status, r.header)
		}
	}
	if r := headWith(t, s, "/bucket/logs/null"); r.status != 200 || len(r.header.Values("ETag")) != 0 {
		t.Errorf("null ETag: %d %v", r.status, r.header)
	}
}

// TestHeadRequestsCountsCompletedAnswers: a HEAD whose fixture read fails
// is a 500, counted by the http meters as a failed listing page is, and
// in no head.requests outcome.
func TestHeadRequestsCountsCompletedAnswers(t *testing.T) {
	cfg := config(&hookStore{Store: headStore(t), hook: func(context.Context) error { return errors.New("injected read failure") }})
	cfg.HeadObject = true
	cfg.Log = &syncWriter{w: io.Discard}
	s := start(t, cfg)
	if r := head(t, s, "/bucket/logs/a"); r.status != 500 {
		t.Fatalf("%d", r.status)
	}
	for _, target := range []string{"object", "bucket"} {
		for _, result := range []string{"found", "not_found"} {
			if n := count(s, metrics.HeadRequests, target, result); n != 0 {
				t.Errorf("head.requests{%s,%s} = %d after a failed HEAD", target, result, n)
			}
		}
	}
	if count(s, metrics.HTTPErrors) != 1 || count(s, metrics.ProtocolHTTPRequests, "s3", "5xx") != 1 {
		t.Errorf("meters: %s", s.reg.AppendMeters(nil))
	}
}

// TestHeadObjectLeavesOtherAnswersAlone: a server with HeadObject answers
// every request but HEAD byte for byte as one without (status, headers but
// Date, body); without it a HEAD is the 405 a POST gets, its headers those
// of the error document it does not send.
func TestHeadObjectLeavesOtherAnswersAlone(t *testing.T) {
	plain := start(t, config(headStore(t)))
	cfg := config(headStore(t))
	cfg.HeadObject = true
	withHead := start(t, cfg)
	for _, c := range []struct{ method, target string }{
		{"GET", "/bucket?list-type=2"},
		{"GET", "/bucket/logs/a?list-type=2&delimiter=/&max-keys=1"},
		{"GET", "/bucket?list-type=2&max-keys=x"},
		{"GET", "/other?list-type=2"},
		{"GET", "/bucket"},
		{"POST", "/bucket/logs/a"},
		{"PUT", "/bucket/logs/a"},
	} {
		a := do(t, c.method, fmt.Sprintf("http://127.0.0.1:%d%s", plain.Port(), c.target))
		b := do(t, c.method, fmt.Sprintf("http://127.0.0.1:%d%s", withHead.Port(), c.target))
		a.header.Del("Date")
		b.header.Del("Date")
		if a.status != b.status || a.body != b.body || fmt.Sprint(a.header) != fmt.Sprint(b.header) {
			t.Errorf("%s %s: %d %v %q against %d %v %q", c.method, c.target, a.status, a.header, a.body, b.status, b.header, b.body)
		}
	}
	const refused = `<?xml version="1.0" encoding="UTF-8"?>` + "\n" + `<Error><Code>MethodNotAllowed</Code><Message>The specified method ` +
		`is not allowed against this resource.</Message><Method>%s</Method><ResourceType>BUCKET</ResourceType>` +
		`<RequestId>S3LISTINGREPLAY</RequestId><HostId>S3LISTINGREPLAY</HostId></Error>`
	if r := do(t, "POST", fmt.Sprintf("http://127.0.0.1:%d/bucket/logs/a", plain.Port())); r.status != 405 || r.body != fmt.Sprintf(refused, "POST") {
		t.Fatalf("POST: %d %q", r.status, r.body)
	}
	r := head(t, plain, "/bucket/logs/a")
	r.header.Del("Date")
	want := http.Header{"Content-Type": {"application/xml"}, "Content-Length": {fmt.Sprint(len(fmt.Sprintf(refused, "HEAD")))},
		"X-Amz-Request-Id": {"S3LISTINGREPLAY"}, "X-Amz-Id-2": {"S3LISTINGREPLAY"}}
	if r.status != 405 || r.body != "" || fmt.Sprint(r.header) != fmt.Sprint(want) {
		t.Errorf("HEAD without HeadObject: %d %q %v", r.status, r.body, r.header)
	}
}

// TestHeadObjectOnAGCSRecording: a HEAD over a swath/gcs-objects/v1
// recording sends the S3 route's mapped fields, as its listing does: the
// MD5 in hex for the ETag, "-" and the etag for an object without one,
// the synthetic placeholder for one with neither, and no storage class,
// whatever the recorded class.
func TestHeadObjectOnAGCSRecording(t *testing.T) {
	base := func(name string) map[string]any {
		return map[string]any{"name": name, "size": "5", "generation": "1762400000000001", "metageneration": "1",
			"storageClass": "COLDLINE", "updated": "2025-11-06T03:33:20.123456Z"}
	}
	none := base("none")
	etagOnly := base("etag-only")
	etagOnly["etag"] = "CAEQAQ=="
	archive := base("archive")
	archive["md5Hash"], archive["etag"], archive["storageClass"] = "Hn9gS4ZBWt6U4V/vhidgmw==", "CAEQAQ==", "ARCHIVE"
	dir := recordGCS(t, map[string]map[string]any{"none": none, "etag-only": etagOnly, "archive": archive})
	st, _, err := store.Open(context.Background(), dir, store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	cfg := config(st)
	cfg.HeadObject = true
	s := start(t, cfg)
	for key, etag := range map[string]string{"none": `"swath-s3-synthetic-v1"`, "etag-only": `"-CAEQAQ=="`, "archive": `"1e7f604b86415ade94e15fef8627609b"`} {
		r := head(t, s, "/bucket/"+key)
		if r.status != 200 || r.header.Get("ETag") != etag || len(r.header.Values("x-amz-storage-class")) != 0 ||
			r.header.Get("Content-Length") != "5" || r.header.Get("Last-Modified") != "Thu, 06 Nov 2025 03:33:20 GMT" {
			t.Errorf("%s: %d %v", key, r.status, r.header)
		}
	}
}

// TestFlagOffAnswersAreTheReleasedOnes pins, as fixed bytes, answers a
// server without HeadObject gives over headStore: the bytes swath-replay
// 0.6.0 sends for the same requests over a key list of the same rows.
func TestFlagOffAnswersAreTheReleasedOnes(t *testing.T) {
	const decl = `<?xml version="1.0" encoding="UTF-8"?>` + "\n"
	const list = decl + `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bucket</Name>`
	const a = `<Contents><Key>logs/a</Key><LastModified>2026-11-07T09:30:15.987Z</LastModified><ETag>&quot;0123abcd&quot;</ETag><Size>1234</Size><StorageClass>STANDARD</StorageClass></Contents>`
	s := start(t, config(headStore(t)))
	for _, c := range []struct {
		target string
		status int
		body   string
	}{
		{"/bucket?list-type=2&max-keys=2", 200, list + `<Prefix></Prefix><NextContinuationToken>AGxvZ3MvYSHXgNM</NextContinuationToken><KeyCount>2</KeyCount>` +
			`<MaxKeys>2</MaxKeys><IsTruncated>true</IsTruncated><Contents><Key>dir/é x</Key><LastModified>1970-01-01T00:00:00.000Z</LastModified>` +
			`<Size>0</Size></Contents>` + a + `</ListBucketResult>`},
		{"/bucket?list-type=2&delimiter=/&prefix=logs/", 200, list + `<Prefix>logs/</Prefix><KeyCount>3</KeyCount><MaxKeys>1000</MaxKeys>` +
			`<Delimiter>/</Delimiter><IsTruncated>false</IsTruncated>` + a + `<Contents><Key>logs/null</Key><LastModified>1970-01-01T00:00:00.000Z</LastModified>` +
			`<Size>0</Size></Contents><CommonPrefixes><Prefix>logs/a/</Prefix></CommonPrefixes></ListBucketResult>`},
		{"/other?list-type=2", 404, decl + `<Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message>` +
			`<BucketName>other</BucketName><RequestId>S3LISTINGREPLAY</RequestId><HostId>S3LISTINGREPLAY</HostId></Error>`},
		{"/bucket?list-type=2&max-keys=x", 400, decl + `<Error><Code>InvalidArgument</Code><Message>Provided max-keys not an integer or within ` +
			`integer range</Message><ArgumentName>max-keys</ArgumentName><ArgumentValue>x</ArgumentValue><RequestId>S3LISTINGREPLAY</RequestId>` +
			`<HostId>S3LISTINGREPLAY</HostId></Error>`},
	} {
		r := get(t, s, c.target)
		if r.status != c.status || r.body != c.body || r.header.Get("Content-Type") != "application/xml" {
			t.Errorf("%s: %d %q", c.target, r.status, r.body)
		}
	}
}
