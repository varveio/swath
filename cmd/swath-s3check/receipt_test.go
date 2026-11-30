// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// TestEncodedTokenScrubbed: a session token holds +, / and =, so a store
// that echoes it under encoding-type=url (in a <Key>, a marker) sends it
// percent-encoded, where a match of its raw spelling finds nothing. Every
// spelling of known signing material is scrubbed.
func TestEncodedTokenScrubbed(t *testing.T) {
	const token = "IQoJb3JpZ2luX2Vj+EXAMPLE/SESSION=TOKEN+0123456789=="
	scrub := scrubber(secretsOf(token), nil)
	lowerHex := regexp.MustCompile(`%[0-9A-F]{2}`).ReplaceAllStringFunc(url.QueryEscape(token), strings.ToLower)
	for _, spelled := range []string{token, url.QueryEscape(token), url.PathEscape(token), lowerHex} {
		body := "<Key>prefix/" + spelled + "</Key>"
		if got := string(scrub([]byte(body))); strings.Contains(got, "EXAMPLE") {
			t.Errorf("%q survives as %q", spelled, got)
		}
	}
}

// TestShortSecretsScrubbed: a key id shorter than 16 bytes (a local
// store's: MinIO's default "minioadmin", LocalStack's "test") is scrubbed
// where it stands alone, as a store echoes it, and ordinary text that
// holds it inside a word is kept.
func TestShortSecretsScrubbed(t *testing.T) {
	scrub := scrubber(secretsOf("test", "minioadmin"), nil)
	got := scrub.text("<Message>The key minioadmin is not valid</Message> Credential=test/20261129/us-east-1/s3 <IsLatest>true</IsLatest> contest")
	if strings.Contains(got, "minioadmin") || strings.Contains(got, "=test/") {
		t.Errorf("a short key id survives: %s", got)
	}
	if !strings.Contains(got, "<IsLatest>") || !strings.Contains(got, "contest") {
		t.Errorf("ordinary text holding a short key id was scrubbed: %s", got)
	}
}

// TestSummaryShowsError: a check with findings that then failed shows why
// it could not finish, with -v or without.
func TestSummaryShowsError(t *testing.T) {
	for _, verbose := range []bool{false, true} {
		rc := &receipt{Results: []*result{{ID: "x", Verdict: failed, Severity: stop, Findings: []finding{{Severity: stop, Text: "a finding"}}, Error: "the cause: 500"}}}
		var out bytes.Buffer
		rc.summary(&out, verbose)
		if !strings.Contains(out.String(), "the cause: 500") || !strings.Contains(out.String(), "a finding") {
			t.Errorf("verbose=%v:\n%s", verbose, out.String())
		}
	}
}

// TestReceiptReplacedPrivate: os.WriteFile keeps an existing file's mode,
// so a receipt written over a 0644 file would be readable by others.
func TestReceiptReplacedPrivate(t *testing.T) {
	p := filepath.Join(t.TempDir(), "r.json")
	if err := os.WriteFile(p, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := (&receipt{}).write(p); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && fi.Mode().Perm() != 0o600 { // Windows reports 0666 or 0444
		t.Errorf("receipt mode %v (%v), want 0600", fi.Mode().Perm(), err)
	}
}

// TestRecordScrubsRequest: what the store sent comes back in later
// requests (a continuation token, a marker) and in its request id; the
// receipt's query, key and request id are scrubbed as its body is.
func TestRecordScrubsRequest(t *testing.T) {
	scrub := scrubber(secretsOf(canary), nil)
	r := &request{Method: http.MethodGet, Key: "k" + canary, Query: [][2]string{{"continuation-token", "t" + canary + "+/="}}}
	resp := &response{Status: 200, Header: http.Header{"X-Amz-Request-Id": {"id-" + canary}}}
	e := record(r, resp, nil, scrub)
	if b := fmt.Sprintf("%+v", e); strings.Contains(b, canary) {
		t.Errorf("the key id reached the receipt: %s", b)
	}
}

// TestFinishScrubsRefused: the refused keys quote the store's answer,
// which may echo the caller; they are scrubbed with the findings.
func TestFinishScrubsRefused(t *testing.T) {
	r := &runner{scrub: scrubber(secretsOf(canary), nil)}
	res := &result{Refused: []string{"k: 400 " + canary}, Findings: []finding{{Text: canary, Expected: []string{canary}, Actual: []string{canary}}}, Error: canary}
	r.finish(res)
	if b := fmt.Sprintf("%+v", res); strings.Contains(b, canary) {
		t.Errorf("the key id reached the result: %s", b)
	}
}

// TestRenewedKeyRedacted: temporary credentials renewed mid-run sign with
// a new access key id; an answer echoing it is scrubbed too.
func TestRenewedKeyRedacted(t *testing.T) {
	const renewed = "ASIARENEWED000000001"
	e := newEnv(t, quirks{})
	var calls atomic.Int32
	s := e.mk(bucketStore, "bkt")
	s.creds = aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		if calls.Add(1) == 1 {
			return aws.Credentials{AccessKeyID: canary, SecretAccessKey: "secret"}, nil
		}
		return aws.Credentials{AccessKeyID: renewed, SecretAccessKey: "secret"}, nil
	})
	secrets := secretsOf(canary)
	s.secrets = secrets
	e.r.bucket, e.r.scrub = s, scrubber(secrets, nil)
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodGet { // the fixture is planted; the listing echoes the key id
			return false
		}
		_, id, _ := strings.Cut(r.Header.Get("Authorization"), "Credential=")
		id, _, _ = strings.Cut(id, "/")
		w.WriteHeader(403)
		fmt.Fprintf(w, "<Error><Code>InvalidAccessKeyId</Code><Message>The key %s is not valid</Message></Error>", id)
		return true
	})
	res := e.check(t, "order-prefix-key")
	if b := fmt.Sprint(res); strings.Contains(b, renewed) {
		t.Errorf("the renewed key id reached the result: %s", b)
	}
	if calls.Load() < 2 {
		t.Fatalf("credentials retrieved %d times", calls.Load())
	}
}

// TestSessionTokenRedacted: temporary credentials sign with a session
// token, which the store may echo; it is scrubbed like the key id.
func TestSessionTokenRedacted(t *testing.T) {
	const token = "IQoJb3JpZ2luX2VjEXAMPLESESSIONTOKEN0123456789"
	e := newEnv(t, quirks{})
	s := e.mk(bucketStore, "bkt")
	s.creds = aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: canary, SecretAccessKey: "secret", SessionToken: token}, nil
	})
	secrets := secretsOf()
	s.secrets = secrets
	if _, err := s.send(context.Background(), &request{Method: http.MethodGet, Query: [][2]string{{"list-type", "2"}}}); err != nil {
		t.Fatal(err)
	}
	if got := scrubber(secrets, nil).text("echo " + token); strings.Contains(got, token) {
		t.Errorf("the session token survives the scrubber: %s", got)
	}
}

// TestS3checkLocalCompare: scripts/ci/s3check-local.sh passes a run of a
// pinned store only when the checks that deviate in its receipt are the
// ones it expects of that store, among the checks that ran. Its comparison
// (--compare) reads receipts as this package writes them.
func TestS3checkLocalCompare(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the script runs on Linux and macOS")
	}
	for _, tool := range []string{"bash", "jq", "comm", "diff"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip("no", tool)
		}
	}
	script, err := filepath.Abs(filepath.Join("..", "..", "scripts", "ci", "s3check-local.sh"))
	if err != nil {
		t.Fatal(err)
	}
	expected := []string{"delimiter-paginated", "order-random", "start-after-in-folder"} // the script's for minio
	compare := func(deviating []string, ran ...string) (int, string) {
		rc := &receipt{Tool: "swath-s3check"}
		for _, id := range ran {
			v := conforms
			if slices.Contains(deviating, id) {
				v = deviates
			}
			rc.Results = append(rc.Results, &result{ID: id, Verdict: v})
		}
		p := filepath.Join(t.TempDir(), "minio.json")
		if err := rc.write(p); err != nil {
			t.Fatal(err)
		}
		out, err := exec.Command("bash", script, "--compare", "minio", p).CombinedOutput()
		var exit *exec.ExitError
		switch {
		case err == nil:
			return 0, string(out)
		case !errors.As(err, &exit):
			t.Fatal(err)
		}
		return exit.ExitCode(), string(out)
	}
	all := append([]string{"key-charset", "token-resume"}, expected...)
	if code, out := compare(expected, all...); code != 0 {
		t.Errorf("the expected checks deviate: exit %d\n%s", code, out)
	}
	if code, out := compare(append([]string{"token-resume"}, expected...), all...); code != 4 || !strings.Contains(out, "+ token-resume") {
		t.Errorf("one more check deviates: exit %d\n%s", code, out)
	}
	if code, out := compare(expected[1:], all...); code != 4 || !strings.Contains(out, "- delimiter-paginated\n") || strings.Contains(out, "\n+ ") {
		t.Errorf("an expected deviation is gone: exit %d\n%s", code, out)
	}
	skipped := slices.DeleteFunc(slices.Clone(all), func(id string) bool { return id == "delimiter-paginated" })
	if code, out := compare(expected[1:], skipped...); code != 0 { // -skip delimiter-paginated: not expected
		t.Errorf("a check skipped: exit %d\n%s", code, out)
	}
}

// TestRecordKeepsOnlyAllowlistedHeaders: an exchange records the headers
// that say what a write was conditioned on and what it made, and no
// other: not the request's signature, token or date, nor what an answer
// says of the caller or the host.
func TestRecordKeepsOnlyAllowlistedHeaders(t *testing.T) {
	r := &request{Method: http.MethodPut, Key: "k", Body: []byte("b"), Header: http.Header{
		"Authorization": {"AWS4-HMAC-SHA256 Credential=" + canary + "/20261129/us-east-1/s3"}, "X-Amz-Security-Token": {"session-token"},
		"X-Amz-Date": {"20261129T120000Z"}, "X-Amz-Content-Sha256": {"abc"}, "If-Match": {`"e1"`}, "If-None-Match": {"*"}, "X-Custom": {"c"},
	}}
	resp := &response{Status: 200, Header: http.Header{
		"Etag": {`"e2"`}, "X-Amz-Version-Id": {"v1"}, "X-Amz-Delete-Marker": {"true"}, "X-Amz-Request-Id": {"r1"},
		"Set-Cookie": {"s=1"}, "X-Amz-Id-2": {"host-id"}, "Server": {"store"},
	}}
	e := record(r, resp, nil, scrubber(secretsOf(canary), nil))
	if want := map[string]string{"If-Match": `"e1"`, "If-None-Match": "*"}; !maps.Equal(e.Headers, want) {
		t.Errorf("request headers %v, want %v", e.Headers, want)
	}
	if want := map[string]string{"ETag": `"e2"`, "X-Amz-Version-Id": "v1", "X-Amz-Delete-Marker": "true"}; !maps.Equal(e.AnswerHeaders, want) {
		t.Errorf("answer headers %v, want %v", e.AnswerHeaders, want)
	}
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	for _, leak := range []string{canary, "Authorization", "session-token", "20261129T120000Z", "s=1", "host-id", "X-Custom", "Server"} {
		if strings.Contains(string(b), leak) {
			t.Errorf("%q reached the receipt: %s", leak, b)
		}
	}
}
