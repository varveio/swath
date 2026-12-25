// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// textTokens is a store whose continuation token is the page's last key as
// XML text, as Tigris's and versitygw's are: each scalar XML 1.0 cannot
// carry becomes U+FFFD (Go's xml.EscapeText), and a token resumes at the
// keys after its bytes, so the key itself sent as the token resumes
// exactly, as on versitygw. With sanitize set the store reads a token as
// text too, so the key itself resumes as its text form does. With opaque
// set the token is the key hex-encoded, and resumes exactly.
type textTokens struct {
	keys     []string // in byte order
	opaque   bool
	sanitize bool
	lists    atomic.Int64
}

// xmlText is s written as XML text by Go's encoding/xml (EscapeText) and
// read back (Unmarshal): what a store that writes a key into XML that way
// sends, and its client reads. It is the oracle of xmlTextForm.
func xmlText(s string) string {
	var b bytes.Buffer
	b.WriteString("<t>")
	if err := xml.EscapeText(&b, []byte(s)); err != nil {
		panic(err)
	}
	b.WriteString("</t>")
	var v string
	if err := xml.Unmarshal(b.Bytes(), &v); err != nil {
		panic(fmt.Sprintf("%q: %v", s, err))
	}
	return v
}

// TestXMLTextForm: xmlTextForm is what encoding/xml makes of a key: each
// scalar XML 1.0 cannot carry, and each byte that is not UTF-8, U+FFFD; a
// carriage return kept (escaped as a character reference, which XML
// parsing does not turn into a newline).
func TestXMLTextForm(t *testing.T) {
	for _, s := range []string{
		"p/x\x01", "p/a\r\x01", "p/a\xff\xfe", "p/a￾", "p/a￿", "p/a\r", "p/\U0001F600\x01",
		"p/\xed\xa0\x80", "p/file\x1b[0m", "p/a\tb\nc", "p/é", "\x00", "",
	} {
		if got, want := xmlTextForm(s), xmlText(s); got != want {
			t.Errorf("xmlTextForm(%q) = %q, encoding/xml makes %q", s, got, want)
		}
	}
}

func (f *textTokens) ListObjectsV2(_ context.Context, in *client.ListInput) (*client.Page, error) {
	f.lists.Add(1)
	after := in.StartAfter
	if in.ContinuationToken != "" {
		after = in.ContinuationToken
		if f.opaque {
			b, err := hex.DecodeString(in.ContinuationToken)
			if err != nil {
				return nil, err
			}
			after = string(b)
		} else if f.sanitize {
			after = xmlText(after)
		}
	}
	max := int(in.MaxKeys)
	if max <= 0 || max > 1000 {
		max = 1000
	}
	i := sort.SearchStrings(f.keys, after)
	if i < len(f.keys) && f.keys[i] == after {
		i++
	}
	if in.Delimiter != "" && len(after) > len(in.Prefix) && strings.HasSuffix(after, in.Delimiter) {
		for i < len(f.keys) && strings.HasPrefix(f.keys[i], after) {
			i++ // after a common prefix: past every key it rolls up
		}
	}
	out := &client.Page{}
	var last string
	for ; i < len(f.keys); i++ {
		k := f.keys[i]
		if !strings.HasPrefix(k, in.Prefix) {
			if k > in.Prefix {
				break
			}
			continue
		}
		if len(out.Contents)+len(out.CommonPrefixes) == max {
			out.IsTruncated = true
			break
		}
		if in.Delimiter != "" {
			if j := strings.Index(k[len(in.Prefix):], in.Delimiter); j >= 0 {
				cp := k[:len(in.Prefix)+j+len(in.Delimiter)]
				if n := len(out.CommonPrefixes); n == 0 || out.CommonPrefixes[n-1] != cp {
					out.CommonPrefixes = append(out.CommonPrefixes, cp)
				}
				last = cp
				for i+1 < len(f.keys) && strings.HasPrefix(f.keys[i+1], cp) {
					i++
				}
				continue
			}
		}
		out.Contents = append(out.Contents, client.Object{Key: k})
		last = k
	}
	if out.IsTruncated {
		out.NextContinuationToken = xmlText(last)
		if f.opaque {
			out.NextContinuationToken = hex.EncodeToString([]byte(last))
		}
	}
	return out, nil
}

// tokenSiblings is the live reproducer (tok4): 999 keys, then at the
// 1,000th, so last on a full first page, a key holding ESC, then siblings
// that sort after it and before its U+FFFD form.
func tokenSiblings() []string {
	var keys []string
	for i := range 999 {
		keys = append(keys, fmt.Sprintf("p/a%04d", i))
	}
	keys = append(keys, "p/file\x1b[0m")
	for i := range 200 {
		keys = append(keys, fmt.Sprintf("p/file\x1b[1m%03d", i), fmt.Sprintf("p/file-%03d", i), fmt.Sprintf("p/file.%03d", i),
			fmt.Sprintf("p/files/%03d", i), fmt.Sprintf("p/zz%03d", i))
	}
	slices.Sort(keys)
	return keys
}

func runList(t *testing.T, f *textTokens, pol keyrange.Policy, workers int) ([]Row, Stats, error) {
	t.Helper()
	p, err := New(context.Background(), Options{Bucket: "b", Client: f, Workers: workers, Policy: pol})
	if err != nil {
		t.Fatal(err)
	}
	c := &collect{}
	_, err = order.Run[Range, Object](context.Background(), p, c, &Schema, order.Options{Workers: workers, Budget: 100 * 256})
	return c.rows, p.Stats(), err
}

var tokenPolicies = []struct {
	name    string
	pol     keyrange.Policy
	workers int
}{
	{"sequential", keyrange.Policy{Sequential: true}, 1},
	{"w1", keyrange.Policy{}, 1},
	{"w8", keyrange.Policy{}, 8},
	{"w8 seed", keyrange.Policy{Seed: true}, 8},
}

// TestTokenCheckChangedToken: on a store whose token is the key as text,
// and which reads a token sent back as text too (so setting it back to the
// key does not help), a page ending on a key XML cannot carry resumes past
// keys that follow it. The listing must stop with a protocol violation,
// never finish without them: before the check it exited 0 with 1,200 of
// 2,000 keys, on Tigris and here.
func TestTokenCheckChangedToken(t *testing.T) {
	keys := tokenSiblings()
	for _, c := range tokenPolicies {
		t.Run(c.name, func(t *testing.T) {
			rows, st, err := runList(t, &textTokens{keys: keys, sanitize: true}, c.pol, c.workers)
			if err == nil {
				t.Fatalf("listing finished with %d of %d keys", len(rows), len(keys))
			}
			if !errors.Is(err, source.ErrProtocol) || !strings.Contains(err.Error(), "does not resume where its page ended") {
				t.Fatalf("want the token violation, got %v", err)
			}
			if st.Counters.Value("token_check.pages") == 0 {
				t.Fatalf("no page checked: %+v", st.Counters)
			}
		})
	}
}

// TestTokenCheckRepeatedKey: a key ending in U+FFFF whose token sorts
// before it (U+FFFD) comes again at the head of the next page; the check
// names it rather than leaving it to the order check.
func TestTokenCheckRepeatedKey(t *testing.T) {
	var keys []string
	for i := range 999 {
		keys = append(keys, fmt.Sprintf("p/a%04d", i))
	}
	keys = append(keys, "p/é￿", "p/é\U0001F600", "p/z")
	_, _, err := runList(t, &textTokens{keys: keys, sanitize: true}, keyrange.Policy{Sequential: true}, 1)
	if err == nil || !strings.Contains(err.Error(), "resumed at \"p/é\\uffff\"") {
		t.Fatalf("want the token violation naming the repeated key, got %v", err)
	}
}

// TestTokenCheckOpaqueToken: on a store with exact tokens the same keys
// list exactly: the check costs a request on the risky pages and stops
// nothing.
func TestTokenCheckOpaqueToken(t *testing.T) {
	keys := tokenSiblings()
	keys = append(keys, "p/é￿", "p/é\U0001F600")
	for i := range 1500 {
		keys = append(keys, fmt.Sprintf("p/q\x01%04d", i)) // pages that end on risky keys, many in a row
	}
	slices.Sort(keys)
	for _, c := range tokenPolicies {
		t.Run(c.name, func(t *testing.T) {
			rows, st, err := runList(t, &textTokens{keys: keys, opaque: true}, c.pol, c.workers)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(keysOf(rows), keys) {
				t.Fatalf("got %d keys, want %d", len(rows), len(keys))
			}
			if c.name == "sequential" && st.Counters.Value("token_check.pages") == 0 {
				t.Fatalf("no page checked: %+v", st.Counters)
			}
		})
	}
}

// TestTokenCheckUnverified: when the entry after a risky page's last is
// past tokenCheckPages pages of the start-after listing, the token is
// counted unverified and followed, as before the check. U+FFFF is the one
// risky scalar with safe keys between its bound and itself.
func TestTokenCheckUnverified(t *testing.T) {
	var keys []string
	for i := range 999 {
		keys = append(keys, fmt.Sprintf("p/0%04d", i))
	}
	for i := range 5000 {
		keys = append(keys, fmt.Sprintf("p/éa%04d", i))
	}
	keys = append(keys, "p/é\uffff", "p/é\U0001F600") // the first ends page 6; its bound "p/é" is 5,000 keys back
	f := &textTokens{keys: keys, opaque: true}
	rows, st, err := runList(t, f, keyrange.Policy{Sequential: true}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(keysOf(rows), keys) {
		t.Fatalf("got %d keys, want %d", len(rows), len(keys))
	}
	if st.Counters.Value("token_check.unverified") != 1 || st.Counters.Value("token_check.requests") != tokenCheckPages {
		t.Fatalf("want one unverified page after %d requests: unverified %d, requests %d", tokenCheckPages,
			st.Counters.Value("token_check.unverified"), st.Counters.Value("token_check.requests"))
	}
}

// sharedRisk are keys that share a control character before 1,000 of them,
// as measured on versitygw 1.11 (POSIX backend, 2026-11-29): the page that
// ends on f/x\x010999 has the token f/x\ufffd0999, which resumes past
// every key left, and the check cannot verify it (the start-after listing
// from "f/x" ends on a risky key itself). Before the token was set back,
// Swath exited 0 there with 1,000 of 6,000 keys, live and here.
func sharedRisk() []string {
	var keys []string
	for i := range 3000 {
		keys = append(keys, fmt.Sprintf("f/x\x01%04d", i), fmt.Sprintf("f/x-%04d", i))
	}
	slices.Sort(keys)
	return keys
}

// TestTextTokenRepaired: a token that is the page's last key in its XML
// text form is set back to the key, which resumes exactly on a store that
// writes tokens so, whether the check can verify the page (tokenSiblings)
// or not (sharedRisk), by key ranges and folder by folder.
func TestTextTokenRepaired(t *testing.T) {
	for name, keys := range map[string][]string{"siblings": tokenSiblings(), "shared": sharedRisk()} {
		for _, c := range tokenPolicies {
			t.Run(name+"/"+c.name, func(t *testing.T) {
				rows, st, err := runList(t, &textTokens{keys: keys}, c.pol, c.workers)
				if err != nil {
					t.Fatal(err)
				}
				if got := keysOf(rows); !slices.Equal(got, keys) {
					t.Fatalf("got %d keys, want %d", len(got), len(keys))
				}
				if c.name == "sequential" && st.Counters.Value("token_check.repaired") == 0 {
					t.Fatalf("no token set back: %+v", st.Counters)
				}
			})
		}
		t.Run(name+"/tree", func(t *testing.T) {
			for _, page := range []int{1, 2, 1000} {
				opt := Options{Bucket: "b", Client: &textTokens{keys: keys}, Listing: ListingTree}
				opt.Policy.PageSize = page
				rows, o, err := treeList(t, "s3://b", opt, 8)
				if err != nil {
					t.Fatalf("page %d: %v", page, err)
				}
				if got := keysOf(rows); !slices.Equal(got, keys) {
					t.Fatalf("page %d: got %d keys, want %d", page, len(got), len(keys))
				}
				if o.t.Stats().Counters.Value("token_check.repaired") == 0 {
					t.Fatalf("page %d: no token set back", page)
				}
			}
		})
	}
}

// TestTextTokenKeptOtherwise: a token that is not the last key's text form
// is the store's own and is sent as it came: an opaque one, and one that
// is the raw key itself (Ceph RGW writes the key with a character
// reference, which reads back as the key).
func TestTextTokenKeptOtherwise(t *testing.T) {
	for _, tok := range []string{"opaque", "f/x\x010999"} {
		out := &client.Page{Contents: []client.Object{{Key: "f/x\x010999"}}, IsTruncated: true, NextContinuationToken: tok}
		if textToken(out) || out.NextContinuationToken != tok {
			t.Errorf("token %q changed to %q", tok, out.NextContinuationToken)
		}
	}
	out := &client.Page{Contents: []client.Object{{Key: "f/x\x010999"}}, IsTruncated: true, NextContinuationToken: "f/x\ufffd0999"}
	if !textToken(out) || out.NextContinuationToken != "f/x\x010999" {
		t.Errorf("text token not set back: %q", out.NextContinuationToken)
	}
}

func TestTokenRisk(t *testing.T) {
	for _, s := range []string{"a\x01", "\x1b[0m", "a\r", "a￿", "a￾", "a\xff", "\x1f"} {
		if !tokenRisk(s) {
			t.Errorf("%q not risky", s)
		}
	}
	for _, s := range []string{"", "a/b", "a\tb", "a\nb", "café", "a%01", "a\x7f", "a\u0085", "\U0010FFFF"} {
		if tokenRisk(s) {
			t.Errorf("%q risky", s)
		}
	}
	for s, want := range map[string]string{"p/file\x1b[0m": "p/file", "p/é￿": "p/é", "a%b\x01c": "a%b", "abc": "abc", "\x01": "", "a\xffb": "a"} {
		if got := safeBound(s); got != want || !AcceptBound(got) && got != "" {
			t.Errorf("safeBound(%q) = %q, want %q", s, got, want)
		}
	}
}

// TestLiveTextTokenRepaired: a library page (Live.List) continues from the
// key a text token stands for too, and keeps any other token.
func TestLiveTextTokenRepaired(t *testing.T) {
	s3test.NoCredentials(t)
	for token, want := range map[string]string{"p/x�": "p/x\x01", "opaque": "opaque"} {
		ep := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, `<ListBucketResult><EncodingType>url</EncodingType><Contents><Key>p/x%%01</Key><Size>1</Size></Contents>`+
				`<IsTruncated>true</IsTruncated><NextContinuationToken>%s</NextContinuationToken></ListBucketResult>`, token)
		}))
		c, err := client.New(context.Background(), client.Config{Endpoint: ep, PathStyle: true, Anonymous: true, Region: "us-east-1"})
		if err != nil {
			t.Fatal(err)
		}
		lvl, err := (&Live{bucket: "bkt", client: c, location: "test"}).List(context.Background(), []byte("p/"), "", 1)
		if err != nil {
			t.Fatal(err)
		}
		if lvl.Next != want {
			t.Errorf("token %q: next %q, want %q", token, lvl.Next, want)
		}
	}
}

// cursorTokens is a store whose tokens are cursors of its own: it keeps
// each token it issued and refuses any other, 400 InvalidArgument, as AWS
// refuses a token it did not issue. Its token for a page that ends on a key
// XML cannot carry is, by chance, that key's XML text form; any other is
// "c" and a number. It lists as textTokens with exact tokens.
type cursorTokens struct {
	keys   textTokens
	mu     sync.Mutex
	issued map[string]string // token: the hex token of textTokens it stands for
	sent   []string          // tokens sent that it did not issue
}

func (f *cursorTokens) ListObjectsV2(ctx context.Context, in *client.ListInput) (*client.Page, error) {
	q := *in
	f.mu.Lock()
	if in.ContinuationToken != "" {
		tok, ok := f.issued[in.ContinuationToken]
		if !ok {
			f.sent = append(f.sent, in.ContinuationToken)
			f.mu.Unlock()
			return nil, &client.Error{Status: 400, Code: "InvalidArgument", Message: "The continuation token provided is incorrect"}
		}
		q.ContinuationToken = tok
	}
	f.mu.Unlock()
	out, err := f.keys.ListObjectsV2(ctx, &q)
	if err != nil || !out.IsTruncated {
		return out, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.issued == nil {
		f.issued = map[string]string{}
	}
	tok := fmt.Sprintf("c%d", len(f.issued))
	if last := lastEntry(out); tokenRisk(last) {
		tok = xmlText(last)
	}
	f.issued[tok] = out.NextContinuationToken
	out.NextContinuationToken = tok
	return out, nil
}

// TestTextTokenOpaqueCoincidence: a store whose own token happens to be the
// page's last key as XML text, and that needs it back unchanged, is
// misread: Swath sends the key, which such a store does not know. It
// refuses it, and the run stops with that refusal, by key ranges and
// folder by folder; no key is left out without a sign. A store that took
// the key as where to resume would list exactly (TestTextTokenRepaired).
// AWS's tokens cannot be misread so: the text form differs from the key,
// so it holds U+FFFD, and AWS's tokens are ASCII.
func TestTextTokenOpaqueCoincidence(t *testing.T) {
	keys := tokenSiblings()
	check := func(t *testing.T, f *cursorTokens, err error) {
		t.Helper()
		var e *client.Error
		if !errors.As(err, &e) || e.Code != "InvalidArgument" || !slices.Equal(f.sent, []string{"p/file\x1b[0m"}) {
			t.Fatalf("%v; tokens refused %q", err, f.sent)
		}
	}
	t.Run("ranges", func(t *testing.T) {
		f := &cursorTokens{keys: textTokens{keys: keys, opaque: true}}
		p, err := New(context.Background(), Options{Bucket: "b", Client: f, Workers: 1, Policy: keyrange.Policy{Sequential: true}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = order.Run[Range, Object](context.Background(), p, &collect{}, &Schema, order.Options{Workers: 1, Budget: 100 * 256})
		check(t, f, err)
	})
	t.Run("tree", func(t *testing.T) {
		f := &cursorTokens{keys: textTokens{keys: keys, opaque: true}}
		_, _, err := treeList(t, "s3://b", Options{Bucket: "b", Client: f, Listing: ListingTree}, 1)
		check(t, f, err)
	})
}

// TestResolvePrefixesProbeSkipsTokenCheck verifies that S3's shared-prefix
// access probe does not issue a second ListObjectsV2 request to verify a
// continuation token that will never be continued.
func TestResolvePrefixesProbeSkipsTokenCheck(t *testing.T) {
	var calls atomic.Int32
	api := funcAPI(func(ctx context.Context, in *client.ListInput) (*client.Page, error) {
		if calls.Add(1) > 1 {
			return nil, &client.Error{Status: 403, Code: "AccessDenied", Message: "token verification request denied"}
		}
		return &client.Page{
			Contents:              []client.Object{{Key: "a/\x01x"}},
			IsTruncated:           true,
			NextContinuationToken: "a/\ufffdx",
		}, nil
	})
	p, err := New(context.Background(), Options{Bucket: "b", Prefix: "a/", Client: api, Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ResolvePrefixes(context.Background(), []string{"a/1/", "a/2/"}); err != nil {
		t.Fatalf("ResolvePrefixes: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("ListObjectsV2 calls = %d, want 1", calls.Load())
	}
	if listed := p.ListedPrefixes(); listed != nil {
		t.Fatalf("ListedPrefixes() = %q, want nil (ordinary run)", listed)
	}
}

type funcAPI func(ctx context.Context, in *client.ListInput) (*client.Page, error)

func (f funcAPI) ListObjectsV2(ctx context.Context, in *client.ListInput) (*client.Page, error) {
	return f(ctx, in)
}
