// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/s3/client"
)

// textTokens is a store whose continuation token is the page's last key as
// XML text, as Tigris's is: each scalar XML 1.0 cannot carry becomes U+FFFD
// (Go's xml.EscapeText), and a token resumes at the keys after its bytes.
// With opaque set the token is the key hex-encoded, and resumes exactly.
type textTokens struct {
	keys   []string // in byte order
	opaque bool
	lists  atomic.Int64
}

func xmlText(s string) string {
	var b strings.Builder
	for _, r := range s {
		if tokenRisk(string(r)) && r != '\r' {
			r = '�'
		}
		b.WriteRune(r)
	}
	return b.String()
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
// a page ending on a key XML cannot carry resumes past keys that follow it.
// The listing must stop with a protocol violation, never finish without
// them: before the check it exited 0 with 1,200 of 2,000 keys, on Tigris
// and here.
func TestTokenCheckChangedToken(t *testing.T) {
	keys := tokenSiblings()
	for _, c := range tokenPolicies {
		t.Run(c.name, func(t *testing.T) {
			rows, st, err := runList(t, &textTokens{keys: keys}, c.pol, c.workers)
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
	_, _, err := runList(t, &textTokens{keys: keys}, keyrange.Policy{Sequential: true}, 1)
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
