// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package tokensource

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/oauth2"
)

// counting is a token source that counts its refreshes and blocks them
// until released.
type counting struct {
	n       atomic.Int64
	release chan struct{}
	fail    atomic.Bool
}

func (c *counting) Token() (*oauth2.Token, error) {
	n := c.n.Add(1)
	<-c.release
	if c.fail.Load() {
		return nil, fmt.Errorf("refresh %d failed", n)
	}
	return &oauth2.Token{AccessToken: fmt.Sprint("t", n), Expiry: time.Now().Add(time.Hour)}, nil
}

// TestOneRefreshInFlight: many concurrent callers share one refresh; a
// caller whose context ends stops waiting.
func TestOneRefreshInFlight(t *testing.T) {
	c := &counting{release: make(chan struct{})}
	s := NewShared(c)
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tok, err := s.Token(context.Background())
			if err != nil || tok.AccessToken != "t1" {
				t.Errorf("%v %v", tok, err)
			}
		}()
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Token(ctx); err == nil {
		t.Fatal("a cancelled caller waited")
	}
	close(c.release)
	wg.Wait()
	if n := c.n.Load(); n != 1 {
		t.Fatalf("%d refreshes", n)
	}
}

// TestRefreshAfterInterval: an expired token (the refresh interval passed)
// runs the command again; a failure then is an error, not the old token.
func TestRefreshAfterInterval(t *testing.T) {
	c := &counting{release: make(chan struct{})}
	close(c.release)
	exp := &expiring{src: c}
	exp.expired.Store(true)
	s := NewShared(exp)
	if tok, _ := s.Token(context.Background()); tok.AccessToken != "t1" {
		t.Fatal(tok)
	}
	if tok, _ := s.Token(context.Background()); tok.AccessToken != "t2" {
		t.Fatal(tok)
	}
	c.fail.Store(true)
	if tok, err := s.Token(context.Background()); err == nil || tok != nil {
		t.Fatalf("a failed refresh gave %v, %v", tok, err)
	}
	c.fail.Store(false)
	if tok, err := s.Token(t.Context()); err != nil || tok.AccessToken != "t4" {
		t.Fatalf("recovery: token %v, error %v", tok, err)
	}
}

// expiring returns tokens already expired once told to.
type expiring struct {
	src     oauth2.TokenSource
	expired atomic.Bool
}

func (e *expiring) Token() (*oauth2.Token, error) {
	tok, err := e.src.Token()
	if err == nil && e.expired.Load() {
		tok.Expiry = time.Now().Add(-time.Second)
	}
	return tok, err
}

// Existing SDK reuse sources choose their own expiry margin. Wrapping
// them must not replace it with oauth2's default.
func TestSharedKeepsExpiryMargin(t *testing.T) {
	for _, tc := range []struct {
		name           string
		expiry, margin time.Duration
		refreshes      int64
	}{
		{"short margin", 5 * time.Second, time.Second, 0},
		{"long margin", time.Minute, 2 * time.Minute, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := &counting{release: make(chan struct{})}
			close(src.release)
			initial := &oauth2.Token{AccessToken: "initial", Expiry: time.Now().Add(tc.expiry)}
			reuse := oauth2.ReuseTokenSourceWithExpiry(initial, src, tc.margin)
			s := NewShared(reuse)
			tok, err := s.Token(t.Context())
			if err != nil || src.n.Load() != tc.refreshes {
				t.Fatalf("token %v, error %v, %d refreshes, want %d", tok, err, src.n.Load(), tc.refreshes)
			}
			if tc.refreshes == 0 && tok != initial {
				t.Fatal("cached token replaced")
			}
		})
	}
}

// Abandoned waits do not start another refresh or cancel the shared one.
func TestAbandonedWaitsShareRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &counting{release: make(chan struct{})}
		defer close(c.release)
		s := NewShared(c)
		start := time.Now()
		var wg sync.WaitGroup
		for range 32 {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
				defer cancel()
				if tok, err := s.Token(ctx); tok != nil || !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("abandoned wait: %v, %v", tok, err)
				}
			})
		}
		synctest.Wait() // no time passes: every one waits on the one refresh
		if got := c.n.Load(); got != 1 {
			t.Fatalf("%d refreshes for overlapping waits, want 1", got)
		}
		wg.Wait()
		if got := c.n.Load(); got != 1 || time.Since(start) != 20*time.Millisecond {
			t.Fatalf("%d outstanding refreshes after %s, want 1 at the waits' deadline", got, time.Since(start))
		}
		// A live waiter receives the outstanding refresh's result.
		done := make(chan struct{})
		go func() {
			defer close(done)
			if tok, err := s.Token(t.Context()); err != nil || tok.AccessToken != "t1" {
				t.Errorf("live wait: %v, %v", tok, err)
			}
		}()
		synctest.Wait() // it has joined the refresh
		c.release <- struct{}{}
		<-done
		if got := c.n.Load(); got != 1 {
			t.Fatalf("%d refreshes, want 1", got)
		}
	})
}
