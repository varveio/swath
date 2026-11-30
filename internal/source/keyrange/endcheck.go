// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package keyrange

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
)

// The end check. A provider whose requests carry no end bound
// (Description.Unbounded, S3) says with a page that is not truncated that
// the scope holds no key after the page's last key L (or after the
// request's start, for an empty page): not just that the range is done.
// In a healthy run only ranges above the scope's last key end that way, so
// a key or a folder seen anywhere in the run past L proves the page wrong.
// Some services answer a start-after inside a folder with such a page while
// keys follow (MinIO, docs/sources/s3.md).
//
// The check runs on a range's final page, before the range declares its
// end (the fence that a resume trusts), and only for a chain that started
// after a key: a chain from the scope's start follows the service's own
// tokens. On a correct service a claim costs its ladder's requests (one
// round trip; none at or above a floor), and in group mode one request
// more for its last key's versions (more where they span pages:
// wholeGroup); a witness past L costs the requests that ask again. A
// witness is a listed key (any page: ranges, overfetch, the seed, probes)
// or a common prefix (a folder: some key at or after it exists).
// Synthesized pivots, prior cuts and resume keys are not witnesses.
//
// The check is against the scope as it stood when the run started: a key
// the provider says was modified after that (Description.Modified, less
// endSkew for the clocks) is no witness, so writes at the scope's end
// while the run lists neither contradict a claim nor keep a chain going,
// as before the check. Keys the service omits are older than the run.
//
// A witness past L is not yet a lie: keys may be written or deleted while
// the run lists. checkEnd asks again (endTries times, with the requeue
// backoff, for a service whose listing lags its writes): the witness, with
// a listing of its own prefix that sends no start-after, and the claim,
// with start-after L. Keys from before the run after L are a race (or a
// lagging listing): the page is not final, and the chain goes on after L
// through the caller's own page path. A witness gone hands the claim to
// the ladder (below), which finds another or confirms the claim, which a
// young key past L may still stand against (askAgain); a witness is
// replaced so at most endTries times. A witness that stays while
// start-after L still ends the listing below it is an omission: the run
// fails, resumable (source.ErrOmitted), with nothing past the range's last
// fence declared.
//
// A claim with no witness past it (the scope's last range; neighbours that
// all lie with no folder seen between them, as --no-seed or one worker can
// leave them) is confirmed by the ladder (confirm): requests, one round
// trip, that ask whether any key follows L in shapes those services answer
// whole, measured on MinIO (2026-11-25: 30,393 claims under four scopes, no
// wrong answer). A confirmed claim is a floor: no later claim at or above
// it needs another ladder. A key the ladder finds is a witness as above.
//
// The check covers range ends, the sequential chain's resume and the
// seed's single first page from a resume key; a chain from the scope's
// start is the service's own. In group mode (versions) a page called final
// may have cut its last key's versions, whether keys follow it or not: a
// claim that stands has its last key's versions confirmed (wholeGroup),
// and where keys follow, or the versions were cut, a range lists that key
// again whole (regroup); a resumed sequential chain, which emits pages
// whole, fails instead (cut). No request the check sends starts after a
// bound the provider refuses (listAfter).

// endTries is how many times checkEnd asks again against a witness before
// it calls a contradicted page an omission, and how many times it replaces
// a witness found gone (askAgain).
const endTries = 3

// youngPages bounds the pages the check reads past young keys (a ladder
// step, exists, follows) looking for an older one or the witness, after the
// first: past it nothing is settled (errYoung, the verdict unsettled),
// neither certified nor called an omission. The chain lists on after the
// claim, once, as when keys follow: the young keys are real, and listing
// them may reach an older key or the witness. A second time on the same
// range (Range.ranOut), or on a chain that cannot list on, the run stops
// with the end not confirmed (unconfirmed): a writer is not chased.
const youngPages = 16

// errYoung: a search past young keys reached its bound unsettled.
var errYoung = errors.New("young keys past the bound")

// search names the end check's searches that read on past young keys
// (readOn), for the counter of those that run out.
type search uint8

const (
	searchLadder  search = iota // a ladder step (climb, older)
	searchExists                // the witness's own prefix (exists, older)
	searchFollows               // the claim asked again (follows)
)

// ranOutBy is the counter of each search that reaches youngPages unsettled.
var ranOutBy = [...]counters.ID{searchLadder: cEndRanOutLadder, searchExists: cEndRanOutExists, searchFollows: cEndRanOutFollows}

// verdict is what the end check makes of a claim.
type verdict uint8

const (
	// ends: nothing from before the run follows the claim's last key: the
	// page is final.
	ends verdict = iota
	// follow: keys follow it after all: the page is not final, and the
	// chain goes on after it.
	follow
	// unsettled: a search past young keys ran out (youngPages) before it
	// settled the claim either way. The chain lists on, as when keys
	// follow, once per range; the second time the run stops (unconfirmed).
	unsettled
)

// endSkew is how far the provider's clock may run ahead of the engine's: a
// key modified less than this before the run started may be the run's own
// time's write, and is no witness.
const endSkew = time.Minute

// witnesses are the greatest key from before the run and common prefix the
// run has listed, the greatest key of any age (young: perhaps written since
// the run started), and the least claim a ladder confirmed (the floor).
type witnesses struct {
	key, prefix, young, floor atomic.Pointer[string]
	mu                        sync.Mutex
	flights                   []*flight // ladders in flight (confirm)
}

// raise sets *w to s when s is greater (a copy: page strings are views of
// the page's parser arena).
func raise(w *atomic.Pointer[string], s string) {
	for {
		cur := w.Load()
		if cur != nil && s <= *cur {
			return
		}
		v := strings.Clone(s)
		if w.CompareAndSwap(cur, &v) {
			return
		}
	}
}

// endChecks: this engine checks the ends of chains that start after a key
// (Description.Unbounded).
func (p *Engine[P]) endChecks() bool {
	return p.d.Unbounded
}

// old: the row was modified before the run started (or the provider does
// not say): a key the check may count on.
func (p *Engine[P]) old(r *schema.Row[P]) bool {
	if p.d.Modified == nil {
		return true
	}
	m := p.d.Modified(&r.Data)
	return m == 0 || m < p.snapshot
}

// witness records a page's greatest key from before the run, its greatest
// key of any age and its greatest common prefix.
func (p *Engine[P]) witness(out *Page[P]) {
	if n := len(out.Rows); n > 0 {
		raise(&p.seen.young, out.Rows[n-1].Key)
	}
	for i := len(out.Rows) - 1; i >= 0; i-- {
		if p.old(&out.Rows[i]) {
			raise(&p.seen.key, out.Rows[i].Key)
			break
		}
	}
	if n := len(out.Prefixes); n > 0 {
		raise(&p.seen.prefix, out.Prefixes[n-1]) // sorted by list
	}
}

// past is the greatest witness above l and whether it is a folder; "" when
// none is.
func (p *Engine[P]) past(l string) (w string, folder bool) {
	if k := p.seen.key.Load(); k != nil && *k > l {
		w = *k
	}
	if f := p.seen.prefix.Load(); f != nil && *f > l && *f > w {
		w, folder = *f, true
	}
	return w, folder
}

// youngPast is the greatest key of any age the run has listed above l; ""
// when none is.
func (p *Engine[P]) youngPast(l string) string {
	if y := p.seen.young.Load(); y != nil && *y > l {
		return *y
	}
	return ""
}

// chainEnd is where a chain stands at its final page, as the end check
// reads it.
type chainEnd[P any] struct {
	// c is the chain's last key listed before the page: the claim is after
	// the page's last key, or after c when the page is empty.
	c string
	// Group mode: the chain's group state (held rows, open group), its last
	// emitted key, and its resume key (none: ""), at or below which rows
	// are an earlier run's (wholeGroup).
	g       *groups[P]
	emitted string
	resume  string
}

// checkEnd checks out, the final page of the chain in (not truncated),
// standing at at, and returns the claim's last key l and its verdict: ends,
// or follow when keys follow l after all (written meanwhile, or a service
// whose listing lags), or, in group mode, when the page cut l's versions
// (wholeGroup). The caller then takes the page as not final: it emits its
// rows and goes on with a chain that starts after l, through its own page
// path, so every page is emitted, fenced and checked as any other, one at a
// time (in group mode after the last complete key before l: regroup). err
// is the omission, when the service keeps omitting the keys. A search past
// young keys that runs out (errYoung) settles nothing: unsettled, which the
// caller answers (listing on once per range, or stopping the run:
// unconfirmed).
func (p *Engine[P]) checkEnd(ctx context.Context, in *Query, out *Page[P], at chainEnd[P]) (verdict, string, error) {
	l := at.c
	if n := len(out.Rows); n > 0 {
		l = out.Rows[n-1].Key
	}
	v, err := p.settle(ctx, in, l)
	if errors.Is(err, errYoung) {
		return unsettled, l, nil
	}
	// A claim that stands may still have cut l's versions. A key at or
	// below the resume key is not judged: its rows are an earlier run's,
	// published by it, and the chain drops them.
	if err == nil && v == ends && p.d.Groups && l > at.resume {
		v, err = p.wholeGroup(ctx, at.g, out.Rows, at.emitted, l)
	}
	return v, l, err
}

// settle is checkEnd's verdict on the claim that nothing follows l.
func (p *Engine[P]) settle(ctx context.Context, in *Query, l string) (verdict, error) {
	p.c.Inc(cEndClaims)
	w, folder := p.past(l)
	if w == "" {
		var err error
		if w, _, err = p.confirm(ctx, l); err != nil {
			return ends, err
		}
		if w == "" {
			// Only a key that may be the run's own time's write follows
			// l: it cannot keep the chain going, but a service that still
			// ends the listing below it omits it.
			if y := p.youngPast(l); y != "" {
				return p.askAgain(ctx, in, l, y, false)
			}
			return ends, nil
		}
	}
	p.c.Inc(cEndContradicted)
	return p.askAgain(ctx, in, l, w, folder)
}

// askAgain settles a page that ended the listing after l while w, a key or
// folder past l, was seen: follow when keys follow l now, ends when nothing
// from before the run does, or the omission. Its invariants:
//
//   - a request asked again (follows) counts against the witness only if
//     the witness existed when it was asked: each is preceded by exists,
//     and the omission is endTries of them that the witness, asked about
//     once more, outlived;
//   - a witness found gone (end_check.raced_gone) is replaced by a key the
//     ladder finds from before the run, which existed through every
//     request asked so far and keeps their count, or else by a young key
//     past l (as in settle: the greatest the run listed; where that is the
//     witness just found gone, the greatest the ladder listed), which may
//     have been written after them, so the count starts again; with
//     neither, the claim ends;
//   - a witness is replaced at most endTries times: the next found gone
//     ends the check (end_check.gone_again) as the ladder leaves the claim:
//     follow when it found a key from before the run, else ends (young
//     keys are not owed, and a writer is not chased).
//
// So the check asks at most endTries requests again for each witness and
// ends after at most endTries+1 witnesses.
func (p *Engine[P]) askAgain(ctx context.Context, in *Query, l, w string, folder bool) (verdict, error) {
	wait := requeueBase
	asked, replaced := 0, 0
	for first := true; ; first = false {
		if !first {
			if err := RequeueBackoff(ctx, &wait); err != nil {
				return ends, err
			}
		}
		there, young, err := p.exists(ctx, w)
		if err != nil {
			return ends, err
		}
		if !there {
			// Deleted meanwhile (or written since the run started): the
			// greatest witness is never lowered, so the claim is not taken
			// on its word: the ladder asks whether anything else follows.
			p.c.Inc(cEndRacedGone)
			gone := w
			k, fresh, err := p.confirm(ctx, l)
			if err != nil {
				return ends, err
			}
			before := k != "" // from before the run
			if !before {
				if k = p.youngPast(l); k == gone {
					k = fresh
				}
				if k == "" || k == gone {
					return ends, nil
				}
			}
			if replaced == endTries {
				p.c.Inc(cEndGoneAgain)
				if before {
					return follow, nil
				}
				return ends, nil
			}
			replaced++
			if !before {
				asked = 0
			}
			w, folder = k, false
			continue
		}
		if asked == endTries {
			p.c.Inc(cEndOmitted)
			kind := "key"
			if folder {
				kind = "folder"
			}
			return ends, source.Omitted(fmt.Errorf("list %s: the service ended the listing after %q (prefix %q, start-after %q, max-keys %d), "+
				"but the %s %q after it exists, and %d requests asked again ended the listing before it too: the service omitted keys "+
				"(a known S3-compatible-store fault; swath diag list --sequential lists with the service's own continuation tokens)",
				p.d.Target, l, in.Prefix, in.After, in.Max, kind, w, endTries))
		}
		asked++
		p.c.Inc(cEndAskedAgain)
		if young {
			p.c.Inc(cEndYoung)
		}
		v, answered, err := p.follows(ctx, in, l, w, young)
		if err != nil {
			return ends, err
		}
		if answered {
			if v == follow {
				p.c.Inc(cEndRacedNew)
			}
			return v, nil
		}
	}
}

// wholeGroup confirms, in group mode, a claim after l that stands (ends):
// a store that ends a listing early may have cut l's versions, the last
// key of the page, with no key after l to contradict the claim. A store
// lists a key's versions in one order (S3: newest first) and an early page
// is a prefix of that listing, so the chain's rows of l are a prefix of
// l's versions and a cut takes a tail. When the chain holds rows of l
// (anchor: g, the page's rows and c, its last emitted key), l's versions
// are listed by l's own prefix with no start-after (the shape those
// services answer whole, as exists), as far as they go (a key that extends
// l ends them), and the chain's last row of l is looked for among them: a
// version after it is a cut (end_check.groups_cut), answered as keys
// following l: follow, and l is listed again whole (regroup), or the run
// stops where it cannot be (cut). A version written since the chain listed
// l comes before that row, and one deleted is not looked for, so neither
// is a cut, whatever time it carries; that row itself gone cannot be told
// from a cut, and is answered as one (end_check.group_anchor_gone). On a
// correct store it costs one request a claim, more where l has more
// versions than a page (end_check.group_requests). The loop ends on any
// answer: a page returns when it holds a key other than l, is the last, or
// holds a version after the chain's last; else it is a truncated page of l
// alone, which list's chain check (observe) refuses when its token is
// missing or repeats one within the token window, as for the chain's own
// open group. Its pages count as progress for the watchdog as far as the
// rows of l the chain itself listed (chainState.vouched), so a correct
// store's key of any length is confirmed; past them, a service that sends
// fresh tokens with versions of l forever is followed as the chain's own
// group would be, until the command's watchdog stops the run as stuck.
func (p *Engine[P]) wholeGroup(ctx context.Context, g *groups[P], rows []schema.Row[P], c, l string) (verdict, error) {
	id, n, ok := p.anchor(g, rows, c, l)
	if !ok {
		return ends, nil
	}
	p.c.Inc(cEndGroupChecks)
	q := &Query{Prefix: l, Max: p.opt.PageSize, chain: &chainState{vouched: n}}
	found := false
	for {
		p.c.Inc(cEndGroupRequests)
		out, err := p.list(ctx, q)
		if err != nil {
			return ends, err
		}
		i := 0
		for ; i < len(out.Rows) && out.Rows[i].Key == l; i++ {
			if found {
				p.c.Inc(cEndGroupsCut)
				return follow, nil
			}
			found = p.d.GroupID(&out.Rows[i].Data) == id
		}
		if i < len(out.Rows) || !out.Truncated {
			if !found {
				p.c.Inc(cEndGroupAnchorGone)
				return follow, nil
			}
			return ends, nil
		}
		q.Token = out.Token
	}
}

// unconfirmed stops a run whose claim after l more than youngPages pages
// of young keys stand behind, settling neither it nor an older key, a
// second time on its range (or on a chain that cannot list on): no
// omission is known, and the end is not certified either.
func (p *Engine[P]) unconfirmed(in *Query, l string) error {
	p.c.Inc(cEndUnconfirmed)
	return source.Omitted(fmt.Errorf("list %s: the service ended the listing after %q (prefix %q, start-after %q, max-keys %d), and more "+
		"than %d pages of keys modified since the run started (less a minute) lie after it, before any key from before the run or the "+
		"key the run saw past it: the end of the listing could not be confirmed, and no keys are known to be omitted (list again once "+
		"the writes settle)", p.d.Target, l, in.Prefix, in.After, in.Max, youngPages))
}

// stalled is the omission of a service that keeps ending a chain's listing
// early, the chain listing nothing between, the last time with an empty
// final page after l while asking again lists keys after l.
func (p *Engine[P]) stalled(in *Query, l string) error {
	p.c.Inc(cEndOmitted)
	return source.Omitted(fmt.Errorf("list %s: the service ended the listing early %d times in a row, nothing listed between, the last time "+
		"after %q (prefix %q, max-keys %d), while asking again listed keys after it: the service omitted keys (a known S3-compatible-store "+
		"fault; swath diag list --sequential lists with the service's own continuation tokens)", p.d.Target, endTries+1, l, in.Prefix, in.Max))
}

// cutAgain is the omission of a service that keeps ending a range's
// listing early, the range listing nothing between, the last time inside
// the versions of key, which the range would list again whole after after
// (regroup).
func (p *Engine[P]) cutAgain(in *Query, key, after string) error {
	p.c.Inc(cEndCutAgain)
	return source.Omitted(fmt.Errorf("list %s: the service ended the listing early %d times in a row, nothing listed between, the last time "+
		"inside the entries of %q (prefix %q, max-keys %d), listed again after %q, while more of its entries, or keys after it, exist: the "+
		"service omitted keys (a known S3-compatible-store fault; swath diag list --sequential lists with the service's own continuation "+
		"tokens)", p.d.Target, endTries+1, key, in.Prefix, in.Max, after))
}

// cut is the omission of a service that called a page final after l, a
// key whose versions the chain has emitted (group mode: the open group of
// a range, or a sequential chain's page) and the service may have cut,
// while keys follow or l's versions were found cut (wholeGroup): l cannot
// be listed again whole, nor continued after.
func (p *Engine[P]) cut(in *Query, l string) error {
	p.c.Inc(cEndCutEmitted)
	return source.Omitted(fmt.Errorf("list %s: the service ended the listing after %q (prefix %q, max-keys %d), whose entries were "+
		"listed and may have been cut, while keys follow it or more of its entries exist: the service omitted keys (a known "+
		"S3-compatible-store fault; list it again, rather than resume it; swath diag list --sequential lists with the service's own "+
		"continuation tokens)",
		p.d.Target, l, in.Prefix, in.Max))
}

// follows asks the claim again: whether the chain after l, with the
// claim's page size, lists a key from before the run after l (listAfter),
// or, for a witness from before the run, a page of later keys that more
// follow (one may be): follow. Keys written since the run started alone, on
// a final page, are no answer (answered false): the witness w was not among
// them, so the service still omits it. For a young witness, which never
// keeps a chain going, an answer that lists keys up to w, or a page of
// them that more follow, settles the claim: ends (it may have been true
// when it was made).
func (p *Engine[P]) follows(ctx context.Context, in *Query, l, w string, young bool) (v verdict, answered bool, err error) {
	out, err := p.listAfter(ctx, in, l)
	if err != nil {
		return ends, false, err
	}
	for i := range out.Rows {
		if p.old(&out.Rows[i]) {
			return follow, true, nil
		}
	}
	if len(out.Rows) == 0 {
		return ends, false, nil
	}
	if !young {
		if out.Truncated {
			return follow, true, nil
		}
		p.c.Inc(cEndNewWrites)
		return ends, false, nil
	}
	// Young keys first may hide older ones behind them: the pages are
	// followed to an older key or to w (readOn).
	q := &Query{Prefix: in.Prefix, After: p.safeStart(l), Max: in.Max}
	k, reached, err := p.readOn(ctx, searchFollows, q, out, func(pg *Page[P]) bool {
		n := len(pg.Rows)
		return n > 0 && pg.Rows[n-1].Key >= w
	})
	switch {
	case err != nil:
		return ends, false, err
	case k != "":
		return follow, true, nil
	case reached:
		p.c.Inc(cEndYoungSettled)
		return ends, true, nil
	}
	p.c.Inc(cEndNewWrites)
	return ends, false, nil
}

// readOn reads a chain on past young keys from out, its first page (q is
// the chain's request, which sends out's token next): the first key from
// before the run on out or on the pages after it, as far as youngPages
// pages after out (end_check.young_pages; an empty page that continues is
// followed within list, as on every path, and not counted: it holds no
// write to chase); "" when the chain ends first, or
// when reach (nil: never) accepts a page first (reached). Past the bound it
// is errYoung (s's end_check.ran_out_* counter): whether an older key
// follows is not known.
func (p *Engine[P]) readOn(ctx context.Context, s search, q *Query, out *Page[P], reach func(*Page[P]) bool) (key string, reached bool, err error) {
	for i := 0; ; i++ {
		for j := range out.Rows {
			if p.old(&out.Rows[j]) {
				return strings.Clone(out.Rows[j].Key), false, nil
			}
		}
		if reach != nil && reach(out) {
			return "", true, nil
		}
		if !out.Truncated || out.Token == "" {
			return "", false, nil
		}
		if i == youngPages {
			p.c.Inc(ranOutBy[s])
			return "", false, errYoung
		}
		q.Token = out.Token
		p.c.Inc(cEndYoungPages)
		if out, err = p.list(ctx, q); err != nil {
			return "", false, err
		}
	}
}

// listAfter lists the first page of the chain after l in in's scope, with
// in's page size: every row on it is above l, and its token continues the
// chain. It is the only way the end check starts a chain after a key the
// service listed. When the provider refuses l as a start bound (S3 refuses
// control characters) the chain starts after l's longest accepted prefix
// and the keys up to l are dropped, as a resume drops them; those pages
// must ascend and their tokens make progress (a token cycle, or a key at
// or below the last, is a broken listing), however many there are; in
// group mode a dropped key repeats once per version, so a key equal to the
// last dropped one is its next version. On the chain that starts after l
// itself, a key at or below l is a broken listing too: a service that kept
// answering with l would otherwise be asked forever.
func (p *Engine[P]) listAfter(ctx context.Context, in *Query, l string) (*Page[P], error) {
	q := &Query{Prefix: in.Prefix, After: p.safeStart(l), Max: in.Max}
	prev, dropped := q.After, false // dropped: prev is a key listed, not the bound
	var tokens *TokenWindow
	for {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		out, err := p.list(ctx, q)
		if err != nil {
			return nil, err
		}
		n := 0
		for ; n < len(out.Rows) && out.Rows[n].Key <= l; n++ {
			k := out.Rows[n].Key
			if q.After == l || k < prev || k == prev && !(p.d.Groups && dropped) {
				return nil, fmt.Errorf("%w: a page asked after %q listed %q after %q", p.d.invalid(), l, k, prev)
			}
			prev, dropped = k, true
		}
		if n > 0 {
			p.c.Add(cOverfetchKeys, int64(n))
		}
		if n < len(out.Rows) || !out.Truncated {
			out.Rows = out.Rows[n:]
			return out, nil
		}
		if out.Token == "" {
			return nil, fmt.Errorf("%w: truncated page without a continuation token", p.d.invalid())
		}
		if tokens == nil {
			tokens = NewTokenWindow(q.Token)
		}
		if !tokens.Add(out.Token) {
			return nil, fmt.Errorf("%w: the pages up to %q after %q make no progress", p.d.invalid(), l, q.After)
		}
		q.Token = out.Token
	}
}

// exists: a key at or under w is listed by a request with prefix w that
// sends no start-after (the shape the services that omit keys after a
// start-after answer whole); young when that key was modified since the
// run started (less a minute) and no older row follows it under w (a
// key's older version, a folder's older key; older, whose errYoung leaves
// it unknown). w lies in the scope: every witness was listed under it.
func (p *Engine[P]) exists(ctx context.Context, w string) (there, young bool, err error) {
	p.c.Inc(cEndWitnessChecks)
	out, err := p.list(ctx, &Query{Prefix: w, Max: 1})
	if err != nil || len(out.Rows) == 0 {
		return false, false, err
	}
	if p.old(&out.Rows[0]) || !out.Truncated {
		return true, !p.old(&out.Rows[0]), nil
	}
	k, err := p.older(ctx, searchExists, w, "")
	return true, k == "", err
}

// older is the first key from before the run under prefix after after,
// listed in pages of the page size as far as youngPages pages after the
// first (the rows up to a refused after dropped, listAfter; readOn), or ""
// when the listing ends with none: young keys first must not hide an older
// one behind them. Past the bound it is errYoung: none older is not known.
func (p *Engine[P]) older(ctx context.Context, s search, prefix, after string) (string, error) {
	out, err := p.listAfter(ctx, &Query{Prefix: prefix, Max: p.opt.PageSize}, after)
	if err != nil {
		return "", err
	}
	k, _, err := p.readOn(ctx, s, &Query{Prefix: prefix, After: p.safeStart(after), Max: p.opt.PageSize}, out, nil)
	return k, err
}

// confirm asks whether any key from before the run follows l in the scope,
// for a claim no witness contradicts: the key found, or "" when none
// follows, and then young, the greatest key past l the ladder listed (""
// when the floor or another claim's ladder answered instead). The ladder
// asks, with max-keys 1 and in one round trip, the folder of l after l,
// then each folder above it up to the scope after its child folder (the
// child's name and '0', the byte after '/'), and the keys under that name
// and '0' itself. No request starts after a key below a folder of its
// prefix, the shape that omits keys, nor after a bound the provider
// refuses (listAfter, with a page of keys to drop).
func (p *Engine[P]) confirm(ctx context.Context, l string) (key, young string, err error) {
	for {
		if f := p.seen.floor.Load(); f != nil && l >= *f {
			p.c.Inc(cEndFloor)
			return "", "", nil
		}
		// A ladder in flight from at or below l answers for l too: the
		// ranges above the scope's last key end together, and one ladder
		// covers them all. Its key found past l is l's witness; past it
		// only, or its failure, leaves l its own ladder.
		p.seen.mu.Lock()
		// The floor again, under the lock: a ladder that ended since the
		// first look set it, and its flight is gone.
		if f := p.seen.floor.Load(); f != nil && l >= *f {
			p.seen.mu.Unlock()
			p.c.Inc(cEndFloor)
			return "", "", nil
		}
		var wait *flight
		for _, f := range p.seen.flights {
			if f.l <= l && (wait == nil || f.l > wait.l) {
				wait = f
			}
		}
		if wait == nil {
			break
		}
		p.seen.mu.Unlock()
		p.c.Inc(cEndLadderWaits)
		select {
		case <-wait.done:
		case <-ctx.Done():
			return "", "", context.Cause(ctx)
		}
		if wait.err == nil && wait.found > l {
			return wait.found, "", nil
		}
		if wait.err != nil || wait.found != "" {
			p.seen.mu.Lock()
			break
		}
	}
	f := &flight{l: l, done: make(chan struct{})}
	p.seen.flights = append(p.seen.flights, f)
	p.seen.mu.Unlock()
	defer func() {
		p.seen.mu.Lock()
		p.seen.flights = slices.DeleteFunc(p.seen.flights, func(x *flight) bool { return x == f })
		p.seen.mu.Unlock()
		close(f.done)
	}()
	f.found, young, f.err = p.climb(ctx, l)
	return f.found, young, f.err
}

// flight is a ladder in flight: its claim, and when done the key it found
// past it ("" for none) or its error.
type flight struct {
	l, found string
	err      error
	done     chan struct{}
}

// climb runs the ladder for a claim after l (confirm): the key from
// before the run it found, else the greatest young key a step listed first.
func (p *Engine[P]) climb(ctx context.Context, l string) (key, young string, err error) {
	steps := ladder(l, p.opt.Prefix)
	p.c.Inc(cEndLadders)
	p.c.Add(cEndLadderRequests, int64(len(steps)))
	found, firsts := make([]string, len(steps)), make([]string, len(steps))
	errs := make([]error, len(steps))
	var wg sync.WaitGroup
	for i := range steps {
		wg.Go(func() {
			q := &steps[i]
			var out *Page[P]
			var err error
			if q.After != "" && !p.safe(q.After) {
				// A refused bound: after its accepted prefix, a page at a
				// time, the keys up to it dropped.
				out, err = p.listAfter(ctx, &Query{Prefix: q.Prefix, Max: p.opt.PageSize}, q.After)
			} else {
				out, err = p.list(ctx, q)
			}
			if err == nil && len(out.Rows) > 0 {
				if p.old(&out.Rows[0]) {
					found[i] = strings.Clone(out.Rows[0].Key)
				} else {
					// A young key is a witness, which never keeps a chain
					// going (checkEnd), and may hide an older one.
					raise(&p.seen.young, out.Rows[0].Key)
					firsts[i] = strings.Clone(out.Rows[0].Key)
					found[i], err = p.older(ctx, searchLadder, q.Prefix, q.After)
				}
			}
			errs[i] = err
		})
	}
	wg.Wait()
	// A step past young keys unsettled (errYoung) leaves the claim
	// unconfirmed unless another step found a key: never a floor.
	unsettled := slices.Contains(errs, errYoung)
	if err := errors.Join(slices.DeleteFunc(errs, func(e error) bool { return e == errYoung })...); err != nil {
		return "", "", err
	}
	for _, k := range found {
		if k > l {
			p.c.Inc(cEndLadderFound)
			return k, "", nil
		}
	}
	if unsettled {
		return "", "", errYoung
	}
	lower(&p.seen.floor, l)
	return "", slices.Max(firsts), nil
}

// ladder is confirm's requests for a claim after l in the scope prefix.
func ladder(l, prefix string) []Query {
	j := strings.LastIndexByte(l, '/')
	if j < len(prefix) {
		return []Query{{Prefix: prefix, After: l, Max: 1}}
	}
	folder := l[:j+1]
	steps := []Query{{Prefix: folder, After: l, Max: 1}}
	for len(folder) > len(prefix) {
		name := folder[:len(folder)-1]
		parent := prefix
		if k := strings.LastIndexByte(name, '/'); k >= len(prefix) {
			parent = name[:k+1]
		}
		steps = append(steps, Query{Prefix: parent, After: name + "0", Max: 1}, Query{Prefix: name + "0", Max: 1})
		folder = parent
	}
	return steps
}

// lower sets *w to s when s is less (or *w is unset).
func lower(w *atomic.Pointer[string], s string) {
	for {
		cur := w.Load()
		if cur != nil && s >= *cur {
			return
		}
		v := strings.Clone(s)
		if w.CompareAndSwap(cur, &v) {
			return
		}
	}
}
