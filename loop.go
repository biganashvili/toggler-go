package toggler

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/open-feature/go-sdk/openfeature"
)

// Retry delays after a failed fetch (SPEC §7.2.3).
const (
	minBackoff = time.Second
	maxBackoff = time.Minute
	// rejectedRetry is how often a rejected SDK key is tried again (SPEC §7.2.8).
	rejectedRetry = 5 * time.Minute
)

// status is the provider's status as its events have reported it.
type status int

const (
	notReady status = iota // no snapshot yet
	ready
	stale   // no successful fetch for StaleAfter
	errored // the server rejected the SDK key (401)
)

// loop keeps the snapshot up to date. Only its goroutine touches its fields,
// apart from first, which runs before the goroutine starts.
type loop struct {
	p        *Provider
	status   status
	failures int  // failed fetches in a row
	rejected bool // the last fetch got a 401
	fetchNow bool // fetch at once instead of after the first delay
	stale    *time.Timer
}

// first does the fetch Init waits for.
func (l *loop) first(ctx context.Context) error {
	res := l.p.client.fetch(ctx, "")
	if res.unauthorized {
		l.reject(ctx, res.err)
		return res.err
	}
	if res.err != nil {
		l.failures++
		l.p.log.Warn("toggler: no snapshot yet; retrying in the background", "error", res.err)
		return res.err
	}
	l.p.current.Store(res.snap)
	l.status = ready
	return nil
}

func (l *loop) run(ctx context.Context) {
	first := l.nextDelay()
	if l.fetchNow {
		first = 0
	}
	timer := time.NewTimer(first)
	defer timer.Stop()
	l.stale = time.NewTimer(l.p.opts.StaleAfter)
	defer l.stale.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.stale.C:
			if l.status == ready {
				l.status = stale
				l.p.log.Warn("toggler: no successful fetch for a while; serving the last snapshot", "after", l.p.opts.StaleAfter)
				l.p.emit(ctx, openfeature.Event{EventType: openfeature.ProviderStale})
			}
			continue
		case <-timer.C:
		}
		l.poll(ctx)
		timer.Reset(l.nextDelay())
	}
}

func (l *loop) poll(ctx context.Context) {
	etag := ""
	if cur := l.p.current.Load(); cur != nil {
		etag = cur.etag
	}
	res := l.p.client.fetch(ctx, etag)
	if ctx.Err() != nil {
		return
	}
	if res.unauthorized {
		l.reject(ctx, res.err)
		return
	}
	if res.err != nil {
		l.failures++
		l.p.log.Warn("toggler: fetching flags failed; keeping the last snapshot", "error", res.err)
		return
	}
	l.failures = 0
	l.rejected = false
	l.stale.Reset(l.p.opts.StaleAfter)
	if res.snap != nil {
		l.replace(ctx, res.snap)
	}
	if l.status != ready {
		l.status = ready
		l.p.emit(ctx, openfeature.Event{EventType: openfeature.ProviderReady})
	}
}

// reject handles a 401: log it, report ERROR once, keep the last snapshot
// and retry every rejectedRetry. Before Init returns, Init's error reports it.
func (l *loop) reject(ctx context.Context, err error) {
	l.rejected = true
	l.p.log.Error("toggler: the server rejected the SDK key; check it", "error", err, "retry_in", rejectedRetry)
	if l.status == ready || l.status == stale {
		l.status = errored
		l.p.emit(ctx, openfeature.Event{
			EventType:            openfeature.ProviderError,
			ProviderEventDetails: openfeature.ProviderEventDetails{Message: err.Error()},
		})
	}
}

// nextDelay is the poll interval after a success, rejectedRetry after a 401,
// and exponential backoff with jitter between minBackoff and maxBackoff after
// other failures.
func (l *loop) nextDelay() time.Duration {
	if l.rejected {
		return rejectedRetry
	}
	if l.failures == 0 {
		return l.p.opts.PollInterval
	}
	ceiling := maxBackoff
	if l.failures < 8 {
		ceiling = min(maxBackoff, 2*minBackoff<<(l.failures-1))
	}
	return ceiling/2 + rand.N(ceiling/2+1) //nolint:gosec // jitter needs no secure randomness
}

// replace serves a new snapshot, and names the flags it changed, if any.
func (l *loop) replace(ctx context.Context, next *snapshot) {
	old := l.p.current.Swap(next)
	if old == nil {
		return // the first snapshot makes the provider READY; it is no change
	}
	if keys := changedKeys(old, next); len(keys) > 0 {
		l.p.emit(ctx, openfeature.Event{
			EventType:            openfeature.ProviderConfigChange,
			ProviderEventDetails: openfeature.ProviderEventDetails{FlagChanges: keys},
		})
	}
}
