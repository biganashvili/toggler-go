package toggler

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync/atomic"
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

// status is what the provider's events have reported so far.
type status int

const (
	noSnapshot  status = iota
	serving            // READY
	stale              // no successful fetch for staleAfter
	keyRejected        // the server answered 401
)

// loop keeps the snapshot up to date. Its fields belong to one goroutine:
// Init's, during the first fetch, then the loop's.
type loop struct {
	client       *client
	current      *atomic.Pointer[snapshot]
	events       chan<- openfeature.Event
	log          *slog.Logger
	pollInterval time.Duration
	staleAfter   time.Duration

	status       status
	initializing bool // Init's own result reports READY or ERROR, not an event
	failures     int  // failed fetches in a row
	rejected     bool // the last fetch got a 401
	staleTimer   *time.Timer
}

// first does the fetch Init waits for.
func (l *loop) first(ctx context.Context) error {
	l.initializing = true
	defer func() { l.initializing = false }()
	return l.fetch(ctx)
}

// run fetches until ctx ends: at once if fetchNow, else after the first delay.
func (l *loop) run(ctx context.Context, fetchNow bool) {
	delay := l.nextDelay()
	if fetchNow {
		delay = 0
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	l.staleTimer = time.NewTimer(l.staleAfter)
	defer l.staleTimer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.staleTimer.C:
			if l.status == serving {
				l.status = stale
				l.log.Warn("no successful fetch for a while; serving the last snapshot", "after", l.staleAfter)
				l.emit(ctx, openfeature.ProviderStale, openfeature.ProviderEventDetails{})
			}
			continue
		case <-timer.C:
		}
		_ = l.fetch(ctx)
		timer.Reset(l.nextDelay())
	}
}

// fetch fetches the snapshot once and acts on the outcome.
func (l *loop) fetch(ctx context.Context) error {
	etag := ""
	if cur := l.current.Load(); cur != nil {
		etag = cur.etag
	}
	res := l.client.fetch(ctx, etag)
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case res.unauthorized:
		l.reject(ctx, res.err)
	case res.err != nil:
		l.fail(res.err)
	default:
		l.succeed(ctx, res.snap)
	}
	return res.err
}

// succeed serves a new snapshot, if the fetch brought one, and reports READY
// if that is news.
func (l *loop) succeed(ctx context.Context, next *snapshot) {
	l.failures, l.rejected = 0, false
	if l.staleTimer != nil {
		l.staleTimer.Reset(l.staleAfter)
	}
	if next != nil {
		l.replace(ctx, next)
	}
	if l.status != serving {
		l.status = serving
		if !l.initializing {
			l.emit(ctx, openfeature.ProviderReady, openfeature.ProviderEventDetails{})
		}
	}
}

// fail keeps the last snapshot and backs off.
func (l *loop) fail(err error) {
	l.failures++
	l.rejected = false
	if l.current.Load() == nil {
		l.log.Warn("no snapshot yet; retrying in the background", "error", err)
	} else {
		l.log.Warn("fetching flags failed; keeping the last snapshot", "error", err)
	}
}

// reject handles a 401: log it, report ERROR once, keep the last snapshot
// and retry every rejectedRetry.
func (l *loop) reject(ctx context.Context, err error) {
	l.rejected = true
	l.log.Error("the server rejected the SDK key; check it", "error", err, "retry_in", rejectedRetry)
	if l.status != keyRejected {
		l.status = keyRejected
		if !l.initializing {
			l.emit(ctx, openfeature.ProviderError, openfeature.ProviderEventDetails{Message: err.Error()})
		}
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
		return l.pollInterval
	}
	ceiling := maxBackoff
	if l.failures < 8 {
		ceiling = min(maxBackoff, 2*minBackoff<<(l.failures-1))
	}
	return ceiling/2 + rand.N(ceiling/2+1) //nolint:gosec // jitter needs no secure randomness
}

// replace serves a new snapshot, and names the flags it changed, if any.
func (l *loop) replace(ctx context.Context, next *snapshot) {
	old := l.current.Swap(next)
	if old == nil {
		return // the first snapshot makes the provider READY; it is no change
	}
	if keys := changedKeys(old, next); len(keys) > 0 {
		l.emit(ctx, openfeature.ProviderConfigChange, openfeature.ProviderEventDetails{FlagChanges: keys})
	}
}

// emit sends an event to OpenFeature unless the provider is shutting down.
func (l *loop) emit(ctx context.Context, typ openfeature.EventType, details openfeature.ProviderEventDetails) {
	select {
	case l.events <- openfeature.Event{ProviderName: providerName, EventType: typ, ProviderEventDetails: details}:
	case <-ctx.Done():
	}
}
