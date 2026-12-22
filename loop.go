package toggler

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/open-feature/go-sdk/openfeature"
)

const (
	// Retry delays after a failed fetch or stream connection (SPEC §7.2.3).
	minBackoff = time.Second
	maxBackoff = time.Minute
	// rejectedRetry is how often a rejected SDK key is tried again (SPEC §7.2.8).
	rejectedRetry = 5 * time.Minute
	// Streaming (SPEC §7.2.4): reconnect after streamIdle without an event or
	// heartbeat; after maxStreamFailures failed connections in a row, poll
	// and try the stream again every streamRetry.
	streamIdle        = time.Minute
	maxStreamFailures = 3
	streamRetry       = 5 * time.Minute
)

// status is what the provider's events have reported so far.
type status int

const (
	noSnapshot  status = iota
	serving            // READY
	stale              // no successful fetch for staleAfter
	keyRejected        // the server answered 401
)

// loop keeps the snapshot up to date. Its fields belong to its goroutine.
type loop struct {
	client         *client
	current        *atomic.Pointer[snapshot]
	events         chan<- openfeature.Event
	log            *slog.Logger
	mode           Mode
	pollInterval   time.Duration
	staleAfter     time.Duration
	requestTimeout time.Duration

	// first receives the outcome of the first attempt, which Init returns;
	// nil once sent, or when Init doesn't wait (a bootstrap). Until then Init's
	// result reports READY or ERROR, so no event does.
	first chan<- error

	status         status
	failures       int  // failed fetches in a row
	rejected       bool // the last fetch or connection got a 401
	streamFailures int  // failed stream connections in a row
	streamed       bool // a stream has been open, so the next one resumes
	staleTimer     *time.Timer
}

func (l *loop) run(ctx context.Context) {
	l.staleTimer = time.NewTimer(l.staleAfter)
	defer l.staleTimer.Stop()
	if l.mode == ModeStreaming {
		l.runStreaming(ctx)
	} else {
		l.runPolling(ctx)
	}
}

func (l *loop) runPolling(ctx context.Context) {
	for {
		l.reportFirst(l.fetch(ctx))
		if !l.sleep(ctx, l.nextDelay()) {
			return
		}
	}
}

func (l *loop) runStreaming(ctx context.Context) {
	for {
		if l.streamFailures >= maxStreamFailures {
			l.log.Warn("the stream failed repeatedly; polling, and trying the stream again later",
				"failures", l.streamFailures, "retry_in", streamRetry)
			if !l.pollFor(ctx, streamRetry) {
				return
			}
		}
		l.stream(ctx)
		if !l.sleep(ctx, l.reconnectDelay()) {
			return
		}
	}
}

// pollFor polls until d has passed. It reports false if ctx ended.
func (l *loop) pollFor(ctx context.Context, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for {
		l.reportFirst(l.fetch(ctx))
		rest := time.Until(deadline)
		if rest <= 0 {
			return ctx.Err() == nil
		}
		if !l.sleep(ctx, min(l.nextDelay(), rest)) {
			return false
		}
	}
}

// sleep waits d, handling staleness meanwhile. It reports false if ctx ended.
func (l *loop) sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-l.staleTimer.C:
			l.goStale(ctx)
		case <-t.C:
			return true
		}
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
		l.failures++
		l.fail(res.err)
	default:
		l.succeed(ctx, res.snap)
	}
	return res.err
}

// stream opens the stream once and serves its events until it ends, goes
// quiet for streamIdle, or ctx ends.
func (l *loop) stream(ctx context.Context) {
	lastID := ""
	if cur := l.current.Load(); l.streamed && cur != nil {
		lastID = strconv.FormatInt(cur.version, 10)
	}
	body, res := l.client.openStream(ctx, lastID)
	switch {
	case ctx.Err() != nil:
		return
	case res.unauthorized:
		l.reject(ctx, res.err)
		l.reportFirst(res.err)
		return
	case res.err != nil:
		l.streamFailures++
		l.fail(res.err)
		l.reportFirst(res.err)
		return
	}
	l.streamed, l.streamFailures = true, 0
	l.succeed(ctx, nil) // the server is there and accepts the key

	sctx, cancel := context.WithCancel(ctx)
	events := make(chan sseEvent)
	var reader sync.WaitGroup
	reader.Go(func() { readEvents(sctx, body, events) })
	defer func() {
		cancel()
		_ = body.Close()
		reader.Wait()
	}()

	idle := time.NewTimer(streamIdle)
	defer idle.Stop()
	var firstWait <-chan time.Time // Init waits at most requestTimeout
	if l.first != nil {
		t := time.NewTimer(l.requestTimeout)
		defer t.Stop()
		firstWait = t.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.staleTimer.C:
			l.goStale(ctx)
		case <-firstWait:
			l.reportFirst(errors.New("no snapshot from the stream within the request timeout"))
		case <-idle.C:
			l.log.Warn("no event or heartbeat on the stream; reconnecting", "after", streamIdle)
			return
		case ev, ok := <-events:
			if !ok {
				l.log.Info("the stream ended; reconnecting")
				l.reportFirst(errors.New("the stream ended before the first snapshot"))
				return
			}
			idle.Reset(streamIdle)
			if ev.ping || ev.typ != "snapshot" {
				l.succeed(ctx, nil)
				continue
			}
			snap, err := parseSnapshot(ev.data)
			if err != nil {
				l.log.Error("the stream sent a snapshot that can't be read; reconnecting", "error", err)
				return
			}
			l.succeed(ctx, snap)
			l.reportFirst(nil)
		}
	}
}

// reportFirst gives Init the outcome of the first attempt, once.
func (l *loop) reportFirst(err error) {
	if l.first != nil {
		l.first <- err
		l.first = nil
	}
}

// succeed records a successful contact with the server: a fetch, a stream
// connection or a stream event. It serves the new snapshot, if any, and
// reports READY if that is news.
func (l *loop) succeed(ctx context.Context, next *snapshot) {
	l.failures, l.rejected = 0, false
	l.staleTimer.Reset(l.staleAfter)
	if next != nil {
		l.replace(ctx, next)
	}
	if l.status != serving && l.current.Load() != nil {
		l.status = serving
		if l.first == nil {
			l.emit(ctx, openfeature.ProviderReady, openfeature.ProviderEventDetails{})
		}
	}
}

// fail keeps the last snapshot; the caller counts the failure for backoff.
func (l *loop) fail(err error) {
	l.rejected = false
	if l.current.Load() == nil {
		l.log.Warn("no snapshot yet; retrying in the background", "error", err)
	} else {
		l.log.Warn("contacting the server failed; keeping the last snapshot", "error", err)
	}
}

// reject handles a 401: log it, report ERROR once, keep the last snapshot
// and retry every rejectedRetry.
func (l *loop) reject(ctx context.Context, err error) {
	l.rejected = true
	l.log.Error("the server rejected the SDK key; check it", "error", err, "retry_in", rejectedRetry)
	if l.status != keyRejected {
		l.status = keyRejected
		if l.first == nil {
			l.emit(ctx, openfeature.ProviderError, openfeature.ProviderEventDetails{Message: err.Error()})
		}
	}
}

func (l *loop) goStale(ctx context.Context) {
	if l.status == serving {
		l.status = stale
		l.log.Warn("no successful fetch for a while; serving the last snapshot", "after", l.staleAfter)
		l.emit(ctx, openfeature.ProviderStale, openfeature.ProviderEventDetails{})
	}
}

// nextDelay is the poll interval after a success, rejectedRetry after a 401,
// and backoff after other failures.
func (l *loop) nextDelay() time.Duration {
	switch {
	case l.rejected:
		return rejectedRetry
	case l.failures == 0:
		return l.pollInterval
	default:
		return backoff(l.failures)
	}
}

// reconnectDelay is how long to wait before the next stream connection.
func (l *loop) reconnectDelay() time.Duration {
	switch {
	case l.rejected:
		return rejectedRetry
	case l.streamFailures >= maxStreamFailures:
		return 0 // runStreaming polls instead
	default:
		return backoff(l.streamFailures + 1)
	}
}

// backoff is exponential with jitter, between minBackoff and maxBackoff:
// 1–2s after one failure, 2–4s after two, up to 30–60s.
func backoff(failures int) time.Duration {
	ceiling := maxBackoff
	if failures < 8 {
		ceiling = min(maxBackoff, 2*minBackoff<<(failures-1))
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
