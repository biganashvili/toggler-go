package toggler_test

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"

	toggler "github.com/biganashvili/toggler-go"
	"github.com/open-feature/go-sdk/openfeature"
)

func TestStreamingServesAChangeAtOnceWithoutPolling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": false})
		a := start(t, srv, toggler.Options{Mode: toggler.ModeStreaming, PollInterval: 5 * time.Second})

		if a.initErr != nil || a.status() != openfeature.ReadyState {
			t.Fatalf("init: err %v, status %s; want READY from the stream's first snapshot", a.initErr, a.status())
		}
		if d := a.bool("new-checkout", true); d.Value != false || d.Reason != openfeature.StaticReason {
			t.Fatalf("got %+v, want false STATIC", d)
		}

		srv.serve(map[string]any{"new-checkout": true})
		synctest.Wait() // no time passes
		if d := a.bool("new-checkout", false); d.Value != true {
			t.Fatalf("got %+v right after the change was pushed, want true", d)
		}
		if changes := a.changeEvents(); len(changes) != 1 || !slices.Equal(changes[0], []string{"new-checkout"}) {
			t.Fatalf("change events %v, want one naming new-checkout", changes)
		}

		advance(10 * time.Minute)
		if n := len(srv.flagRequests()); n != 0 {
			t.Errorf("%d flag polls while streaming, want 0", n)
		}
		if got := srv.streamRequests(); len(got) != 1 || got[0] != "" {
			t.Errorf("stream requests %q, want one, without Last-Event-ID", got)
		}
		if a.status() != openfeature.ReadyState {
			t.Errorf("status %s after 10 minutes of pings, want READY (pings count as fresh)", a.status())
		}
	})
}

func TestADroppedStreamIsResumedWithLastEventID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": false}) // version 2
		a := start(t, srv, toggler.Options{Mode: toggler.ModeStreaming})

		srv.dropStreams()
		advance(2 * time.Second)
		if got := srv.streamRequests(); !slices.Equal(got, []string{"", "2"}) {
			t.Fatalf("stream requests' Last-Event-ID %q, want a first without and a resume from 2", got)
		}
		if n := a.eventCount(openfeature.ProviderConfigChange); n != 0 {
			t.Fatalf("%d change events after resuming at the same version, want 0", n)
		}

		srv.serve(map[string]any{"new-checkout": true})
		synctest.Wait()
		if d := a.bool("new-checkout", false); d.Value != true {
			t.Fatalf("got %+v from the resumed stream, want true", d)
		}
	})
}

func TestAStreamWithNoEventOrHeartbeatForAMinuteIsReopened(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": false})
		srv.setPingEvery(0) // a stream a proxy silently cut
		_ = start(t, srv, toggler.Options{Mode: toggler.ModeStreaming})

		advance(time.Minute - time.Second)
		if n := len(srv.streamRequests()); n != 1 {
			t.Fatalf("%d stream requests before a quiet minute passed, want 1", n)
		}
		advance(3 * time.Second) // reconnects 1–2s after giving up
		if n := len(srv.streamRequests()); n != 2 {
			t.Fatalf("%d stream requests after a quiet minute, want 2", n)
		}
	})
}

func TestThreeFailedReconnectsFallBackToPollingAndRetryTheStreamEveryFiveMinutes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": false})
		a := start(t, srv, toggler.Options{Mode: toggler.ModeStreaming, PollInterval: 5 * time.Second})

		srv.refuseStreams(true)
		srv.dropStreams()
		dropped := time.Now()
		advance(30 * time.Second)
		reconnects := srv.pathTimes("/sdk/v1/stream")
		if len(reconnects) != 4 {
			t.Fatalf("%d stream requests, want 4: the first and three failed reconnects", len(reconnects))
		}
		for i, want := range [][2]time.Duration{{time.Second, 2 * time.Second}, {2 * time.Second, 4 * time.Second}, {4 * time.Second, 8 * time.Second}} {
			prev := dropped
			if i > 0 {
				prev = reconnects[i]
			}
			if g := reconnects[i+1].Sub(prev); g < want[0] || g > want[1] {
				t.Errorf("reconnect %d came after %s, want %s to %s", i+1, g, want[0], want[1])
			}
		}
		polls := srv.pathTimes("/sdk/v1/flags") // reconnects take up to 14s; then polls
		if len(polls) < 3 {
			t.Fatalf("%d flag polls after falling back, want polling every 5s", len(polls))
		}
		for i := 1; i < len(polls); i++ {
			if g := polls[i].Sub(polls[i-1]); g != 5*time.Second {
				t.Errorf("poll %d came %s after the one before, want 5s", i, g)
			}
		}
		srv.serve(map[string]any{"new-checkout": true})
		advance(5 * time.Second)
		if d := a.bool("new-checkout", false); d.Value != true {
			t.Fatalf("got %+v within a poll interval of falling back, want true", d)
		}

		advance(10 * time.Minute)
		times := srv.pathTimes("/sdk/v1/stream")
		if len(times) != 6 {
			t.Fatalf("%d stream requests after 10 more minutes, want 6: a retry every 5 minutes", len(times))
		}
		if g := times[5].Sub(times[4]); g < 5*time.Minute || g > 5*time.Minute+5*time.Second {
			t.Errorf("stream retries %s apart, want 5 minutes", g)
		}

		srv.refuseStreams(false)
		advance(5 * time.Minute) // the next retry succeeds
		pollsBefore := len(srv.flagRequests())
		advance(10 * time.Minute)
		if n := len(srv.flagRequests()) - pollsBefore; n != 0 {
			t.Errorf("%d flag polls once streaming again, want 0", n)
		}
		if a.status() != openfeature.ReadyState || a.eventCount(openfeature.ProviderStale) != 0 {
			t.Errorf("status %s, %d PROVIDER_STALE; want READY throughout", a.status(), a.eventCount(openfeature.ProviderStale))
		}
	})
}

func TestARejectedKeyOnTheStreamIsAnErrorRetriedEveryFiveMinutes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{Mode: toggler.ModeStreaming})

		srv.setMode(unauthorized)
		srv.dropStreams()
		advance(2 * time.Second)
		if a.status() != openfeature.ErrorState || a.eventCount(openfeature.ProviderError) != 1 {
			t.Fatalf("status %s, %d PROVIDER_ERROR; want ERROR and 1", a.status(), a.eventCount(openfeature.ProviderError))
		}
		if d := a.bool("new-checkout", false); d.Value != true {
			t.Fatalf("got %+v, want the last value", d)
		}
		advance(11 * time.Minute)
		times := srv.pathTimes("/sdk/v1/stream")
		if len(times) != 4 {
			t.Fatalf("%d stream requests, want 4: the first, the rejected one, two retries", len(times))
		}
		for i := 2; i < len(times); i++ {
			if g := times[i].Sub(times[i-1]); g != 5*time.Minute {
				t.Errorf("retry %d came %s after the one before, want 5m", i-1, g)
			}
		}
		if n := len(srv.flagRequests()); n != 0 {
			t.Errorf("%d flag polls, want 0: a rejected key is no reason to poll", n)
		}

		srv.setPingEvery(0) // READY must come from the accepted connection itself
		srv.setMode(up)
		advance(5 * time.Minute)
		if a.status() != openfeature.ReadyState {
			t.Fatalf("status %s once the key is accepted, want READY", a.status())
		}
	})
}

func TestAStreamingColdStartWithNoServerRecoversByItself(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		srv.setMode(down)
		a := start(t, srv, toggler.Options{Mode: toggler.ModeStreaming})

		if a.initErr == nil || a.status() != openfeature.ErrorState {
			t.Fatalf("init: err %v, status %s; want an error and ERROR", a.initErr, a.status())
		}
		srv.setMode(up)
		advance(time.Minute)
		if a.status() != openfeature.ReadyState || a.eventCount(openfeature.ProviderReady) != 1 {
			t.Fatalf("status %s, %d PROVIDER_READY; want READY and 1", a.status(), a.eventCount(openfeature.ProviderReady))
		}
		if d := a.bool("new-checkout", false); d.Value != true {
			t.Fatalf("got %+v, want true", d)
		}
	})
}

func TestAnUnknownModeIsRefused(t *testing.T) {
	_, err := toggler.New(toggler.Options{BaseURL: "http://toggler.test", SDKKey: testKey, Mode: "push"})
	if err == nil {
		t.Fatal("New accepted mode push")
	}
}

func TestOnlyFailuresInARowCountTowardsFallingBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": false})
		_ = start(t, srv, toggler.Options{Mode: toggler.ModeStreaming, PollInterval: 5 * time.Second})

		failTwice := func() {
			t.Helper()
			before := len(srv.streamRequests())
			srv.refuseStreams(true)
			srv.dropStreams()
			for i := 0; len(srv.streamRequests()) < before+2 && i < 60; i++ {
				advance(time.Second)
			}
			srv.refuseStreams(false)
			advance(10 * time.Second) // the next reconnect succeeds
		}
		failTwice()
		failTwice()
		if n := len(srv.flagRequests()); n != 0 {
			t.Fatalf("%d flag polls after two failures, a success and two more, want 0", n)
		}
	})
}

func TestTheFirstStreamDoesNotResumeFromABootstrap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"banner-text": "Hi"}) // version 2
		// A bootstrap from elsewhere that happens to have the same version.
		a := start(t, srv, toggler.Options{Mode: toggler.ModeStreaming, Bootstrap: snapshotJSON(2, map[string]any{"banner-text": "Hello"})})

		synctest.Wait()
		if d := a.string("banner-text", ""); d.Value != "Hi" {
			t.Fatalf("got %+v, want the server's value: the first connection must not send Last-Event-ID", d)
		}
	})
}

func TestInitGivesUpOnAStreamWithoutASnapshotAfterTheRequestTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		srv.withhold = true
		begun := time.Now()
		a := start(t, srv, toggler.Options{Mode: toggler.ModeStreaming, RequestTimeout: 3 * time.Second})

		if took := time.Since(begun); a.initErr == nil || took != 3*time.Second {
			t.Fatalf("Init returned %v after %s, want an error after the 3s request timeout", a.initErr, took)
		}
		if a.status() != openfeature.ErrorState {
			t.Fatalf("status %s, want ERROR", a.status())
		}
	})
}

func TestInitWaitsAtMostTheRequestTimeoutInAll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		srv.withhold = true
		srv.headerDelay = 2 * time.Second // the answer takes 2s, then no snapshot
		begun := time.Now()
		a := start(t, srv, toggler.Options{Mode: toggler.ModeStreaming, RequestTimeout: 3 * time.Second})

		if took := time.Since(begun); a.initErr == nil || took != 3*time.Second {
			t.Fatalf("Init returned %v after %s, want an error after 3s in all", a.initErr, took)
		}
	})
}

func TestInitGivesUpOnAStreamWhoseSnapshotCantBeRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		srv.garble = true
		begun := time.Now()
		a := start(t, srv, toggler.Options{Mode: toggler.ModeStreaming, RequestTimeout: 3 * time.Second})

		if took := time.Since(begun); a.initErr == nil || took > 3*time.Second {
			t.Fatalf("Init returned %v after %s, want an error within 3s", a.initErr, took)
		}
		if !a.logged("can't be read") {
			t.Errorf("the unreadable snapshot was not logged:\n%s", a.logs)
		}
		advance(3 * time.Second)
		if n := len(srv.streamRequests()); n < 2 {
			t.Errorf("%d stream requests, want a reconnect after the unreadable snapshot", n)
		}
	})
}
