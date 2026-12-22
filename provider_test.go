package toggler_test

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	toggler "github.com/biganashvili/toggler-go"
	"github.com/open-feature/go-sdk/openfeature"
)

func TestServesAPolledFlagValue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{})

		if a.initErr != nil {
			t.Fatalf("init: %v", a.initErr)
		}
		if got := a.status(); got != openfeature.ReadyState {
			t.Fatalf("status = %s, want READY", got)
		}
		d := a.bool("new-checkout", false)
		if d.Value != true || d.Reason != openfeature.StaticReason || d.ErrorCode != "" {
			t.Fatalf("got %+v, want true STATIC", d)
		}
	})
}

func TestEvaluatesEveryFlagType(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{
			"banner-text":    "Hello",
			"max-upload-mb":  50,
			"discount-rate":  0.25,
			"pricing-config": map[string]any{"tier": "pro"},
		})
		a := start(t, srv, toggler.Options{})

		if d := a.string("banner-text", ""); d.Value != "Hello" || d.Reason != openfeature.StaticReason {
			t.Errorf("string: got %+v", d)
		}
		if d := a.float("discount-rate", 0); d.Value != 0.25 || d.Reason != openfeature.StaticReason {
			t.Errorf("float: got %+v", d)
		}
		if d := a.int("max-upload-mb", 0); d.Value != 50 || d.Reason != openfeature.StaticReason {
			t.Errorf("int: got %+v", d)
		}
		d := a.object("pricing-config", nil)
		if m, ok := d.Value.(map[string]any); !ok || m["tier"] != "pro" || d.Reason != openfeature.StaticReason {
			t.Errorf("object: got %+v", d)
		}
	})
}

func TestAWrongTypeReturnsTheCodeDefaultWithTypeMismatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{
			"max-upload-mb":  50.5,
			"banner-text":    "Hello",
			"pricing-config": map[string]any{"tier": "pro"},
			"new-checkout":   true,
		})
		a := start(t, srv, toggler.Options{})

		mismatch := func(name string, value any, d openfeature.ResolutionDetail, want any) {
			t.Helper()
			if value != want || d.ErrorCode != openfeature.TypeMismatchCode || d.Reason != openfeature.ErrorReason {
				t.Errorf("%s: got %v %s %s, want %v ERROR TYPE_MISMATCH", name, value, d.Reason, d.ErrorCode, want)
			}
		}
		b := a.bool("max-upload-mb", true)
		mismatch("number as boolean", b.Value, b.ResolutionDetail, true)
		f := a.float("banner-text", 7)
		mismatch("string as number", f.Value, f.ResolutionDetail, 7.0)
		s := a.string("pricing-config", "none")
		mismatch("object as string", s.Value, s.ResolutionDetail, "none")
		o := a.object("new-checkout", "def")
		mismatch("boolean as object", o.Value, o.ResolutionDetail, "def")
		i := a.int("max-upload-mb", 3)
		mismatch("fraction as int", i.Value, i.ResolutionDetail, int64(3))
	})
}

func TestAnUnknownFlagReturnsTheCodeDefaultWithFlagNotFound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{})

		d := a.bool("old-banner", true)
		if d.Value != true || d.ErrorCode != openfeature.FlagNotFoundCode || d.Reason != openfeature.ErrorReason {
			t.Fatalf("got %+v, want true ERROR FLAG_NOT_FOUND", d)
		}
	})
}

func TestAColdStartWithNoServerReportsAnErrorAndRecoversByItself(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		srv.setMode(down)
		a := start(t, srv, toggler.Options{})

		if a.initErr == nil || a.status() != openfeature.ErrorState || a.eventCount(openfeature.ProviderError) != 1 {
			t.Fatalf("after init: err %v, status %s, %d PROVIDER_ERROR; want an error, ERROR and 1", a.initErr, a.status(), a.eventCount(openfeature.ProviderError))
		}
		d := a.bool("new-checkout", false)
		if d.Value != false || d.ErrorCode != openfeature.ProviderNotReadyCode || d.Reason != openfeature.ErrorReason {
			t.Fatalf("got %+v, want false ERROR PROVIDER_NOT_READY", d)
		}

		srv.setMode(up)
		advance(time.Minute)
		if a.status() != openfeature.ReadyState || a.eventCount(openfeature.ProviderReady) != 1 {
			t.Fatalf("after the server came back: status %s, %d PROVIDER_READY; want READY and 1", a.status(), a.eventCount(openfeature.ProviderReady))
		}
		if d := a.bool("new-checkout", false); d.Value != true {
			t.Fatalf("got %+v, want true", d)
		}
	})
}

func TestPollingSendsIfNoneMatchAndANotModifiedChangesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": false})
		a := start(t, srv, toggler.Options{PollInterval: 5 * time.Second})

		advance(16 * time.Second)
		reqs := srv.flagRequests()
		if len(reqs) != 4 {
			t.Fatalf("%d flag requests in 16s at 5s, want 4 (init and three polls)", len(reqs))
		}
		if reqs[0] != "" {
			t.Errorf("the first request sent If-None-Match %q", reqs[0])
		}
		for i, etag := range reqs[1:] {
			if etag != `"env-2"` {
				t.Errorf("poll %d sent If-None-Match %q, want the snapshot's ETag", i+1, etag)
			}
		}
		if n := a.eventCount(openfeature.ProviderConfigChange); n != 0 {
			t.Errorf("%d change events across not-modified polls, want 0", n)
		}
	})
}

func TestAChangedSnapshotIsServedWithinOnePollAndNamesTheChangedFlags(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": false, "banner-text": "Hello", "old-banner": "Sale"})
		a := start(t, srv, toggler.Options{PollInterval: 5 * time.Second})

		srv.serve(map[string]any{"new-checkout": true, "banner-text": "Hello", "max-upload-mb": 50})
		advance(5 * time.Second)

		if d := a.bool("new-checkout", false); d.Value != true {
			t.Fatalf("got %+v after one poll interval, want true", d)
		}
		changes := a.changeEvents()
		if len(changes) != 1 {
			t.Fatalf("%d change events, want 1", len(changes))
		}
		got := slices.Sorted(slices.Values(changes[0]))
		if want := []string{"max-upload-mb", "new-checkout", "old-banner"}; !slices.Equal(got, want) {
			t.Fatalf("changed %v, want %v (changed, added and removed; not the unchanged banner-text)", got, want)
		}
	})
}

func TestFailedFetchesKeepTheLastSnapshotAndBackOffFromOneSecondToAMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"banner-text": "Hello"})
		a := start(t, srv, toggler.Options{PollInterval: 5 * time.Second})

		srv.setMode(down)
		advance(5 * time.Second) // the first failed poll
		failedFrom := srv.requestCount() - 1
		advance(15 * time.Minute)

		gaps := srv.gaps(failedFrom + 1)
		if len(gaps) < 10 {
			t.Fatalf("only %d retries in 15 minutes", len(gaps))
		}
		if gaps[0] < time.Second || gaps[0] > 2*time.Second {
			t.Errorf("first retry after %s, want 1s to 2s", gaps[0])
		}
		for i, g := range gaps {
			if g < time.Second || g > time.Minute {
				t.Errorf("retry %d after %s, want 1s to 60s", i+1, g)
			}
		}
		if last := gaps[len(gaps)-1]; last < 30*time.Second {
			t.Errorf("retries still %s apart after 15 minutes, want backed off to at least 30s", last)
		}
		if d := a.string("banner-text", ""); d.Value != "Hello" || d.Reason != openfeature.StaticReason {
			t.Errorf("got %+v while the server is down, want the last value", d)
		}

		srv.setMode(up)
		advance(time.Minute) // the next retry succeeds
		recovered := srv.requestCount()
		advance(10 * time.Second) // the next poll comes within 5s: two in 10s
		wantGaps(t, srv.gaps(recovered), 2, 5*time.Second)
	})
}

func TestFiveMinutesWithoutASuccessfulFetchIsStaleUntilTheNextSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"banner-text": "Hello"})
		a := start(t, srv, toggler.Options{PollInterval: 5 * time.Second})

		srv.setMode(down)
		advance(5*time.Minute - time.Second)
		if a.status() != openfeature.ReadyState || a.eventCount(openfeature.ProviderStale) != 0 {
			t.Fatalf("just under 5 minutes: status %s, %d PROVIDER_STALE; want READY and 0", a.status(), a.eventCount(openfeature.ProviderStale))
		}
		advance(time.Second)
		if a.status() != openfeature.StaleState || a.eventCount(openfeature.ProviderStale) != 1 {
			t.Fatalf("at 5 minutes: status %s, %d PROVIDER_STALE; want STALE and 1", a.status(), a.eventCount(openfeature.ProviderStale))
		}
		if d := a.string("banner-text", ""); d.Value != "Hello" || d.Reason != openfeature.StaticReason {
			t.Fatalf("got %+v while stale, want the last value", d)
		}

		srv.setMode(up)
		advance(time.Minute)
		if a.status() != openfeature.ReadyState || a.eventCount(openfeature.ProviderReady) != 2 {
			t.Fatalf("after recovery: status %s, %d PROVIDER_READY; want READY and 2 (init and recovery)", a.status(), a.eventCount(openfeature.ProviderReady))
		}
		advance(10 * time.Minute)
		if a.eventCount(openfeature.ProviderStale) != 1 || a.eventCount(openfeature.ProviderReady) != 2 {
			t.Fatalf("later: %d PROVIDER_STALE, %d PROVIDER_READY; want no more", a.eventCount(openfeature.ProviderStale), a.eventCount(openfeature.ProviderReady))
		}
	})
}

func TestStaleAfterSetsTheThreshold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"banner-text": "Hello"})
		a := start(t, srv, toggler.Options{PollInterval: 5 * time.Second, StaleAfter: 12 * time.Second})

		srv.setMode(down)
		advance(11 * time.Second)
		if a.status() != openfeature.ReadyState {
			t.Fatalf("status %s after 11s, want READY", a.status())
		}
		advance(time.Second)
		if a.status() != openfeature.StaleState {
			t.Fatalf("status %s after 12s, want STALE", a.status())
		}
	})
}

func TestARejectedKeyIsAnErrorThatKeepsTheLastValuesAndRetriesEveryFiveMinutes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{PollInterval: 5 * time.Second})

		srv.setMode(unauthorized)
		advance(5 * time.Second)
		if a.status() != openfeature.ErrorState || a.eventCount(openfeature.ProviderError) != 1 {
			t.Fatalf("after a 401: status %s, %d PROVIDER_ERROR; want ERROR and 1", a.status(), a.eventCount(openfeature.ProviderError))
		}
		if !a.logged("level=ERROR") || !a.logged("401") {
			t.Errorf("the 401 was not logged as an error:\n%s", a.logs)
		}
		if d := a.bool("new-checkout", false); d.Value != true || d.Reason != openfeature.StaticReason {
			t.Fatalf("got %+v after a 401, want the last value", d)
		}

		rejected := srv.requestCount() - 1
		advance(16 * time.Minute)
		wantGaps(t, srv.gaps(rejected+1), 3, 5*time.Minute)
		if a.status() != openfeature.ErrorState || a.eventCount(openfeature.ProviderError) != 1 || a.eventCount(openfeature.ProviderStale) != 0 {
			t.Fatalf("still rejected: status %s, %d PROVIDER_ERROR, %d PROVIDER_STALE; want ERROR, 1, 0",
				a.status(), a.eventCount(openfeature.ProviderError), a.eventCount(openfeature.ProviderStale))
		}

		srv.setMode(up)
		advance(5 * time.Minute)
		if a.status() != openfeature.ReadyState || a.eventCount(openfeature.ProviderReady) != 2 {
			t.Fatalf("key accepted again: status %s, %d PROVIDER_READY; want READY and 2", a.status(), a.eventCount(openfeature.ProviderReady))
		}
	})
}

func TestARejectedKeyAtStartupRetriesEveryFiveMinutes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.setMode(unauthorized)
		a := start(t, srv, toggler.Options{PollInterval: 5 * time.Second})

		if a.initErr == nil || a.status() != openfeature.ErrorState {
			t.Fatalf("init: err %v, status %s; want an error and ERROR", a.initErr, a.status())
		}
		advance(11 * time.Minute)
		if n := a.eventCount(openfeature.ProviderError); n != 1 {
			t.Errorf("%d PROVIDER_ERROR events, want 1: Init's", n)
		}
		wantGaps(t, srv.gaps(1), 2, 5*time.Minute)
	})
}

func TestABootstrapMakesTheProviderReadyAtOnceWithNoServer(t *testing.T) {
	for _, from := range []string{"object", "file"} {
		t.Run(from, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv := newFakeServer()
				srv.setMode(down)
				bootstrap := snapshotJSON(7, map[string]any{"banner-text": "Hello", "pricing-config": map[string]any{"tier": "pro"}})
				opts := toggler.Options{PollInterval: 5 * time.Second}
				if from == "object" {
					opts.Bootstrap = bootstrap
				} else {
					opts.BootstrapFile = filepath.Join(t.TempDir(), "flags.json")
					if err := os.WriteFile(opts.BootstrapFile, bootstrap, 0o600); err != nil {
						t.Fatal(err)
					}
				}
				a := start(t, srv, opts)

				if a.initErr != nil || a.status() != openfeature.ReadyState {
					t.Fatalf("init: err %v, status %s; want no error and READY", a.initErr, a.status())
				}
				if d := a.string("banner-text", ""); d.Value != "Hello" || d.Reason != openfeature.StaticReason {
					t.Fatalf("got %+v, want the bootstrap value", d)
				}
				if a.eventCount(openfeature.ProviderError) != 0 {
					t.Fatalf("PROVIDER_ERROR with a bootstrap")
				}

				srv.serve(map[string]any{"banner-text": "Hi", "pricing-config": map[string]any{"tier": "pro"}})
				srv.setMode(up)
				advance(time.Minute)
				if d := a.string("banner-text", ""); d.Value != "Hi" {
					t.Fatalf("got %+v once the server is up, want its value", d)
				}
				if changes := a.changeEvents(); len(changes) != 1 || !slices.Equal(changes[0], []string{"banner-text"}) {
					t.Fatalf("change events %v, want one naming banner-text", changes)
				}
			})
		})
	}
}

func TestAnUnusableBootstrapIsLoggedAndIgnored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{BootstrapFile: filepath.Join(t.TempDir(), "missing.json")})

		if a.initErr != nil || a.status() != openfeature.ReadyState {
			t.Fatalf("init: err %v, status %s; want the server's snapshot to make it READY", a.initErr, a.status())
		}
		if !a.logged("bootstrap") {
			t.Errorf("the missing bootstrap file was not logged:\n%s", a.logs)
		}
	})
}

func TestThePollIntervalIsAtLeastFiveSeconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{PollInterval: time.Second})

		advance(16 * time.Second)
		wantGaps(t, srv.gaps(1), 3, 5*time.Second)
		if !a.logged("PollInterval") {
			t.Errorf("the raised interval was not logged:\n%s", a.logs)
		}
	})
}

// Not parallel: it replaces slog's default logger and os.Stdout.
func TestWithoutALoggerItLogsThroughSlogsDefaultAndNeverToStdout(t *testing.T) {
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&lockedWriter{w: &logs}, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = w
	t.Cleanup(func() { os.Stdout = stdout })

	srv := newFakeServer()
	srv.setMode(unauthorized)
	p, err := toggler.New(toggler.Options{BaseURL: "http://toggler.test", SDKKey: testKey, HTTPClient: &http.Client{Transport: srv}})
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Init(openfeature.EvaluationContext{})
	p.Shutdown()

	os.Stdout = stdout
	_ = w.Close()
	printed, _ := io.ReadAll(r)
	if len(printed) > 0 {
		t.Errorf("wrote to stdout: %q", printed)
	}
	if !strings.Contains(logs.String(), "401") {
		t.Errorf("the 401 did not reach slog's default logger: %q", logs.String())
	}
}

func TestSuccessfulPollsKeepTheProviderFromGoingStale(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"banner-text": "Hello"})
		a := start(t, srv, toggler.Options{PollInterval: 5 * time.Second})

		advance(10 * time.Minute)
		if a.status() != openfeature.ReadyState || a.eventCount(openfeature.ProviderStale) != 0 {
			t.Fatalf("after 10 healthy minutes: status %s, %d PROVIDER_STALE; want READY and 0", a.status(), a.eventCount(openfeature.ProviderStale))
		}
		srv.setMode(down)
		advance(5*time.Minute - 5*time.Second) // the last success was up to 5s before
		if a.status() != openfeature.ReadyState {
			t.Fatalf("status %s under 5 minutes after the last success, want READY", a.status())
		}
		advance(5 * time.Second)
		if a.status() != openfeature.StaleState {
			t.Fatalf("status %s 5 minutes after the last success, want STALE", a.status())
		}
	})
}

func TestANewVersionWithTheSameFlagsIsNoChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true, "pricing-config": map[string]any{"tier": "pro"}})
		a := start(t, srv, toggler.Options{PollInterval: 5 * time.Second})

		srv.serve(map[string]any{"new-checkout": true, "pricing-config": map[string]any{"tier": "pro"}})
		advance(5 * time.Second)
		if got := srv.flagRequests(); len(got) != 2 || got[1] != `"env-2"` {
			t.Fatalf("flag requests %v, want a second poll with the old ETag", got)
		}
		if n := a.eventCount(openfeature.ProviderConfigChange); n != 0 {
			t.Fatalf("%d change events for a version with the same flags, want 0", n)
		}
	})
}

func TestPollingReturnsToTheIntervalOnceARejectedKeyIsAccepted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		_ = start(t, srv, toggler.Options{PollInterval: 5 * time.Second})

		srv.setMode(unauthorized)
		advance(5 * time.Second)
		srv.setMode(up)
		advance(5 * time.Minute) // the retry succeeds
		accepted := srv.requestCount()
		advance(11 * time.Second)
		wantGaps(t, srv.gaps(accepted), 2, 5*time.Second)
	})
}

func TestWithABootstrapItFetchesAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"banner-text": "Hi"})
		a := start(t, srv, toggler.Options{Bootstrap: snapshotJSON(1, map[string]any{"banner-text": "Hello"})})

		advance(time.Second)
		if d := a.string("banner-text", ""); d.Value != "Hi" {
			t.Fatalf("got %+v a second after init, want the server's value", d)
		}
	})
}

func TestChangingAnObjectValueDoesNotChangeTheFlag(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"pricing-config": map[string]any{"tier": "pro"}})
		a := start(t, srv, toggler.Options{})

		a.object("pricing-config", nil).Value.(map[string]any)["tier"] = "free"
		if m := a.object("pricing-config", nil).Value.(map[string]any); m["tier"] != "pro" {
			t.Fatalf("tier %v after a caller changed its copy, want pro", m["tier"])
		}
	})
}

func TestANetworkFailureAfterARejectedKeyBacksOffAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		_ = start(t, srv, toggler.Options{PollInterval: 5 * time.Second})

		srv.setMode(unauthorized)
		advance(5 * time.Second)
		srv.setMode(down)
		advance(5 * time.Minute) // the 401 retry fails to connect
		failed := srv.requestCount()
		advance(2 * time.Second)
		if gaps := srv.gaps(failed); len(gaps) != 1 || gaps[0] > 2*time.Second {
			t.Fatalf("requests after a connection failure following a 401: %v, want one within 2s", gaps)
		}
	})
}

func TestARejectedKeyBeforeTheFirstSnapshotIsReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.setMode(down)
		a := start(t, srv, toggler.Options{})

		srv.setMode(unauthorized)
		advance(time.Minute)
		if n := a.eventCount(openfeature.ProviderError); n != 2 {
			t.Fatalf("%d PROVIDER_ERROR events, want 2: the failed init, then the 401", n)
		}
		advance(11 * time.Minute)
		if n := a.eventCount(openfeature.ProviderError); n != 2 {
			t.Fatalf("%d PROVIDER_ERROR events after more 401s, want still 2", n)
		}
	})
}

func TestShutdownDuringAHangingFirstFetchStopsEverything(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.setMode(hang)
		p, err := toggler.New(toggler.Options{BaseURL: "http://toggler.test", SDKKey: testKey, HTTPClient: &http.Client{Transport: srv}})
		if err != nil {
			t.Fatal(err)
		}
		initDone := make(chan error, 1)
		go func() { initDone <- p.Init(openfeature.EvaluationContext{}) }()
		synctest.Wait() // Init waits on the hanging server

		p.Shutdown()
		synctest.Wait()
		select {
		case <-initDone:
		default:
			t.Fatal("Init still waiting after Shutdown")
		}
		before := srv.requestCount()
		advance(time.Hour)
		if n := srv.requestCount() - before; n != 0 {
			t.Fatalf("%d requests after Shutdown, want 0", n)
		}
	})
}
