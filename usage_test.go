package toggler_test

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	toggler "github.com/biganashvili/toggler-go"
)

// shutdown shuts the app's OpenFeature API down, as an app does on exit.
func (a *app) shutdown() {
	a.t.Helper()
	if err := a.api.Shutdown(context.Background()); err != nil {
		a.t.Fatalf("Shutdown: %v", err)
	}
	synctest.Wait()
}

func wantUsage(t *testing.T, got []usageReport, want ...map[string]int64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d usage reports %+v, want %d %v", len(got), got, len(want), want)
	}
	for i := range want {
		if !maps.Equal(got[i].Flags, want[i]) {
			t.Fatalf("usage report %d counts %v, want %v", i, got[i].Flags, want[i])
		}
	}
}

func TestEvaluationsAreCountedPerFlagAndReportedEveryMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true, "max-upload-mb": 50})
		a := start(t, srv, toggler.Options{})
		begin := time.Now()

		a.bool("new-checkout", false)
		a.bool("new-checkout", false)
		a.float("max-upload-mb", 0)
		advance(59 * time.Second)
		wantUsage(t, srv.usageReports())

		advance(time.Second)
		reports := srv.usageReports()
		wantUsage(t, reports, map[string]int64{"new-checkout": 2, "max-upload-mb": 1})
		r := reports[0]
		if !r.WindowStart.Equal(begin) || !r.WindowEnd.Equal(begin.Add(time.Minute)) {
			t.Fatalf("window %s to %s, want %s to %s", r.WindowStart, r.WindowEnd, begin, begin.Add(time.Minute))
		}
		if r.WindowStart.Location() != time.UTC {
			t.Fatalf("window_start %s is not UTC", r.WindowStart)
		}

		a.int("max-upload-mb", 0)
		advance(time.Minute)
		reports = srv.usageReports()
		wantUsage(t, reports, map[string]int64{"new-checkout": 2, "max-upload-mb": 1}, map[string]int64{"max-upload-mb": 1})
		if !reports[1].WindowStart.Equal(reports[0].WindowEnd) {
			t.Fatalf("second window starts at %s, want %s", reports[1].WindowStart, reports[0].WindowEnd)
		}
	})
}

func TestAMinuteWithoutEvaluationsSendsNoReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{})

		advance(5 * time.Minute)
		a.shutdown()
		if reqs, _ := srv.requestsTo("/sdk/v1/usage"); len(reqs) != 0 {
			t.Fatalf("%d usage requests, want 0", len(reqs))
		}
	})
}

func TestOnlyFlagsInTheSnapshotAreCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{})

		a.bool("missing", false)
		a.string("new-checkout", "") // a type mismatch is still an evaluation
		advance(time.Minute)
		wantUsage(t, srv.usageReports(), map[string]int64{"new-checkout": 1})
	})
}

func TestAFailedReportDropsItsWindowAndIsNotRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{})

		a.bool("new-checkout", false)
		srv.setMode(down)
		advance(time.Minute)
		if reqs, _ := srv.requestsTo("/sdk/v1/usage"); len(reqs) != 1 {
			t.Fatalf("%d usage requests, want 1", len(reqs))
		}
		if !a.logged("dropping this window's counts") {
			t.Fatalf("the dropped window isn't logged; logs:\n%s", a.logs)
		}

		srv.setMode(up)
		a.bool("new-checkout", false)
		advance(time.Minute)
		reqs, _ := srv.requestsTo("/sdk/v1/usage")
		if len(reqs) != 2 {
			t.Fatalf("%d usage requests, want 2: one a minute, no retries", len(reqs))
		}
		wantUsage(t, srv.usageReports(), map[string]int64{"new-checkout": 1})
	})
}

func TestARejectedReportIsDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{})

		a.bool("new-checkout", false)
		srv.setMode(unauthorized)
		advance(time.Minute)
		srv.setMode(up)
		advance(5 * time.Minute)
		wantUsage(t, srv.usageReports())
		if !a.logged("401") {
			t.Fatalf("the rejected report isn't logged; logs:\n%s", a.logs)
		}
	})
}

func TestAtMostTenThousandFlagsAreCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		flags := map[string]any{}
		for i := range 10_001 {
			flags[fmt.Sprintf("flag-%05d", i)] = true
		}
		srv := newFakeServer()
		srv.serve(flags)
		a := start(t, srv, toggler.Options{})

		for i := range 10_001 {
			a.bool(fmt.Sprintf("flag-%05d", i), false)
		}
		a.bool("flag-00000", false) // a key already counted still counts
		advance(time.Minute)

		reports := srv.usageReports()
		if len(reports) != 1 {
			t.Fatalf("%d usage reports, want 1", len(reports))
		}
		got := reports[0].Flags
		if len(got) != 10_000 {
			t.Fatalf("%d flags counted, want 10000", len(got))
		}
		if got["flag-00000"] != 2 {
			t.Fatalf("flag-00000 counted %d times, want 2", got["flag-00000"])
		}
		if _, ok := got["flag-10000"]; ok {
			t.Fatal("the 10001st flag was counted")
		}
	})
}

func TestShutdownReportsTheLastWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{})

		a.bool("new-checkout", false)
		advance(10 * time.Second)
		a.shutdown()
		wantUsage(t, srv.usageReports(), map[string]int64{"new-checkout": 1})
		r := srv.usageReports()[0]
		if d := r.WindowEnd.Sub(r.WindowStart); d != 10*time.Second {
			t.Fatalf("window lasts %s, want 10s", d)
		}
	})
}

func TestShutdownWaitsAtMostTheRequestTimeoutForTheLastReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{RequestTimeout: 3 * time.Second})

		a.bool("new-checkout", false)
		srv.setMode(hang)
		begin := time.Now()
		a.shutdown()
		if took := time.Since(begin); took != 3*time.Second {
			t.Fatalf("Shutdown took %s, want the 3s request timeout", took)
		}
	})
}

func TestAHangingReportDoesNotSlowEvaluation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{})

		a.bool("new-checkout", false)
		srv.setMode(hang)
		time.Sleep(time.Minute + time.Second) // a report is now waiting on the server
		begin := time.Now()
		if d := a.bool("new-checkout", false); d.Value != true {
			t.Fatalf("got %+v, want true", d)
		}
		if took := time.Since(begin); took != 0 {
			t.Fatalf("evaluation took %s", took)
		}
		synctest.Wait()
	})
}

func TestWithUsageReportingOffNoUsageIsSent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newFakeServer()
		srv.serve(map[string]any{"new-checkout": true})
		a := start(t, srv, toggler.Options{DisableUsageReporting: true})

		a.bool("new-checkout", false)
		advance(5 * time.Minute)
		a.shutdown()
		for _, r := range srv.requests {
			if strings.HasSuffix(r.URL.Path, "/usage") {
				t.Fatalf("usage request %s with reporting off", r.URL)
			}
		}
	})
}
