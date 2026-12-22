package toggler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	toggler "github.com/biganashvili/toggler-go"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/isolated"
)

const testKey = "ffs_test"

// serverMode is how the fake server answers.
type serverMode string

const (
	up           serverMode = "up"
	down         serverMode = "down"         // the connection fails
	unauthorized serverMode = "unauthorized" // every request gets 401
	hang         serverMode = "hang"         // never answers
)

// fakeServer answers GET /sdk/v1/flags in-process (SPEC §4.1). It is the
// provider's http.RoundTripper, so tests run on synctest's fake clock.
type fakeServer struct {
	mu       sync.Mutex
	version  int
	flags    map[string]any
	mode     serverMode
	requests []*http.Request
	times    []time.Time // when each request arrived, on the fake clock
}

func newFakeServer() *fakeServer {
	return &fakeServer{version: 1, flags: map[string]any{}, mode: up}
}

// serve replaces the flags at the next version. Flag types follow the Go
// value: bool, string, number (int or float64) or object (anything else).
func (s *fakeServer) serve(flags map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.version++
	s.flags = flags
}

func (s *fakeServer) setMode(mode serverMode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mode = mode
}

// flagRequests returns the If-None-Match header of every flags request.
func (s *fakeServer) flagRequests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for _, r := range s.requests {
		if r.URL.Path == "/sdk/v1/flags" {
			out = append(out, r.Header.Get("If-None-Match"))
		}
	}
	return out
}

// gaps returns the time between consecutive requests, from request from on.
func (s *fakeServer) gaps(from int) []time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []time.Duration
	for i := max(from, 1); i < len(s.times); i++ {
		out = append(out, s.times[i].Sub(s.times[i-1]))
	}
	return out
}

func (s *fakeServer) requestCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.requests)
}

func (s *fakeServer) RoundTrip(r *http.Request) (*http.Response, error) {
	s.mu.Lock()
	s.requests = append(s.requests, r)
	s.times = append(s.times, time.Now())
	mode := s.mode
	s.mu.Unlock()

	switch mode {
	case down:
		return nil, fmt.Errorf("dial tcp: connection refused")
	case hang:
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	rec := httptest.NewRecorder()
	s.handle(rec, r, mode)
	return rec.Result(), nil
}

func (s *fakeServer) handle(w http.ResponseWriter, r *http.Request, mode serverMode) {
	if mode == unauthorized || r.Header.Get("Authorization") != "Bearer "+testKey {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if r.Method != http.MethodGet || r.URL.Path != "/sdk/v1/flags" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	etag := fmt.Sprintf(`"env-%d"`, s.version)
	if r.Header.Get("If-None-Match") == etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("ETag", etag)
	_, _ = w.Write(snapshotJSON(s.version, s.flags))
}

// snapshotJSON encodes flags in the GET /sdk/v1/flags format.
func snapshotJSON(version int, flags map[string]any) []byte {
	type flag struct {
		Type  string `json:"type"`
		Value any    `json:"value"`
	}
	out := map[string]flag{}
	for key, v := range flags {
		var typ string
		switch v.(type) {
		case bool:
			typ = "boolean"
		case string:
			typ = "string"
		case int, float64:
			typ = "number"
		default:
			typ = "object"
		}
		out[key] = flag{typ, v}
	}
	body, err := json.Marshal(map[string]any{"environment": "test", "version": version, "flags": out})
	if err != nil {
		panic(err)
	}
	return body
}

type event struct {
	Type    openfeature.EventType
	Changed []string
}

// app is an application using the provider through the OpenFeature API.
type app struct {
	t       *testing.T
	api     *openfeature.EvaluationAPI
	client  *openfeature.Client
	logs    *bytes.Buffer
	initErr error

	mu     sync.Mutex
	events []event
}

// start registers a provider for srv the way an app would, without waiting,
// and lets initialization settle. Call it inside synctest.Test.
func start(t *testing.T, srv *fakeServer, opts toggler.Options) *app {
	t.Helper()
	if opts.BaseURL == "" {
		opts.BaseURL = "http://toggler.test"
	}
	if opts.SDKKey == "" {
		opts.SDKKey = testKey
	}
	logs := &bytes.Buffer{}
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{Transport: srv}
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(&lockedWriter{w: logs}, nil))
	}
	p, err := toggler.New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	a := &app{t: t, api: isolated.NewAPI(), logs: logs}
	for _, typ := range []openfeature.EventType{
		openfeature.ProviderReady, openfeature.ProviderError,
		openfeature.ProviderStale, openfeature.ProviderConfigChange,
	} {
		cb := func(d openfeature.EventDetails) {
			a.mu.Lock()
			defer a.mu.Unlock()
			a.events = append(a.events, event{Type: typ, Changed: d.FlagChanges})
		}
		a.api.AddHandler(typ, &cb)
	}
	a.client = a.api.NewClient()
	t.Cleanup(func() {
		if err := a.api.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
		synctest.Wait()
	})

	done := make(chan error, 1)
	go func() { done <- a.api.SetProviderAndWait(context.Background(), p) }()
	a.initErr = <-done
	synctest.Wait()
	return a
}

// advance moves the fake clock forward and lets the provider catch up.
func advance(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

func (a *app) status() openfeature.State { return a.client.State() }

// eventCount counts the events of one type so far.
func (a *app) eventCount(typ openfeature.EventType) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	for _, e := range a.events {
		if e.Type == typ {
			n++
		}
	}
	return n
}

func (a *app) changeEvents() [][]string {
	a.mu.Lock()
	defer a.mu.Unlock()
	var out [][]string
	for _, e := range a.events {
		if e.Type == openfeature.ProviderConfigChange {
			out = append(out, e.Changed)
		}
	}
	return out
}

func (a *app) bool(flag string, def bool) openfeature.BooleanEvaluationDetails {
	d, _ := a.client.BooleanValueDetails(context.Background(), flag, def, openfeature.EvaluationContext{})
	return d
}

func (a *app) string(flag, def string) openfeature.StringEvaluationDetails {
	d, _ := a.client.StringValueDetails(context.Background(), flag, def, openfeature.EvaluationContext{})
	return d
}

func (a *app) float(flag string, def float64) openfeature.FloatEvaluationDetails {
	d, _ := a.client.FloatValueDetails(context.Background(), flag, def, openfeature.EvaluationContext{})
	return d
}

func (a *app) int(flag string, def int64) openfeature.IntEvaluationDetails {
	d, _ := a.client.IntValueDetails(context.Background(), flag, def, openfeature.EvaluationContext{})
	return d
}

func (a *app) object(flag string, def any) openfeature.InterfaceEvaluationDetails {
	d, _ := a.client.ObjectValueDetails(context.Background(), flag, def, openfeature.EvaluationContext{})
	return d
}

func (a *app) logged(substr string) bool {
	return strings.Contains(a.logs.String(), substr)
}

type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

// wantGaps checks that exactly n requests followed, each d after the one before.
func wantGaps(t *testing.T, gaps []time.Duration, n int, d time.Duration) {
	t.Helper()
	if len(gaps) != n {
		t.Fatalf("%d requests followed (%v), want %d, %s apart", len(gaps), gaps, n, d)
	}
	for i, g := range gaps {
		if g != d {
			t.Errorf("request %d came %s after the one before, want %s", i+1, g, d)
		}
	}
}
