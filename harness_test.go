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
	"strconv"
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
	usage    []usageReport

	// Streams (SPEC §4.2).
	streamRefused bool          // /sdk/v1/stream answers 503
	pingEvery     time.Duration // heartbeat interval; 0 sends none
	withhold      bool          // streams send no snapshots, only pings
	garble        bool          // streams send snapshots that aren't JSON
	headerDelay   time.Duration // how long a stream takes to answer
	streams       map[*fakeStream]struct{}
}

// fakeStream is one open /sdk/v1/stream response.
type fakeStream struct {
	wake chan struct{} // a new version to send
	drop chan struct{} // closed to end the stream
}

func newFakeServer() *fakeServer {
	return &fakeServer{version: 1, flags: map[string]any{}, mode: up,
		pingEvery: 25 * time.Second, streams: map[*fakeStream]struct{}{}}
}

// serve replaces the flags at the next version. Flag types follow the Go
// value: bool, string, number (int or float64) or object (anything else).
func (s *fakeServer) serve(flags map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.version++
	s.flags = flags
	for st := range s.streams {
		select {
		case st.wake <- struct{}{}:
		default: // already woken
		}
	}
}

// dropStreams ends every open stream.
func (s *fakeServer) dropStreams() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for st := range s.streams {
		close(st.drop)
		delete(s.streams, st)
	}
}

func (s *fakeServer) refuseStreams(refuse bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.streamRefused = refuse
}

func (s *fakeServer) setPingEvery(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pingEvery = d
}

// streamRequests returns the Last-Event-ID header of every stream request.
func (s *fakeServer) streamRequests() []string {
	reqs, _ := s.requestsTo("/sdk/v1/stream")
	out := []string{}
	for _, r := range reqs {
		out = append(out, r.Header.Get("Last-Event-ID"))
	}
	return out
}

// pathTimes returns when each request to path arrived.
func (s *fakeServer) pathTimes(path string) []time.Time {
	_, times := s.requestsTo(path)
	return times
}

func (s *fakeServer) setMode(mode serverMode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mode = mode
}

// requestsTo returns the requests to path, and when each arrived.
func (s *fakeServer) requestsTo(path string) ([]*http.Request, []time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var reqs []*http.Request
	var times []time.Time
	for i, r := range s.requests {
		if r.URL.Path == path {
			reqs, times = append(reqs, r), append(times, s.times[i])
		}
	}
	return reqs, times
}

// flagRequests returns the If-None-Match header of every flags request.
func (s *fakeServer) flagRequests() []string {
	reqs, _ := s.requestsTo("/sdk/v1/flags")
	var out []string
	for _, r := range reqs {
		out = append(out, r.Header.Get("If-None-Match"))
	}
	return out
}

// fetches returns the times of the requests for flags or the stream,
// leaving out usage reports.
func (s *fakeServer) fetches() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []time.Time
	for i, r := range s.requests {
		if r.URL.Path != "/sdk/v1/usage" {
			out = append(out, s.times[i])
		}
	}
	return out
}

// gaps returns the time between consecutive fetches, from fetch from on.
func (s *fakeServer) gaps(from int) []time.Duration {
	times := s.fetches()
	var out []time.Duration
	for i := max(from, 1); i < len(times); i++ {
		out = append(out, times[i].Sub(times[i-1]))
	}
	return out
}

// requestCount returns how many fetches there have been.
func (s *fakeServer) requestCount() int { return len(s.fetches()) }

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
	if r.URL.Path == "/sdk/v1/stream" && mode == up && r.Header.Get("Authorization") == "Bearer "+testKey {
		return s.openStream(r), nil
	}
	rec := httptest.NewRecorder()
	s.handle(rec, r, mode)
	return rec.Result(), nil
}

// openStream answers /sdk/v1/stream like the real server: a snapshot event
// unless Last-Event-ID names the current version, then one per new version,
// and pings.
func (s *fakeServer) openStream(r *http.Request) *http.Response {
	s.mu.Lock()
	delay := s.headerDelay
	s.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.streamRefused {
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}, Request: r}
	}
	st := &fakeStream{wake: make(chan struct{}, 1), drop: make(chan struct{})}
	s.streams[st] = struct{}{}
	sent := -1
	if id, err := strconv.Atoi(r.Header.Get("Last-Event-ID")); err == nil && id == s.version {
		sent = id
	}
	pr, pw := io.Pipe()
	pingEvery, withhold, garble := s.pingEvery, s.withhold, s.garble
	go func() {
		defer func() {
			_ = pw.Close()
			s.mu.Lock()
			delete(s.streams, st)
			s.mu.Unlock()
		}()
		var ping <-chan time.Time
		if pingEvery > 0 {
			t := time.NewTicker(pingEvery)
			defer t.Stop()
			ping = t.C
		}
		for {
			s.mu.Lock()
			version, body := s.version, snapshotJSON(s.version, s.flags)
			s.mu.Unlock()
			if garble {
				body = []byte("{not json")
			}
			if version > sent && !withhold {
				if _, err := fmt.Fprintf(pw, "event: snapshot\nid: %d\ndata: %s\n\n", version, body); err != nil {
					return
				}
				sent = version
			}
			select {
			case <-r.Context().Done():
				return
			case <-st.drop:
				return
			case <-st.wake:
			case <-ping:
				if _, err := io.WriteString(pw, ": ping\n\n"); err != nil {
					return
				}
			}
		}
	}()
	go func() { // the client going away ends the response, as on a network
		select {
		case <-r.Context().Done():
			_ = pr.CloseWithError(r.Context().Err())
		case <-st.drop:
		}
	}()
	h := http.Header{}
	h.Set("Content-Type", "text/event-stream")
	return &http.Response{StatusCode: http.StatusOK, Body: pr, Header: h, Request: r}
}

func (s *fakeServer) handle(w http.ResponseWriter, r *http.Request, mode serverMode) {
	if mode == unauthorized || r.Header.Get("Authorization") != "Bearer "+testKey {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if r.Method == http.MethodPost && r.URL.Path == "/sdk/v1/usage" {
		s.recordUsage(w, r)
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

// usageReport is a POST /sdk/v1/usage body (SPEC §4.3).
type usageReport struct {
	WindowStart time.Time        `json:"window_start"`
	WindowEnd   time.Time        `json:"window_end"`
	Flags       map[string]int64 `json:"flags"`
}

// recordUsage accepts a usage report like the real server, rejecting
// anything that isn't exactly the SPEC §4.3 format.
func (s *fakeServer) recordUsage(w http.ResponseWriter, r *http.Request) {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var rep usageReport
	if err := dec.Decode(&rep); err != nil || rep.Flags == nil ||
		rep.WindowStart.IsZero() || rep.WindowEnd.Before(rep.WindowStart) ||
		r.Header.Get("Content-Type") != "application/json" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.usage = append(s.usage, rep)
	s.mu.Unlock()
	w.WriteHeader(http.StatusAccepted)
}

// usageReports returns the usage reports accepted so far.
func (s *fakeServer) usageReports() []usageReport {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]usageReport(nil), s.usage...)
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
	logs    *lockedWriter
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
	logs := &lockedWriter{w: &bytes.Buffer{}}
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{Transport: srv}
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(logs, nil))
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

// String returns what was written, if w is a bytes.Buffer.
func (l *lockedWriter) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if b, ok := l.w.(*bytes.Buffer); ok {
		return b.String()
	}
	return ""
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
