// Command adapter is the conformance test adapter for this provider: a small
// HTTP server the Toggler conformance runner drives (see the conformance
// suite's README in the main Toggler repository).
//
//	go run ./conformance/adapter -addr 127.0.0.1:7000
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	toggler "github.com/biganashvili/toggler-go"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/open-feature/go-sdk/openfeature/isolated"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7000", "address to listen on")
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	a := &adapter{log: log}
	log.Info("conformance adapter listening", "addr", *addr)
	srv := &http.Server{Addr: *addr, Handler: a.routes(), ReadHeaderTimeout: 10 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		log.Error("adapter stopped", "error", err)
		os.Exit(1)
	}
}

// adapter holds the provider under test: one at a time.
type adapter struct {
	log *slog.Logger

	mu      sync.Mutex
	current *instance
}

// instance is one provider, registered with its own OpenFeature API.
type instance struct {
	api    *openfeature.EvaluationAPI
	client *openfeature.Client
	tmpDir string

	mu     sync.Mutex
	events []eventJSON
	inited chan struct{} // closed once Init's outcome event has been handled
	once   sync.Once
}

type eventJSON struct {
	Type         string   `json:"type"`
	FlagsChanged []string `json:"flagsChanged"`
}

func (a *adapter) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /init", a.handleInit)
	mux.HandleFunc("POST /evaluate", a.handleEvaluate)
	mux.HandleFunc("GET /status", a.handleStatus)
	mux.HandleFunc("GET /events", a.handleEvents)
	mux.HandleFunc("POST /shutdown", a.handleShutdown)
	return mux
}

type initRequest struct {
	BaseURL string         `json:"baseUrl"`
	SDKKey  string         `json:"sdkKey"`
	Options map[string]any `json:"options"`
}

func (a *adapter) handleInit(w http.ResponseWriter, r *http.Request) {
	var req initRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.shutdownLocked(r.Context())

	inst := &instance{api: isolated.NewAPI(), inited: make(chan struct{})}
	opts, err := a.options(req, inst)
	if err != nil {
		inst.cleanup()
		fail(w, http.StatusBadRequest, err)
		return
	}
	p, err := toggler.New(opts)
	if err != nil {
		inst.cleanup()
		fail(w, http.StatusBadRequest, err)
		return
	}
	for _, typ := range []openfeature.EventType{
		openfeature.ProviderReady, openfeature.ProviderError,
		openfeature.ProviderStale, openfeature.ProviderConfigChange,
	} {
		cb := func(d openfeature.EventDetails) { inst.record(typ, d) }
		inst.api.AddHandler(typ, &cb)
	}
	inst.client = inst.api.NewClient()
	a.current = inst

	// A failed init is no adapter failure: the status says ERROR.
	_ = inst.api.SetProviderAndWait(r.Context(), p)
	select { // the status is written before the init event's handlers run
	case <-inst.inited:
	case <-time.After(5 * time.Second):
	}
	writeJSON(w, map[string]string{"status": string(inst.client.State())})
}

func (inst *instance) record(typ openfeature.EventType, d openfeature.EventDetails) {
	inst.mu.Lock()
	changed := d.FlagChanges
	if changed == nil {
		changed = []string{}
	}
	inst.events = append(inst.events, eventJSON{Type: string(typ), FlagsChanged: changed})
	inst.mu.Unlock()
	if typ == openfeature.ProviderReady || typ == openfeature.ProviderError {
		inst.once.Do(func() { close(inst.inited) })
	}
}

// options turns the SPEC §7.1 options into toggler.Options.
func (a *adapter) options(req initRequest, inst *instance) (toggler.Options, error) {
	opts := toggler.Options{
		BaseURL: req.BaseURL,
		SDKKey:  req.SDKKey,
		Logger:  a.log,
	}
	for name, v := range req.Options {
		var err error
		switch name {
		case "mode":
			s, ok := v.(string)
			if !ok {
				err = fmt.Errorf("want a string, got %v", v)
			}
			opts.Mode = toggler.Mode(s)
		case "usageReporting":
			on, ok := v.(bool)
			if !ok {
				err = fmt.Errorf("want a boolean, got %v", v)
			}
			opts.DisableUsageReporting = !on
		case "pollInterval":
			opts.PollInterval, err = duration(v)
		case "requestTimeout":
			opts.RequestTimeout, err = duration(v)
		case "staleAfter":
			opts.StaleAfter, err = duration(v)
		case "bootstrap":
			opts.Bootstrap, err = json.Marshal(v)
		case "bootstrapFile":
			opts.BootstrapFile, err = inst.writeBootstrap(v)
		default:
			err = errors.New("unknown option")
		}
		if err != nil {
			return opts, fmt.Errorf("option %s: %w", name, err)
		}
	}
	return opts, nil
}

func duration(v any) (time.Duration, error) {
	s, ok := v.(string)
	if !ok {
		return 0, fmt.Errorf("want a duration string, got %v", v)
	}
	return time.ParseDuration(s)
}

func (inst *instance) writeBootstrap(v any) (string, error) {
	body, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	dir, err := os.MkdirTemp("", "toggler-bootstrap-")
	if err != nil {
		return "", err
	}
	inst.tmpDir = dir
	path := filepath.Join(dir, "flags.json")
	return path, os.WriteFile(path, body, 0o600)
}

func (inst *instance) cleanup() {
	if inst.tmpDir != "" {
		_ = os.RemoveAll(inst.tmpDir)
	}
}

type evaluateRequest struct {
	Flag    string          `json:"flag"`
	Type    string          `json:"type"`
	Default json.RawMessage `json:"default"`
}

type evaluateResponse struct {
	Value     any    `json:"value"`
	Reason    string `json:"reason"`
	ErrorCode string `json:"errorCode"`
}

func (a *adapter) handleEvaluate(w http.ResponseWriter, r *http.Request) {
	var req evaluateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	inst := a.instance()
	if inst == nil {
		fail(w, http.StatusConflict, errors.New("no provider; call /init first"))
		return
	}
	c, ctx := inst.client, r.Context()
	var (
		out evaluateResponse
		err error
	)
	switch req.Type {
	case "boolean":
		out, err = evaluate(req.Default, func(def bool) (bool, openfeature.ResolutionDetail) {
			d, _ := c.BooleanValueDetails(ctx, req.Flag, def, openfeature.EvaluationContext{})
			return d.Value, d.ResolutionDetail
		})
	case "string":
		out, err = evaluate(req.Default, func(def string) (string, openfeature.ResolutionDetail) {
			d, _ := c.StringValueDetails(ctx, req.Flag, def, openfeature.EvaluationContext{})
			return d.Value, d.ResolutionDetail
		})
	case "number":
		out, err = evaluate(req.Default, func(def float64) (float64, openfeature.ResolutionDetail) {
			d, _ := c.FloatValueDetails(ctx, req.Flag, def, openfeature.EvaluationContext{})
			return d.Value, d.ResolutionDetail
		})
	case "object":
		out, err = evaluate(req.Default, func(def any) (any, openfeature.ResolutionDetail) {
			d, _ := c.ObjectValueDetails(ctx, req.Flag, def, openfeature.EvaluationContext{})
			return d.Value, d.ResolutionDetail
		})
	default:
		err = fmt.Errorf("unknown type %q", req.Type)
	}
	if err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, out)
}

// evaluate decodes the default as T and runs one OpenFeature evaluation.
func evaluate[T any](rawDefault json.RawMessage, details func(T) (T, openfeature.ResolutionDetail)) (evaluateResponse, error) {
	var def T
	if err := json.Unmarshal(rawDefault, &def); err != nil {
		return evaluateResponse{}, fmt.Errorf("default: %w", err)
	}
	v, d := details(def)
	return evaluateResponse{Value: v, Reason: string(d.Reason), ErrorCode: string(d.ErrorCode)}, nil
}

func (a *adapter) handleStatus(w http.ResponseWriter, _ *http.Request) {
	status := openfeature.NotReadyState
	if inst := a.instance(); inst != nil {
		status = inst.client.State()
	}
	writeJSON(w, map[string]string{"status": string(status)})
}

func (a *adapter) handleEvents(w http.ResponseWriter, _ *http.Request) {
	events := []eventJSON{}
	if inst := a.instance(); inst != nil {
		inst.mu.Lock()
		events = append(events, inst.events...)
		inst.mu.Unlock()
	}
	writeJSON(w, map[string]any{"events": events})
}

func (a *adapter) handleShutdown(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.shutdownLocked(r.Context())
	writeJSON(w, struct{}{})
}

// shutdownLocked shuts the current provider down. The last instance stays
// readable, so events and status can still be checked after a shutdown.
func (a *adapter) shutdownLocked(ctx context.Context) {
	if a.current == nil {
		return
	}
	if err := a.current.api.Shutdown(ctx); err != nil {
		a.log.Warn("shutting the provider down", "error", err)
	}
	a.current.cleanup()
}

func (a *adapter) instance() *instance {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.current
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, code int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}
