// Package toggler is the Toggler OpenFeature provider for Go. It evaluates
// flags in-process from a snapshot it keeps up to date in the background, so
// evaluation never does I/O and never fails because the server is away
// (SPEC §7).
package toggler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/open-feature/go-sdk/openfeature"
)

// MinPollInterval is the shortest PollInterval a Provider uses.
const MinPollInterval = 5 * time.Second

// Mode is how a Provider learns about changes.
type Mode string

const (
	// ModePolling fetches the snapshot every PollInterval. The default.
	ModePolling Mode = "polling"
	// ModeStreaming keeps a server-sent event stream open, so changes arrive
	// within seconds, and polls while the stream keeps failing.
	ModeStreaming Mode = "streaming"
)

// Options configures a Provider (SPEC §7.1).
type Options struct {
	BaseURL        string
	SDKKey         string
	Mode           Mode
	PollInterval   time.Duration
	Bootstrap      []byte // a snapshot in the GET /sdk/v1/flags format
	BootstrapFile  string // or the path of a file holding one
	RequestTimeout time.Duration
	StaleAfter     time.Duration
	// DisableUsageReporting stops the provider reporting how often each flag
	// is evaluated (SPEC §7.1 usageReporting: false). Reporting is on by
	// default.
	DisableUsageReporting bool
	HTTPClient            *http.Client
	Logger                *slog.Logger
}

const providerName = "toggler"

// Provider is an OpenFeature provider.
type Provider struct {
	opts    Options
	client  *client
	log     *slog.Logger
	current atomic.Pointer[snapshot] // nil until the first snapshot
	events  chan openfeature.Event
	usage   *usage // nil when usage reporting is off

	ctx      context.Context // ends at Shutdown
	mu       sync.Mutex      // orders starting the loop against Shutdown
	stop     context.CancelFunc
	stopped  sync.WaitGroup
	stopOnce sync.Once
}

// New returns a Provider.
func New(opts Options) (*Provider, error) {
	if opts.BaseURL == "" || opts.SDKKey == "" {
		return nil, errors.New("toggler: BaseURL and SDKKey are required")
	}
	if opts.Bootstrap != nil && opts.BootstrapFile != "" {
		return nil, errors.New("toggler: give Bootstrap or BootstrapFile, not both")
	}
	switch opts.Mode {
	case "":
		opts.Mode = ModePolling
	case ModePolling, ModeStreaming:
	default:
		return nil, fmt.Errorf("toggler: Mode must be %q or %q, not %q", ModePolling, ModeStreaming, opts.Mode)
	}
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{}
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	opts.Logger = opts.Logger.With("provider", providerName)
	switch {
	case opts.PollInterval == 0:
		opts.PollInterval = 30 * time.Second
	case opts.PollInterval < MinPollInterval:
		opts.Logger.Warn("PollInterval is below the minimum; using the minimum", "given", opts.PollInterval, "minimum", MinPollInterval)
		opts.PollInterval = MinPollInterval
	}
	if opts.RequestTimeout == 0 {
		opts.RequestTimeout = 10 * time.Second
	}
	if opts.StaleAfter == 0 {
		opts.StaleAfter = 5 * time.Minute
	}
	base := strings.TrimRight(opts.BaseURL, "/")
	ctx, stop := context.WithCancel(context.Background())
	var u *usage
	if !opts.DisableUsageReporting {
		u = newUsage()
	}
	return &Provider{
		opts: opts,
		client: &client{
			http:      opts.HTTPClient,
			url:       base + "/sdk/v1/flags",
			streamURL: base + "/sdk/v1/stream",
			usageURL:  base + "/sdk/v1/usage",
			key:       opts.SDKKey,
			timeout:   opts.RequestTimeout,
		},
		log:    opts.Logger,
		events: make(chan openfeature.Event, 16),
		usage:  u,
		ctx:    ctx,
		stop:   stop,
	}, nil
}

// Metadata names the provider.
func (p *Provider) Metadata() openfeature.Metadata { return openfeature.Metadata{Name: providerName} }

// Hooks returns no hooks.
func (p *Provider) Hooks() []openfeature.Hook { return nil }

// EventChannel delivers the provider's events to OpenFeature.
func (p *Provider) EventChannel() <-chan openfeature.Event { return p.events }

// Init loads the bootstrap, if any, which makes the provider READY at once.
// Otherwise it waits for the first snapshot, from a fetch or the stream,
// for at most RequestTimeout. Without one it returns an error, which
// OpenFeature reports as ERROR with a PROVIDER_ERROR event, and keeps trying
// in the background: PROVIDER_READY follows the first snapshot (SPEC §7.2.1).
// Either way it then keeps the snapshot up to date.
func (p *Provider) Init(openfeature.EvaluationContext) error {
	l := &loop{
		client:  p.client,
		current: &p.current,
		events:  p.events,
		log:     p.log,
		opts:    p.opts,
	}
	var first chan error
	if bootstrap := p.loadBootstrap(); bootstrap != nil {
		p.current.Store(bootstrap)
		l.status = serving
	} else {
		first = make(chan error, 1)
		l.first = first
	}
	p.mu.Lock()
	if p.ctx.Err() == nil { // not shut down meanwhile
		p.stopped.Go(func() { l.run(p.ctx) })
		if p.usage != nil {
			p.stopped.Go(func() { p.reportUsage(p.ctx) })
		}
	}
	p.mu.Unlock()
	if first == nil {
		return nil
	}
	select {
	case err := <-first:
		return err
	case <-p.ctx.Done():
		return p.ctx.Err()
	}
}

// loadBootstrap returns the bootstrap snapshot, or nil if there is none or it
// can't be used, which is logged: a bad bootstrap must not stop the app.
func (p *Provider) loadBootstrap() *snapshot {
	body, source := p.opts.Bootstrap, "Bootstrap"
	if p.opts.BootstrapFile != "" {
		source = p.opts.BootstrapFile
		var err error
		if body, err = os.ReadFile(p.opts.BootstrapFile); err != nil {
			p.log.Error("can't read the bootstrap file; starting without it", "error", err)
			return nil
		}
	}
	if body == nil {
		return nil
	}
	snap, err := parseSnapshot(body)
	if err != nil {
		p.log.Error("can't use the bootstrap; starting without it", "source", source, "error", err)
		return nil
	}
	return snap
}

// Shutdown stops the background work and sends the usage counted since the
// last report, waiting at most RequestTimeout for it.
func (p *Provider) Shutdown() {
	p.stopOnce.Do(func() {
		p.mu.Lock()
		p.stop()
		p.mu.Unlock()
		p.stopped.Wait()
		if p.usage != nil {
			p.flushUsage()
		}
	})
}
