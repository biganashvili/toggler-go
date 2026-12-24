package toggler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// Usage reporting (SPEC §7.2.7): evaluations are counted per flag key and
// sent to POST /sdk/v1/usage every usageInterval. A failed report drops its
// window: counts are never retried and never pile up, so a server that is
// away costs no memory.
const (
	usageInterval = time.Minute
	maxUsageKeys  = 10_000
)

// usage counts evaluations for the current window.
type usage struct {
	mu     sync.Mutex
	counts map[string]int64
	start  time.Time // when the window began
}

func newUsage() *usage {
	return &usage{counts: map[string]int64{}, start: time.Now()}
}

// count adds one evaluation of key. Once the window holds maxUsageKeys
// keys, evaluations of other keys go uncounted. A nil usage counts nothing.
func (u *usage) count(key string) {
	if u == nil {
		return
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if _, ok := u.counts[key]; ok || len(u.counts) < maxUsageKeys {
		u.counts[key]++
	}
}

// usageReport is the POST /sdk/v1/usage body (SPEC §4.3).
type usageReport struct {
	WindowStart time.Time        `json:"window_start"`
	WindowEnd   time.Time        `json:"window_end"`
	Flags       map[string]int64 `json:"flags"`
}

// take ends the window at now and starts the next. It returns nil if nothing
// was counted.
func (u *usage) take(now time.Time) *usageReport {
	u.mu.Lock()
	defer u.mu.Unlock()
	start, counts := u.start, u.counts
	u.start = now
	if len(counts) == 0 {
		return nil
	}
	u.counts = make(map[string]int64, len(counts))
	return &usageReport{WindowStart: start.UTC(), WindowEnd: now.UTC(), Flags: counts}
}

// reportUsage flushes every usageInterval until ctx ends. Shutdown sends the
// last window.
func (p *Provider) reportUsage(ctx context.Context) {
	t := time.NewTicker(usageInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			p.flushUsage()
		}
	}
}

// flushUsage sends the window's counts, or drops them if that fails. It
// doesn't use the provider's context, so Shutdown lets a report in flight
// finish; the request timeout bounds it.
func (p *Provider) flushUsage() {
	report := p.usage.take(time.Now())
	if report == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), p.opts.RequestTimeout)
	defer cancel()
	if err := p.client.report(ctx, report); err != nil {
		p.log.Warn("can't report usage; dropping this window's counts", "error", err, "flags", len(report.Flags))
	}
}

// report sends a usage report with POST /sdk/v1/usage.
func (c *client) report(ctx context.Context, report *usageReport) error {
	body, err := json.Marshal(report)
	if err != nil {
		return fmt.Errorf("reporting usage: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.usageURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("reporting usage: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("reporting usage: %w", err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusUnauthorized:
		return fmt.Errorf("reporting usage: %w", errKeyRejected)
	case resp.StatusCode < 200 || resp.StatusCode > 299:
		return fmt.Errorf("reporting usage: unexpected status %d", resp.StatusCode)
	}
	return nil
}
