package toggler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// maxSnapshotBytes bounds what one fetch or stream event reads.
const maxSnapshotBytes = 64 << 20

// client talks to the SDK endpoints (SPEC §4.1–4.3).
type client struct {
	http      *http.Client
	url       string // GET /sdk/v1/flags
	streamURL string // GET /sdk/v1/stream
	usageURL  string // POST /sdk/v1/usage
	key       string
	timeout   time.Duration
}

type fetchResult struct {
	snap         *snapshot // nil when not modified or failed
	unauthorized bool
	err          error
}

// fetch gets the snapshot with GET /sdk/v1/flags, sending etag as
// If-None-Match if it isn't empty.
func (c *client) fetch(ctx context.Context, etag string) fetchResult {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	resp, res := c.get(ctx, c.url, "fetching flags", "If-None-Match", etag)
	if resp == nil {
		return res
	}
	defer func() {
		// Drain a little so the connection can be reused.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode == http.StatusNotModified {
		return fetchResult{}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxSnapshotBytes))
	if err != nil {
		return fetchResult{err: fmt.Errorf("fetching flags: %w", err)}
	}
	snap, err := parseSnapshot(body)
	if err != nil {
		return fetchResult{err: fmt.Errorf("fetching flags: %w", err)}
	}
	snap.etag = resp.Header.Get("ETag")
	return fetchResult{snap: snap}
}

// openStream opens GET /sdk/v1/stream, resuming after lastID if it isn't
// empty. The request timeout covers only the wait for the response headers;
// the stream itself lasts until ctx ends or the body is closed.
func (c *client) openStream(ctx context.Context, lastID string) (io.ReadCloser, fetchResult) {
	ctx, cancel := context.WithCancel(ctx)
	headers := time.AfterFunc(c.timeout, cancel)
	resp, res := c.get(ctx, c.streamURL, "opening the stream", "Last-Event-ID", lastID)
	if !headers.Stop() && resp != nil {
		_ = resp.Body.Close()
		resp, res = nil, fetchResult{err: fmt.Errorf("opening the stream: %w", context.DeadlineExceeded)}
	}
	if resp == nil {
		cancel()
		return nil, res
	}
	return &streamBody{ReadCloser: resp.Body, cancel: cancel}, fetchResult{}
}

// get sends an authenticated GET with one optional header. It returns the
// response if the status is 200, or 304 for flags; otherwise nil and the
// failure, which what describes.
func (c *client) get(ctx context.Context, url, what, header, value string) (*http.Response, fetchResult) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fetchResult{err: fmt.Errorf("%s: %w", what, err)}
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	if value != "" {
		req.Header.Set(header, value)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fetchResult{err: fmt.Errorf("%s: %w", what, err)}
	}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusNotModified:
		return resp, fetchResult{}
	}
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized {
		return nil, fetchResult{unauthorized: true, err: fmt.Errorf("%s: %w", what, errKeyRejected)}
	}
	return nil, fetchResult{err: fmt.Errorf("%s: unexpected status %d", what, resp.StatusCode)}
}

var errKeyRejected = errors.New("the SDK key was rejected (401)")

// streamBody ends the stream's request when the body is closed.
type streamBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *streamBody) Close() error {
	b.cancel()
	return b.ReadCloser.Close()
}
