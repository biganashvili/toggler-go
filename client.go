package toggler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// maxSnapshotBytes bounds what one fetch reads.
const maxSnapshotBytes = 64 << 20

// client fetches snapshots with GET /sdk/v1/flags (SPEC §4.1).
type client struct {
	http      *http.Client
	url       string // GET /sdk/v1/flags
	streamURL string // GET /sdk/v1/stream
	key       string
	timeout   time.Duration
}

type fetchResult struct {
	snap         *snapshot // nil when not modified or failed
	unauthorized bool
	err          error
}

func (c *client) fetch(ctx context.Context, etag string) fetchResult {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url, nil)
	if err != nil {
		return fetchResult{err: err}
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fetchResult{err: fmt.Errorf("fetching flags: %w", err)}
	}
	defer func() {
		// Drain a little so the connection can be reused.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		_ = resp.Body.Close()
	}()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusNotModified:
		return fetchResult{} // not modified
	case http.StatusUnauthorized:
		return fetchResult{unauthorized: true, err: fmt.Errorf("fetching flags: the SDK key was rejected (401)")}
	default:
		return fetchResult{err: fmt.Errorf("fetching flags: unexpected status %d", resp.StatusCode)}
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

// openStream opens GET /sdk/v1/stream (SPEC §4.2), resuming after lastID if
// it isn't empty. The timeout covers only the wait for the response headers;
// the stream itself lasts until ctx ends or the body is closed.
func (c *client) openStream(ctx context.Context, lastID string) (io.ReadCloser, fetchResult) {
	ctx, cancel := context.WithCancel(ctx)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.streamURL, nil)
	if err != nil {
		cancel()
		return nil, fetchResult{err: err}
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	req.Header.Set("Accept", "text/event-stream")
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	timeout := time.AfterFunc(c.timeout, cancel)
	resp, err := c.http.Do(req)
	if !timeout.Stop() && err == nil {
		_ = resp.Body.Close()
		err = context.DeadlineExceeded
	}
	if err != nil {
		cancel()
		return nil, fetchResult{err: fmt.Errorf("opening the stream: %w", err)}
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		cancel()
		if resp.StatusCode == http.StatusUnauthorized {
			return nil, fetchResult{unauthorized: true, err: errors.New("opening the stream: the SDK key was rejected (401)")}
		}
		return nil, fetchResult{err: fmt.Errorf("opening the stream: unexpected status %d", resp.StatusCode)}
	}
	return &streamBody{ReadCloser: resp.Body, cancel: cancel}, fetchResult{}
}

// streamBody ends the stream's request when the body is closed.
type streamBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *streamBody) Close() error {
	b.cancel()
	return b.ReadCloser.Close()
}
