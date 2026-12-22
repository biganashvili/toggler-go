package toggler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"
)

// maxSnapshotBytes bounds what one fetch reads.
const maxSnapshotBytes = 64 << 20

// client fetches snapshots with GET /sdk/v1/flags (SPEC §4.1).
type client struct {
	http    *http.Client
	url     string
	key     string
	timeout time.Duration
}

type fetchResult struct {
	snap         *snapshot // nil when not modified or failed
	notModified  bool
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
		return fetchResult{notModified: true}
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
