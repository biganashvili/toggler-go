package toggler

import (
	"bufio"
	"bytes"
	"context"
	"io"
)

// snapshotEvent is the type of the events that carry a snapshot (SPEC §4.2).
// Their id is the snapshot's version, which the snapshot also holds.
const snapshotEvent = "snapshot"

// sseEvent is one server-sent event, or a heartbeat comment (SPEC §4.2).
type sseEvent struct {
	ping bool // a ": ping" comment
	typ  string
	data []byte
}

// readEvents parses server-sent events from body and sends them on out until
// the body ends or ctx does. It closes out when it stops.
func readEvents(ctx context.Context, body io.Reader, out chan<- sseEvent) {
	defer close(out)
	send := func(e sseEvent) bool {
		select {
		case out <- e:
			return true
		case <-ctx.Done():
			return false
		}
	}
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 0, 64<<10), maxSnapshotBytes)
	var ev sseEvent
	var data [][]byte
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 { // the end of an event
			if ev.typ != "" || data != nil {
				ev.data = bytes.Join(data, []byte("\n"))
				if !send(ev) {
					return
				}
			}
			ev, data = sseEvent{}, nil
			continue
		}
		if line[0] == ':' { // a comment: the server's heartbeat
			if !send(sseEvent{ping: true}) {
				return
			}
			continue
		}
		field, value, _ := bytes.Cut(line, []byte(":"))
		value = bytes.TrimPrefix(value, []byte(" "))
		switch string(field) {
		case "event":
			ev.typ = string(value)
		case "data":
			data = append(data, bytes.Clone(value))
		}
	}
}
