package toggler

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
)

// flagType is a flag's type as the server names it (SPEC §4.1).
type flagType string

const (
	typeBoolean flagType = "boolean"
	typeString  flagType = "string"
	typeNumber  flagType = "number"
	typeObject  flagType = "object"
)

// snapshot is one version of an environment's flags. It is never changed
// after it is built.
type snapshot struct {
	etag    string
	version int64 // the server's version, also the stream's event id
	flags   map[string]flag
}

type flag struct {
	typ flagType
	raw json.RawMessage // the value as served, for objects and comparison
	val any             // the decoded value; numbers are json.Number
}

func parseSnapshot(body []byte) (*snapshot, error) {
	var doc struct {
		Version int64 `json:"version"`
		Flags   map[string]struct {
			Type  flagType        `json:"type"`
			Value json.RawMessage `json:"value"`
		} `json:"flags"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("reading snapshot: %w", err)
	}
	s := &snapshot{version: doc.Version, flags: make(map[string]flag, len(doc.Flags))}
	for key, f := range doc.Flags {
		var v any
		dec := json.NewDecoder(bytes.NewReader(f.Value))
		dec.UseNumber()
		if err := dec.Decode(&v); err != nil {
			return nil, fmt.Errorf("reading snapshot: flag %q: %w", key, err)
		}
		s.flags[key] = flag{typ: f.Type, raw: f.Value, val: v}
	}
	return s, nil
}

// changedKeys lists the flags added, removed or changed (type or value)
// between two snapshots.
func changedKeys(old, next *snapshot) []string {
	var keys []string
	for key, f := range next.flags {
		if o, ok := old.flags[key]; !ok || o.typ != f.typ || !reflect.DeepEqual(o.val, f.val) {
			keys = append(keys, key)
		}
	}
	for key := range old.flags {
		if _, ok := next.flags[key]; !ok {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	return keys
}
