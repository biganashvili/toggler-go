package toggler

import (
	"context"
	"encoding/json"

	"github.com/open-feature/go-sdk/openfeature"
)

// Evaluation is in-process, from the current snapshot, with no I/O, and
// never panics (SPEC §7.2.2).

// BooleanEvaluation evaluates a boolean flag.
func (p *Provider) BooleanEvaluation(_ context.Context, key string, def bool, _ openfeature.FlattenedContext) openfeature.BoolResolutionDetail {
	return resolve(p, key, def, typeBoolean, func(f flag) (bool, bool) {
		v, ok := f.val.(bool)
		return v, ok
	})
}

// StringEvaluation evaluates a string flag.
func (p *Provider) StringEvaluation(_ context.Context, key string, def string, _ openfeature.FlattenedContext) openfeature.StringResolutionDetail {
	return resolve(p, key, def, typeString, func(f flag) (string, bool) {
		v, ok := f.val.(string)
		return v, ok
	})
}

// FloatEvaluation evaluates a number flag.
func (p *Provider) FloatEvaluation(_ context.Context, key string, def float64, _ openfeature.FlattenedContext) openfeature.FloatResolutionDetail {
	return resolve(p, key, def, typeNumber, func(f flag) (float64, bool) {
		n, ok := f.val.(json.Number)
		if !ok {
			return 0, false
		}
		v, err := n.Float64()
		return v, err == nil
	})
}

// IntEvaluation evaluates a number flag whose value is a whole number.
func (p *Provider) IntEvaluation(_ context.Context, key string, def int64, _ openfeature.FlattenedContext) openfeature.IntResolutionDetail {
	return resolve(p, key, def, typeNumber, func(f flag) (int64, bool) {
		n, ok := f.val.(json.Number)
		if !ok {
			return 0, false
		}
		v, err := n.Int64()
		return v, err == nil
	})
}

// ObjectEvaluation evaluates an object (JSON) flag. Each call returns a
// fresh copy, so callers may change it.
func (p *Provider) ObjectEvaluation(_ context.Context, key string, def any, _ openfeature.FlattenedContext) openfeature.InterfaceResolutionDetail {
	return resolve(p, key, def, typeObject, func(f flag) (any, bool) {
		var v any
		return v, json.Unmarshal(f.raw, &v) == nil
	})
}

func resolve[T any](p *Provider, key string, def T, typ flagType, value func(flag) (T, bool)) openfeature.GenericResolutionDetail[T] {
	snap := p.current.Load()
	if snap == nil {
		return failed(def, openfeature.NewProviderNotReadyResolutionError("no snapshot yet"))
	}
	f, found := snap.flags[key]
	if !found {
		return failed(def, openfeature.NewFlagNotFoundResolutionError("flag "+key+" is not in the snapshot"))
	}
	p.usage.count(key) // only keys in the snapshot, which the server knows
	v, ok := value(f)
	if f.typ != typ || !ok {
		return failed(def, openfeature.NewTypeMismatchResolutionError("flag "+key+" is a "+string(f.typ)))
	}
	return openfeature.GenericResolutionDetail[T]{
		Value:                    v,
		ProviderResolutionDetail: openfeature.ProviderResolutionDetail{Reason: openfeature.StaticReason},
	}
}

func failed[T any](def T, err openfeature.ResolutionError) openfeature.GenericResolutionDetail[T] {
	return openfeature.GenericResolutionDetail[T]{
		Value:                    def,
		ProviderResolutionDetail: openfeature.ProviderResolutionDetail{Reason: openfeature.ErrorReason, ResolutionError: err},
	}
}
