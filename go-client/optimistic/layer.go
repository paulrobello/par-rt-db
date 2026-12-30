// go-client/optimistic/layer.go
package optimistic

// The Layer glues the pure projection to a mutation applier: overlay first,
// then drop the overlay when the call ends. A server pushes a queryUpdate
// before it replies, so whatever Observe holds by then is the truth.

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/paulrobello/par-rt-db/go-client/wire"
)

// timeNowMs is the overlay timestamp source (wall clock; overlays are
// reconciled by the authoritative update anyway).
func timeNowMs() int64 { return time.Now().UnixMilli() }

// MutationApplier is the minimal interface an HTTP or WS client satisfies.
type MutationApplier interface {
	Mutate(ctx context.Context, txn wire.Transaction, idempotencyKey string) ([]wire.StepResult, error)
}

// Layer overlays projected results for tracked queries.
type Layer struct {
	applier MutationApplier

	mu    sync.Mutex
	cache map[string]entry // canonical query marshal → cached result
}

type entry struct {
	observed wire.JSONValue // last authoritative result
	shown    wire.JSONValue // observed, or an overlay while a call is in flight
}

// New builds a Layer over an applier.
func New(applier MutationApplier) *Layer {
	return &Layer{applier: applier, cache: map[string]entry{}}
}

// Observe records the authoritative result for a query (call on every
// queryUpdate so overlays reconcile).
func (l *Layer) Observe(query wire.Query, value wire.JSONValue) {
	key, err := canonicalKey(query)
	if err != nil {
		return
	}
	l.mu.Lock()
	l.cache[key] = entry{observed: value, shown: value}
	l.mu.Unlock()
}

// Value returns the query's overlaid result while a call is in flight and
// otherwise the last observed one. A call that ends drops the query's overlay,
// including what a concurrent call added. It reports false for a query that was never
// observed. The result is shared: do not modify it.
func (l *Layer) Value(query wire.Query) (wire.JSONValue, bool) {
	key, err := canonicalKey(query)
	if err != nil {
		return nil, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	e, ok := l.cache[key]
	return e.shown, ok
}

// Apply projects txn onto every tracked query that the txn touches, sends
// the mutation, and drops those overlays when the call ends, on success and on
// failure.
func (l *Layer) Apply(ctx context.Context, txn wire.Transaction, queries []wire.Query, idempotencyKey string) ([]wire.StepResult, error) {
	defer l.restore(l.overlay(txn, queries))
	results, err := l.applier.Mutate(ctx, txn, idempotencyKey)
	if err != nil {
		return nil, err
	}
	return results, nil
}

// overlay projects txn onto the shown values and returns the keys it changed.
func (l *Layer) overlay(txn wire.Transaction, queries []wire.Query) []string {
	now := timeNowMs()
	var keys []string
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, q := range queries {
		key, err := canonicalKey(q)
		if err != nil {
			continue
		}
		e, ok := l.cache[key]
		if !ok {
			continue
		}
		if proj := Project(q, e.shown, txn, now); proj.Kind == ProjectionOverlaid {
			e.shown = proj.Value
			l.cache[key] = e
			keys = append(keys, key)
		}
	}
	return keys
}

// restore shows the observed value again for keys.
func (l *Layer) restore(keys []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, key := range keys {
		e := l.cache[key]
		e.shown = e.observed
		l.cache[key] = e
	}
}

// canonicalKey marshals the query — the marshal output is canonical.
func canonicalKey(q wire.Query) (string, error) {
	b, err := json.Marshal(q)
	if err != nil {
		return "", err
	}
	return string(b), nil
}
