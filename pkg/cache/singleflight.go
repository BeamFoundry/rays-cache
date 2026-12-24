package cache

import (
	"context"
	"fmt"
	"sync"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

type flightCall[V any] struct {
	err  Error
	done chan struct{}
	val  Optional[V]
}

type flightGroup[K comparable, V any] struct {
	calls map[K]*flightCall[V]
	mu    sync.Mutex
}

func newFlightGroup[K comparable, V any]() *flightGroup[K, V] {
	return &flightGroup[K, V]{
		calls: make(map[K]*flightCall[V]),
	}
}

// Forget detaches any in-flight call for key so callers arriving after a Delete
// start a fresh load instead of joining a stale in-flight result.
func (g *flightGroup[K, V]) Forget(key K) {
	g.mu.Lock()
	delete(g.calls, key)
	g.mu.Unlock()
}

// ForgetAll detaches all in-flight calls so callers arriving after a Clear
// start fresh loads instead of joining stale in-flight results.
func (g *flightGroup[K, V]) ForgetAll() {
	g.mu.Lock()
	clear(g.calls)
	g.mu.Unlock()
}

// Do coalesces concurrent calls for the same key. If ctx is canceled while waiting on an in-flight
// call started by another caller, only the canceled caller returns early without aborting the shared load.
// Panics inside fn are recovered and returned as a PanicError so no key can ever become stuck.
func (g *flightGroup[K, V]) Do(
	ctx context.Context,
	key K,
	fn func(context.Context) (Optional[V], Error),
) (Optional[V], Error, bool) {
	g.mu.Lock()
	if existing, ok := g.calls[key]; ok {
		g.mu.Unlock()
		select {
		case <-existing.done:
			return existing.val, existing.err, true
		case <-ctx.Done():
			return OptionalEmpty[V](), NewCacheWrappedError(CacheErrorName, ctx.Err()), true
		}
	}

	call := &flightCall[V]{done: make(chan struct{})}
	g.calls[key] = call
	g.mu.Unlock()

	go func() {
		defer func() {
			if rec := recover(); rec != nil {
				if e, ok := rec.(Error); ok {
					call.err = e
				} else {
					call.err = NewCacheError("PanicError", fmt.Sprintf("cache loader panic: %v", rec))
				}
				call.val = OptionalEmpty[V]()
			}
			g.mu.Lock()
			if g.calls[key] == call {
				delete(g.calls, key)
			}
			g.mu.Unlock()
			close(call.done)
		}()
		call.val, call.err = fn(context.WithoutCancel(ctx))
	}()

	select {
	case <-call.done:
		return call.val, call.err, false
	case <-ctx.Done():
		return OptionalEmpty[V](), NewCacheWrappedError(CacheErrorName, ctx.Err()), false
	}
}
