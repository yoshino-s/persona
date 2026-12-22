package todolist

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"

	"github.com/nwverse/persona/server/internal/apierr"
	"github.com/nwverse/persona/server/internal/proto"
)

// InFlight coalesces concurrent read builds with identical keys without retaining responses
// after completion. Invalidate detaches all active flights so reads arriving after a write
// never join a flight started before that write.
type InFlight[K comparable, V any] struct {
	mu      sync.Mutex
	entries map[K]*inFlightCall[V]
}

type inFlightCall[V any] struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	val     V
	err     error
}

// Invalidate detaches all currently active flights so subsequent reads start fresh.
func (g *InFlight[K, V]) Invalidate() {
	if g == nil {
		return
	}
	g.mu.Lock()
	clear(g.entries)
	g.mu.Unlock()
}

// Do runs fn once for concurrent callers sharing key. The shared execution context is canceled
// immediately if and only if every waiting caller cancels, while an individual canceled caller
// returns ctx.Err() without aborting other live waiters.
func (g *InFlight[K, V]) Do(ctx context.Context, key K, fn func(context.Context) (V, error)) (V, bool, error) {
	var zero V
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	if g == nil {
		v, err := fn(ctx)
		return v, false, err
	}

	g.mu.Lock()
	call := g.entries[key]
	shared := call != nil
	if !shared {
		flightCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		call = &inFlightCall[V]{
			done:    make(chan struct{}),
			cancel:  cancel,
			waiters: 1,
		}
		if g.entries == nil {
			g.entries = make(map[K]*inFlightCall[V])
		}
		g.entries[key] = call
		g.mu.Unlock()
		go g.run(key, call, flightCtx, fn)
	} else {
		call.waiters++
		g.mu.Unlock()
	}

	select {
	case <-call.done:
		return call.val, shared, call.err
	case <-ctx.Done():
		g.mu.Lock()
		call.waiters--
		if call.waiters == 0 {
			if g.entries[key] == call {
				delete(g.entries, key)
			}
			call.cancel()
		}
		g.mu.Unlock()
		return zero, shared, ctx.Err()
	}
}

func (g *InFlight[K, V]) run(key K, call *inFlightCall[V], flightCtx context.Context, fn func(context.Context) (V, error)) {
	defer func() {
		g.mu.Lock()
		if g.entries[key] == call {
			delete(g.entries, key)
		}
		g.mu.Unlock()
		call.cancel()
		close(call.done)
	}()
	call.val, call.err = fn(flightCtx)
}

// CollectMissingArchivedRows resolves archive rows missing from list for the requested session IDs.
// It checks ctx.Err() before every lookup so canceled requests exit in 0ms without fanning out reads
// or flooding logs with repeated context.Canceled lines.
func CollectMissingArchivedRows(
	ctx context.Context,
	list []proto.Session,
	want map[string]bool,
	fetch func(context.Context, string) (proto.Session, bool, error),
	logf func(string, ...any),
) ([]proto.Session, error) {
	if ctx != nil && ctx.Err() != nil {
		RejectInput(ctx)
		return nil, ctx.Err()
	}
	if len(list) >= len(want) {
		return list, nil
	}
	listed := make(map[string]bool, len(list))
	for i := range list {
		listed[list[i].SessionID] = true
	}
	for sid := range want {
		if ctx != nil && ctx.Err() != nil {
			RejectInput(ctx)
			return nil, ctx.Err()
		}
		if listed[sid] {
			continue
		}
		row, found, err := fetch(ctx, sid)
		if err != nil {
			RejectInput(ctx)
			if errors.Is(err, context.Canceled) || (ctx != nil && ctx.Err() != nil) {
				if !errors.Is(err, context.Canceled) && (ctx == nil || !errors.Is(ctx.Err(), context.Canceled)) && logf != nil {
					logf("load agent archives: %v", err)
				}
				return nil, cmp.Or(ctx.Err(), err)
			}
			if logf != nil {
				logf("load agent archives: %v", err)
			}
		}
		if found {
			list = append(list, row)
		}
	}
	return list, nil
}

// ServeJSONFlight coalesces concurrent JSON responses with identical keys without retaining
// responses after completion. Canceled callers exit immediately.
func ServeJSONFlight[K comparable](
	w http.ResponseWriter,
	r *http.Request,
	group *InFlight[K, []byte],
	key K,
	build func(context.Context) (any, error),
) {
	ctx := r.Context()
	body, _, err := group.Do(ctx, key, func(flightCtx context.Context) ([]byte, error) {
		val, err := build(flightCtx)
		if err != nil {
			return nil, err
		}
		if flightCtx.Err() != nil {
			return nil, flightCtx.Err()
		}
		raw, err := json.Marshal(val)
		if err != nil {
			return nil, err
		}
		return append(raw, '\n'), nil
	})
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		apierr.Write(w, http.StatusInternalServerError, err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = w.Write(body)
}

// FlightCache coordinates single-flight response builds over Replies[K] so concurrent
// identical list reads wait for one build while respecting caller cancellation.
type FlightCache[K comparable] struct {
	mu      sync.Mutex
	replies Replies[K]
	active  map[K]chan struct{}
}

// Stats exposes the underlying reply cache statistics.
func (c *FlightCache[K]) Stats() *CacheStats { return c.replies.Stats() }

// Entry returns the cached reply for key under the cache mutex.
func (c *FlightCache[K]) Entry(key K) *Reply {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.replies.Entry(key)
}

// Begin claims exclusive build rights for key, blocking while another goroutine builds
// the same key or until ctx is canceled.
func (c *FlightCache[K]) Begin(ctx context.Context, key K) (*Reply, func(*Reply)) {
	for ctx.Err() == nil {
		c.mu.Lock()
		if ready := c.active[key]; ready != nil {
			c.mu.Unlock()
			select {
			case <-ready:
			case <-ctx.Done():
			}
			continue
		}
		if c.active == nil {
			c.active = make(map[K]chan struct{})
		}
		ready := make(chan struct{})
		c.active[key] = ready
		entry := c.replies.Entry(key)
		c.mu.Unlock()
		return entry, func(reply *Reply) {
			c.mu.Lock()
			defer c.mu.Unlock()
			if reply != entry {
				c.replies.Replace(key, reply)
			}
			delete(c.active, key)
			close(ready)
		}
	}
	return nil, nil
}
