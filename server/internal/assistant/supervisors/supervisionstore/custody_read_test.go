package supervisionstore_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nwverse/persona/server/internal/assistant/supervisors/supervisionstore"
)

func TestCustodyReadGateEarlyExitOnCanceledContext(t *testing.T) {
	gate := supervisionstore.NewCustodyReadGate(2)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var reads atomic.Int32
	var logs atomic.Int32
	row, ok := supervisionstore.ReadCustodyRow[string](ctx, gate, "box-1", "sess-1", func(context.Context, string, string) (*string, error) {
		reads.Add(1)
		v := "parent"
		return &v, nil
	}, func(string, ...any) {
		logs.Add(1)
	})
	if ok || row != nil {
		t.Fatalf("canceled context should return (nil, false), got (%v, %v)", row, ok)
	}
	if reads.Load() != 0 {
		t.Fatalf("expected 0 store reads after cancellation, got %d", reads.Load())
	}
	if logs.Load() != 0 {
		t.Fatalf("expected 0 log lines after cancellation, got %d", logs.Load())
	}
}

func TestCustodyReadGateBoundsConcurrencyAndCancelsWaiters(t *testing.T) {
	const limit = 2
	gate := supervisionstore.NewCustodyReadGate(limit)
	release := make(chan struct{})
	started := make(chan struct{}, limit)

	var active, peak atomic.Int32
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = gate.Do(context.Background(), func(context.Context) error {
				cur := active.Add(1)
				for {
					prev := peak.Load()
					if cur <= prev || peak.CompareAndSwap(prev, cur) {
						break
					}
				}
				select {
				case started <- struct{}{}:
				default:
				}
				<-release
				active.Add(-1)
				return nil
			})
		}()
	}

	for range limit {
		<-started
	}

	waitCtx, waitCancel := context.WithCancel(context.Background())
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- gate.Do(waitCtx, func(context.Context) error {
			t.Error("canceled waiter must not execute store read")
			return nil
		})
	}()
	// Cancel immediately while all slots are occupied; waiter must exit without waiting for release.
	waitCancel()
	select {
	case err := <-waitDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiter error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled waiter blocked while gate was saturated")
	}

	close(release)
	wg.Wait()
	if peak.Load() > limit {
		t.Fatalf("peak concurrent custody reads = %d, want <= %d", peak.Load(), limit)
	}
}

func TestReadCustodyRowLogsRealErrorsAndSilencesCancel(t *testing.T) {
	gate := supervisionstore.NewCustodyReadGate(2)

	var logs atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	row, ok := supervisionstore.ReadCustodyRow[string](ctx, gate, "box-1", "sess-cancel", func(context.Context, string, string) (*string, error) {
		cancel()
		return nil, context.Canceled
	}, func(string, ...any) {
		logs.Add(1)
	})
	if ok || row != nil {
		t.Fatalf("in-flight cancel should return (nil, false), got (%v, %v)", row, ok)
	}
	if logs.Load() != 0 {
		t.Fatalf("expected 0 logs on context.Canceled, got %d", logs.Load())
	}

	row, ok = supervisionstore.ReadCustodyRow[string](context.Background(), gate, "box-1", "sess-err", func(context.Context, string, string) (*string, error) {
		return nil, errors.New("db unavailable")
	}, func(string, ...any) {
		logs.Add(1)
	})
	if !ok || row != nil {
		t.Fatalf("non-cancel error should allow fallback (nil, true), got (%v, %v)", row, ok)
	}
	if logs.Load() != 1 {
		t.Fatalf("expected 1 log on real DB error, got %d", logs.Load())
	}
}

func TestWalkCustodyChainStopsImmediatelyOnCancel(t *testing.T) {
	type link struct {
		isAgent bool
		machine string
		session string
	}
	ctx, cancel := context.WithCancel(context.Background())
	var steps atomic.Int32
	rows, convs := supervisionstore.WalkCustodyChain(ctx, 8, "box-1", "child-0", func(_ context.Context, _ string, sid string) []link {
		n := steps.Add(1)
		if n == 2 {
			cancel()
		}
		return []link{{isAgent: true, machine: "box-1", session: sid + "-parent"}}
	}, func(l link) (bool, string, string) {
		return l.isAgent, l.machine, l.session
	})
	if steps.Load() != 2 {
		t.Fatalf("walk executed %d steps, want 2 (stop immediately after cancel)", steps.Load())
	}
	if len(rows) != 0 || len(convs) != 0 {
		t.Fatalf("canceled walk should return empty facts, got rows=%d convs=%d", len(rows), len(convs))
	}
}
