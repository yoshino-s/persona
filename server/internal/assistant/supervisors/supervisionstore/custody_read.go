package supervisionstore

import (
	"context"
	"errors"
	"sync"
)

// DefaultCustodyReadConcurrency caps concurrent custody store reads across active traversals
// so a burst of slow or canceled requests cannot exhaust the database connection pool.
const DefaultCustodyReadConcurrency = 16

// CustodyReadGate bounds concurrent custody store reads with immediate context cancellation.
// The zero value is ready for use with DefaultCustodyReadConcurrency.
type CustodyReadGate struct {
	once  sync.Once
	limit int
	sem   chan struct{}
}

// NewCustodyReadGate returns a gate allowing at most limit concurrent custody reads.
// Non-positive limits default to DefaultCustodyReadConcurrency.
func NewCustodyReadGate(limit int) *CustodyReadGate {
	if limit <= 0 {
		limit = DefaultCustodyReadConcurrency
	}
	return &CustodyReadGate{limit: limit}
}

func (g *CustodyReadGate) slots() chan struct{} {
	g.once.Do(func() {
		n := g.limit
		if n <= 0 {
			n = DefaultCustodyReadConcurrency
		}
		g.sem = make(chan struct{}, n)
	})
	return g.sem
}

// Do runs read while holding one concurrency slot. An already-ended context returns immediately
// without acquiring a slot or invoking read.
func (g *CustodyReadGate) Do(ctx context.Context, read func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if g == nil {
		return read(ctx)
	}
	sem := g.slots()
	select {
	case sem <- struct{}{}:
		defer func() { <-sem }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return read(ctx)
}

// IsContextCanceled reports whether err or ctx reflects an explicit cancellation (for example,
// a disconnected HTTP client) whose read failures should abort quietly without flooding logs.
func IsContextCanceled(ctx context.Context, err error) bool {
	return errors.Is(err, context.Canceled) || (ctx != nil && errors.Is(ctx.Err(), context.Canceled))
}

// IsContextEnded reports whether ctx has ended or err is a context cancellation/deadline error.
func IsContextEnded(ctx context.Context, err error) bool {
	return (ctx != nil && ctx.Err() != nil) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// ReadCustodyRow executes a bounded, context-aware custody lookup for machine/session.
// It returns (nil, false) when ctx has ended so callers can abort immediately without fallback
// lookups or repeated cancel log lines. Non-context errors are logged once and return (nil, true)
// so callers may still consult in-memory fallbacks.
func ReadCustodyRow[Row any](
	ctx context.Context,
	gate *CustodyReadGate,
	machine, session string,
	fetch func(context.Context, string, string) (*Row, error),
	logf func(string, ...any),
) (*Row, bool) {
	if ctx != nil && ctx.Err() != nil {
		return nil, false
	}
	var row *Row
	err := gate.Do(ctx, func(callCtx context.Context) error {
		var readErr error
		row, readErr = fetch(callCtx, machine, session)
		return readErr
	})
	if err != nil {
		if IsContextEnded(ctx, err) {
			if !IsContextCanceled(ctx, err) && (ctx == nil || ctx.Err() == nil) && logf != nil {
				logf("custody: read %s/%s: %v", machine, session, err)
			}
			return nil, false
		}
		if logf != nil {
			logf("custody: read %s/%s: %v", machine, session, err)
		}
		return nil, true
	}
	return row, true
}

// WalkCustodyChain traverses up to maxDepth parent hops from startMachine/startSession, checking
// ctx.Err() before every step and after every read so canceled requests stop in 0ms.
func WalkCustodyChain[Row any](
	ctx context.Context,
	maxDepth int,
	startMachine, startSession string,
	read func(context.Context, string, string) []Row,
	parentOf func(Row) (isAgent bool, parentMachine, parentSession string),
) ([]Row, map[string]bool) {
	if maxDepth <= 0 || (ctx != nil && ctx.Err() != nil) {
		return nil, nil
	}
	var rows []Row
	conversations := map[string]bool{}
	seen := map[[2]string]bool{}
	m, sid := startMachine, startSession
	for range maxDepth {
		if ctx != nil && ctx.Err() != nil {
			return nil, nil
		}
		if seen[[2]string{m, sid}] {
			break
		}
		seen[[2]string{m, sid}] = true
		found := read(ctx, m, sid)
		if ctx != nil && ctx.Err() != nil {
			return nil, nil
		}
		if len(found) == 0 {
			break
		}
		rows = append(rows, found...)
		isAgent, pm, ps := parentOf(found[0])
		if !isAgent {
			conversations[ps] = true
			break
		}
		m, sid = pm, ps
	}
	return rows, conversations
}
