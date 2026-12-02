// Package opbudget lets you define resource limits for an entire operation,
// not just individual function calls.
//
// A Budget combines a shared deadline with named counters (HTTP calls, SQL
// queries, retries, bytes, ...). Attach it to a context with Budget.Context
// and charge it from anywhere down the call tree with Consume.
package opbudget

import (
	"context"
	"maps"
	"sync"
	"sync/atomic"
	"time"
)

// Budget tracks resource consumption for a single operation. It is safe for
// concurrent use.
type Budget struct {
	name        string
	parent      *Budget
	createdAt   time.Time
	deadline    time.Time // zero means no deadline
	limits      map[string]int64
	conc        map[string]int64 // concurrency limits
	acquireWait map[string]time.Duration
	cancelAll   bool            // cancel contexts on any rejected charge
	cancelOn    map[string]bool // ... or on a rejected charge of these resources
	observer    func(Event)

	expiredSeen atomic.Bool // an Expired event was reported

	mu       sync.Mutex
	used     map[string]int64
	inFlight map[string]int64
	queues   map[string][]*waiter // Acquire callers blocked here, in arrival order

	// Set only with WithCancelOnExceed: the contexts handed out by Context,
	// and the error that cancelled them once a charge was rejected.
	cancels   map[uint64]context.CancelCauseFunc
	nextID    uint64
	cancelErr error
}

// New creates a root budget. The timeout (if any) starts counting now.
func New(opts ...Option) *Budget {
	return newBudget(nil, opts)
}

// Child creates a budget nested in b. Consumption in the child is also charged
// to b (and its ancestors), so the child can never spend more than its parent
// allows. The child's deadline is the earliest of its own and its parent's.
func (b *Budget) Child(opts ...Option) *Budget {
	return newBudget(b, opts)
}

func newBudget(parent *Budget, opts []Option) *Budget {
	c := config{
		limits:      make(map[string]int64),
		conc:        make(map[string]int64),
		acquireWait: make(map[string]time.Duration),
		cancelOn:    make(map[string]bool),
	}
	for _, opt := range opts {
		opt(&c)
	}

	now := time.Now()
	// base is the deadline imposed from above: the parent's and the context's.
	base := c.inherited
	if parent != nil {
		base = earliest(base, parent.deadline)
	}
	deadline := earliest(c.deadline, base)
	if c.timeout > 0 {
		deadline = earliest(deadline, now.Add(c.timeout))
	}
	if c.fraction > 0 && !base.IsZero() {
		share := time.Duration(float64(max(base.Sub(now), 0)) * c.fraction)
		deadline = earliest(deadline, now.Add(share))
	}
	if c.reserve > 0 && !deadline.IsZero() {
		deadline = deadline.Add(-c.reserve)
	}

	return &Budget{
		name:        c.name,
		parent:      parent,
		createdAt:   now,
		deadline:    deadline,
		limits:      c.limits,
		conc:        c.conc,
		acquireWait: c.acquireWait,
		cancelAll:   c.cancelAll,
		cancelOn:    c.cancelOn,
		observer:    c.observer,
		cancels:     make(map[uint64]context.CancelCauseFunc),
		used:        make(map[string]int64),
		inFlight:    make(map[string]int64),
		queues:      make(map[string][]*waiter),
	}
}

// Consume charges n units of resource to b and all its ancestors. The charge
// is all-or-nothing: if any budget in the chain would exceed its limit, or the
// deadline has passed, nothing is charged and an error is returned.
//
// The returned error is ErrExpired, or a *LimitError matching
// ErrLimitExceeded. Consuming a non-positive amount only checks the deadline.
// If the rejecting budget has WithCancelOnExceed for resource, its contexts
// are cancelled too.
func (b *Budget) Consume(resource string, n int64) error {
	if b.Expired() {
		return b.expired()
	}
	if n <= 0 {
		return nil
	}

	err, cancels := b.consume(resource, n)
	if err == nil {
		return nil // not a typed nil *LimitError
	}
	for _, cancel := range cancels {
		cancel(err) // outside the chain locks, which cancelling must not need
	}
	b.notify(Event{Kind: LimitExceeded, Budget: err.budget, Resource: resource, Err: err})
	return err
}

// consume charges the chain under its locks. On rejection it returns the
// error and, if the rejecting budget cancels on exceed, the cancel functions
// to call once the locks are released.
func (b *Budget) consume(resource string, n int64) (*LimitError, []context.CancelCauseFunc) {
	chain := b.chain()
	defer lockChain(chain)()

	for _, cur := range chain {
		if limit, ok := cur.limits[resource]; ok && cur.used[resource]+n > limit {
			err := &LimitError{
				budget:    cur,
				Name:      cur.name,
				Resource:  resource,
				Limit:     limit,
				Used:      cur.used[resource],
				Requested: n,
			}
			return err, cur.exceededLocked(resource, err)
		}
	}
	for _, cur := range chain {
		cur.used[resource] += n
	}
	return nil, nil
}

// exceededLocked records err as the budget's cancel cause, if the budget
// cancels on exceed for resource and has not been cancelled yet, and returns
// the cancel functions of its contexts. b.mu must be held.
func (b *Budget) exceededLocked(resource string, err error) []context.CancelCauseFunc {
	if !b.cancelAll && !b.cancelOn[resource] || b.cancelErr != nil {
		return nil
	}
	b.cancelErr = err
	cancels := make([]context.CancelCauseFunc, 0, len(b.cancels))
	for _, cancel := range b.cancels {
		cancels = append(cancels, cancel)
	}
	clear(b.cancels) // they are cancelled now; nothing left to track
	return cancels
}

// register tracks the cancel function of a context handed out by Context, so a
// rejected charge can cancel it. It returns the function that stops tracking
// it. Budgets without WithCancelOnExceed track nothing.
func (b *Budget) register(cancel context.CancelCauseFunc) (unregister func()) {
	if !b.cancelAll && len(b.cancelOn) == 0 {
		return func() {}
	}
	b.mu.Lock()
	if err := b.cancelErr; err != nil {
		b.mu.Unlock()
		cancel(err)
		return func() {}
	}
	id := b.nextID
	b.nextID++
	b.cancels[id] = cancel
	b.mu.Unlock()

	return func() {
		b.mu.Lock()
		delete(b.cancels, id)
		b.mu.Unlock()
	}
}

// Used returns how much of resource has been consumed in b (including its
// children).
func (b *Budget) Used(resource string) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used[resource]
}

// Remaining returns how much of resource can still be consumed through b,
// taking ancestor limits into account. ok is false if no budget in the chain
// limits resource.
func (b *Budget) Remaining(resource string) (remaining int64, ok bool) {
	for cur := b; cur != nil; cur = cur.parent {
		cur.mu.Lock()
		limit, limited := cur.limits[resource]
		left := limit - cur.used[resource]
		cur.mu.Unlock()

		if !limited {
			continue
		}
		if !ok || left < remaining {
			remaining = left
		}
		ok = true
	}
	if remaining < 0 {
		remaining = 0
	}
	return remaining, ok
}

// Limit returns the limit b itself sets for resource (ignoring ancestors).
func (b *Budget) Limit(resource string) (int64, bool) {
	limit, ok := b.limits[resource]
	return limit, ok
}

// Name returns the name set with WithName, or "" if the budget has none.
func (b *Budget) Name() string {
	return b.name
}

// Deadline returns the budget's deadline. ok is false if it has none.
func (b *Budget) Deadline() (deadline time.Time, ok bool) {
	return b.deadline, !b.deadline.IsZero()
}

// TimeLeft returns the time until the deadline (never negative). ok is false
// if the budget has no deadline.
func (b *Budget) TimeLeft() (time.Duration, bool) {
	if b.deadline.IsZero() {
		return 0, false
	}
	return max(time.Until(b.deadline), 0), true
}

// Expired reports whether the budget's deadline has passed.
func (b *Budget) Expired() bool {
	return !b.deadline.IsZero() && !time.Now().Before(b.deadline)
}

// Snapshot is a point-in-time view of a budget.
type Snapshot struct {
	Name        string           // Set with WithName; empty if the budget has none.
	CreatedAt   time.Time        // When the budget was created (New or Child).
	Deadline    time.Time        // Zero if the budget has no deadline.
	Limits      map[string]int64 // Limits set by this budget.
	Used        map[string]int64 // Consumption recorded in this budget.
	Concurrency map[string]int64 // Concurrency limits set by this budget.
	InFlight    map[string]int64 // Operations currently holding a slot.
}

// Snapshot returns a copy of b's current state, suitable for logging or
// metrics.
func (b *Budget) Snapshot() Snapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return Snapshot{
		Name:        b.name,
		CreatedAt:   b.createdAt,
		Deadline:    b.deadline,
		Limits:      maps.Clone(b.limits),
		Used:        maps.Clone(b.used),
		Concurrency: maps.Clone(b.conc),
		InFlight:    maps.Clone(b.inFlight),
	}
}

func (b *Budget) chain() []*Budget {
	var chain []*Budget
	for cur := b; cur != nil; cur = cur.parent {
		chain = append(chain, cur)
	}
	return chain
}

// lockChain locks every budget in chain, always child-first, so concurrent
// callers in sibling budgets cannot deadlock and check+apply is atomic across
// the chain. It returns the matching unlock function.
func lockChain(chain []*Budget) (unlock func()) {
	for _, cur := range chain {
		cur.mu.Lock()
	}
	return func() {
		for _, cur := range chain {
			cur.mu.Unlock()
		}
	}
}

func earliest(a, b time.Time) time.Time {
	switch {
	case a.IsZero():
		return b
	case b.IsZero():
		return a
	case b.Before(a):
		return b
	default:
		return a
	}
}
