package opbudget

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Acquire takes a concurrency slot for resource in b and all its ancestors,
// blocking until one is free in every budget of the chain. Call release when
// the operation finishes; calling it more than once is safe.
//
// Waiting is first come, first served: callers blocked on the same budget get
// slots in the order they started waiting, and a caller arriving later never
// takes a slot ahead of them. A caller only waits behind others blocked on the
// same budget, so a full child does not hold back its siblings.
//
// Acquire gives up when ctx is done (returning context.Cause(ctx)), when the
// budget's deadline passes (returning ErrExpired), or when it has waited for
// the shortest WithAcquireTimeout set for resource in the chain (returning
// ErrConcurrencyExceeded). A slot is either taken in the whole chain or in
// none of it.
func (b *Budget) Acquire(ctx context.Context, resource string) (release func(), err error) {
	release, waited, err := b.acquire(ctx, resource)
	if errors.Is(err, ErrExpired) {
		b.expired()
	}
	switch {
	case waited < 0: // took a slot or failed without waiting
	case err == nil:
		b.notify(Event{Kind: AcquireWaited, Budget: b, Resource: resource, Waited: waited})
	default:
		b.notify(Event{Kind: AcquireGaveUp, Budget: b, Resource: resource, Err: err, Waited: waited})
	}
	return release, err
}

// acquire does the work of Acquire. waited is how long it waited in a queue,
// or -1 if it never had to.
func (b *Budget) acquire(ctx context.Context, resource string) (release func(), waited time.Duration, err error) {
	var expired <-chan time.Time
	if left, ok := b.TimeLeft(); ok {
		t := time.NewTimer(left)
		defer t.Stop()
		expired = t.C
	}
	var gaveUp <-chan time.Time
	if wait, ok := b.acquireTimeout(resource); ok {
		t := time.NewTimer(wait)
		defer t.Stop()
		gaveUp = t.C
	}

	var w *waiter // set once Acquire has to wait
	var start time.Time
	waitedSoFar := func() time.Duration {
		if w == nil {
			return -1
		}
		return time.Since(start)
	}
	giveUp := func(err error) (func(), time.Duration, error) {
		b.leave(w, resource)
		return nil, waitedSoFar(), err
	}

	for {
		if b.Expired() {
			return giveUp(ErrExpired)
		}
		if ctx.Err() != nil {
			return giveUp(context.Cause(ctx))
		}

		release, waitAs := b.tryAcquire(resource, w, true)
		if release != nil {
			return release, waitedSoFar(), nil
		}
		if w == nil {
			start = time.Now()
		}
		w = waitAs

		select {
		case <-w.ready: // woken at the head of a queue; retry
		case <-ctx.Done():
			return giveUp(context.Cause(ctx))
		case <-expired:
			return giveUp(ErrExpired)
		case <-gaveUp:
			return giveUp(ErrConcurrencyExceeded)
		}
	}
}

// acquireTimeout returns the shortest WithAcquireTimeout for resource in b and
// its ancestors. The maps are never written after creation, so no lock is
// needed.
func (b *Budget) acquireTimeout(resource string) (wait time.Duration, ok bool) {
	for cur := b; cur != nil; cur = cur.parent {
		if d, set := cur.acquireWait[resource]; set && (!ok || d < wait) {
			wait, ok = d, true
		}
	}
	return wait, ok
}

// TryAcquire is like Acquire but never blocks: it returns
// ErrConcurrencyExceeded if any budget in the chain has no free slot, or if
// callers are already waiting in Acquire for one (it never jumps the queue).
func (b *Budget) TryAcquire(resource string) (release func(), err error) {
	if b.Expired() {
		return nil, b.expired()
	}
	if release, _ := b.tryAcquire(resource, nil, false); release != nil {
		return release, nil
	}
	return nil, ErrConcurrencyExceeded
}

// InFlight returns how many operations on resource currently hold a slot in b
// (including its children).
func (b *Budget) InFlight(resource string) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inFlight[resource]
}

// Concurrency returns the concurrency limit b itself sets for resource
// (ignoring ancestors).
func (b *Budget) Concurrency(resource string) (int64, bool) {
	limit, ok := b.conc[resource]
	return limit, ok
}

// waiter is a caller blocked in Acquire. It sits in the queue of exactly one
// budget of its chain: the first one, from its own budget up, that blocked it.
// All its fields except seq and ready are guarded by the locks of its chain.
type waiter struct {
	seq   uint64        // arrival order; lower goes first
	ready chan struct{} // capacity 1: a pending wake-up
	at    *Budget       // budget whose queue holds the waiter; nil if none
}

// waiterSeq numbers waiters in the order they start waiting.
var waiterSeq atomic.Uint64

// tryAcquire takes a slot in the whole chain for w (nil for a caller that has
// not waited yet). If it cannot and wait is true, it puts w in the queue of
// the first budget that blocks it, creating w if needed, and returns it. If
// wait is false (TryAcquire), it returns nil, nil and queues nothing.
//
// A budget blocks w when it has no free slot, or when someone who arrived
// before w is queued there: that is what keeps waiting first come, first
// served.
func (b *Budget) tryAcquire(resource string, w *waiter, wait bool) (release func(), waitAs *waiter) {
	chain := b.chain()
	unlock := lockChain(chain)
	defer unlock()

	for _, cur := range chain {
		if cur.full(resource) || cur.queuedBefore(resource, w) {
			if !wait {
				return nil, nil
			}
			if w == nil {
				w = &waiter{seq: waiterSeq.Add(1), ready: make(chan struct{}, 1)}
			}
			if w.at != cur {
				w.leaveLocked(resource) // and pass any wake-up on
				cur.enqueueLocked(resource, w)
			}
			return nil, w
		}
	}

	for _, cur := range chain {
		cur.inFlight[resource]++
	}
	if w != nil {
		w.leaveLocked(resource)
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			unlock := lockChain(chain)
			defer unlock()
			for _, cur := range chain {
				cur.inFlight[resource]--
				cur.wakeLocked(resource)
			}
		})
	}, nil
}

// leave takes w out of its queue when Acquire gives up. A nil w is ignored.
func (b *Budget) leave(w *waiter, resource string) {
	if w == nil {
		return
	}
	defer lockChain(b.chain())()
	w.leaveLocked(resource)
}

// full reports whether b has no free slot for resource. b.mu must be held.
func (b *Budget) full(resource string) bool {
	limit, ok := b.conc[resource]
	return ok && b.inFlight[resource] >= limit
}

// queuedBefore reports whether someone who arrived before w (anyone, if w is
// nil) is queued in b for resource. b.mu must be held.
func (b *Budget) queuedBefore(resource string, w *waiter) bool {
	q := b.queues[resource]
	return len(q) > 0 && (w == nil || q[0].seq < w.seq)
}

// enqueueLocked puts w in b's queue for resource, in arrival order. b.mu must
// be held.
func (b *Budget) enqueueLocked(resource string, w *waiter) {
	q := b.queues[resource]
	i, _ := slices.BinarySearchFunc(q, w.seq, func(x *waiter, seq uint64) int {
		return cmp.Compare(x.seq, seq)
	})
	b.queues[resource] = slices.Insert(q, i, w)
	w.at = b
}

// leaveLocked takes w out of its queue, if any, and wakes the queue's new head
// if there is a free slot, so a wake-up w received but did not use is passed
// on. The locks of w's chain must be held.
func (w *waiter) leaveLocked(resource string) {
	at := w.at
	if at == nil {
		return
	}
	w.at = nil
	q := at.queues[resource]
	if i := slices.Index(q, w); i >= 0 {
		q = slices.Delete(q, i, i+1)
	}
	if len(q) == 0 {
		delete(at.queues, resource)
	} else {
		at.queues[resource] = q
	}
	at.wakeLocked(resource)
}

// wakeLocked wakes the head of b's queue for resource if b has a free slot.
// The head retries with its own chain's locks and either takes the slot, or
// moves on to the queue of whatever blocks it now and wakes the next one here.
// b.mu must be held.
func (b *Budget) wakeLocked(resource string) {
	q := b.queues[resource]
	if len(q) == 0 || b.full(resource) {
		return
	}
	select {
	case q[0].ready <- struct{}{}:
	default: // a wake-up is already pending
	}
}
