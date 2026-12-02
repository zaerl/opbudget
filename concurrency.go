package opbudget

import (
	"context"
	"sync"
	"time"
)

// Acquire takes a concurrency slot for resource in b and all its ancestors,
// blocking until one is free in every budget of the chain. Call release when
// the operation finishes; calling it more than once is safe.
//
// Acquire gives up when ctx is done (returning context.Cause(ctx)), when the
// budget's deadline passes (returning ErrExpired), or when it has waited for
// the shortest WithAcquireTimeout set for resource in the chain (returning
// ErrConcurrencyExceeded). A slot is either taken in the whole chain or in
// none of it.
func (b *Budget) Acquire(ctx context.Context, resource string) (release func(), err error) {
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

	for {
		if b.Expired() {
			return nil, ErrExpired
		}
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}

		release, wait := b.tryAcquire(resource)
		if release != nil {
			return release, nil
		}

		select {
		case <-wait: // a slot was released somewhere; retry
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case <-expired:
			return nil, ErrExpired
		case <-gaveUp:
			return nil, ErrConcurrencyExceeded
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
// ErrConcurrencyExceeded if any budget in the chain has no free slot.
func (b *Budget) TryAcquire(resource string) (release func(), err error) {
	if b.Expired() {
		return nil, ErrExpired
	}
	if release, _ := b.tryAcquire(resource); release != nil {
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

// tryAcquire takes a slot in the whole chain, or returns a channel that is
// closed the next time a slot frees up in the budget that is full.
func (b *Budget) tryAcquire(resource string) (release func(), wait <-chan struct{}) {
	chain := b.chain()
	unlock := lockChain(chain)
	defer unlock()

	for _, cur := range chain {
		if limit, ok := cur.conc[resource]; ok && cur.inFlight[resource] >= limit {
			ch, ok := cur.waiters[resource]
			if !ok {
				ch = make(chan struct{})
				cur.waiters[resource] = ch
			}
			return nil, ch
		}
	}
	for _, cur := range chain {
		cur.inFlight[resource]++
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			unlock := lockChain(chain)
			defer unlock()
			for _, cur := range chain {
				cur.inFlight[resource]--
				if ch, ok := cur.waiters[resource]; ok {
					close(ch) // wake every waiter; they re-check under lock
					delete(cur.waiters, resource)
				}
			}
		})
	}, nil
}
