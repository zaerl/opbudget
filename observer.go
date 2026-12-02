package opbudget

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// EventKind says what an Event reports.
type EventKind int

const (
	// LimitExceeded: a charge was rejected. Event.Budget is the budget whose
	// limit rejected it and Event.Err is the *LimitError.
	LimitExceeded EventKind = iota + 1

	// Expired: a call on the budget failed because its deadline had passed.
	// It is reported once per budget, the first time that happens.
	Expired

	// AcquireWaited: Acquire took a slot after waiting for Event.Waited.
	AcquireWaited

	// AcquireGaveUp: Acquire gave up after waiting for Event.Waited.
	// Event.Err says why: context.Cause of the caller's context, ErrExpired,
	// or ErrConcurrencyExceeded for a WithAcquireTimeout.
	AcquireGaveUp
)

// String returns the kind's name, such as "LimitExceeded".
func (k EventKind) String() string {
	switch k {
	case LimitExceeded:
		return "LimitExceeded"
	case Expired:
		return "Expired"
	case AcquireWaited:
		return "AcquireWaited"
	case AcquireGaveUp:
		return "AcquireGaveUp"
	default:
		return fmt.Sprintf("EventKind(%d)", int(k))
	}
}

// Event describes something that happened to a budget, for an observer set
// with WithObserver.
type Event struct {
	Kind     EventKind
	Budget   *Budget       // Budget the event is about (see the EventKind).
	Resource string        // Resource involved; empty for Expired.
	Err      error         // Error returned to the caller.
	Waited   time.Duration // For Acquire events: how long Acquire waited.
}

// WithObserver sets fn to be called on the events listed under EventKind. An
// event is reported to the observers of the budget it happened in and of all
// its ancestors, so an observer on a root budget sees the whole tree.
// Successful charges and acquisitions without waiting report nothing; use
// Snapshot for totals.
//
// fn runs on the goroutine that triggered the event, after every budget lock
// is released, so it may call the budget's methods. It should return quickly:
// the caller waits for it.
func WithObserver(fn func(Event)) Option {
	return func(c *config) { c.observer = fn }
}

// notify reports e to the observers of b and its ancestors. No budget lock
// may be held.
func (b *Budget) notify(e Event) {
	for cur := b; cur != nil; cur = cur.parent {
		if cur.observer != nil {
			cur.observer(e)
		}
	}
}

// expired returns ErrExpired, reporting an Expired event the first time.
func (b *Budget) expired() error {
	if b.expiredSeen.CompareAndSwap(false, true) {
		b.notify(Event{Kind: Expired, Budget: b, Err: ErrExpired})
	}
	return ErrExpired
}

// doneErr returns context.Cause(ctx) for a done ctx. If the cause is that the
// budget in ctx expired, it reports that like a call on the budget would.
func doneErr(ctx context.Context) error {
	cause := context.Cause(ctx)
	if errors.Is(cause, ErrExpired) {
		if b, ok := From(ctx); ok {
			b.expired()
		}
	}
	return cause
}
