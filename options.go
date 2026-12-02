package opbudget

import "time"

// Option configures a Budget.
type Option func(*config)

type config struct {
	name        string
	timeout     time.Duration
	deadline    time.Time
	inherited   time.Time // deadline adopted from a context; see capDeadline
	fraction    float64
	reserve     time.Duration
	limits      map[string]int64
	conc        map[string]int64
	acquireWait map[string]time.Duration
	cancelAll   bool            // WithCancelOnExceed with no resources
	cancelOn    map[string]bool // WithCancelOnExceed resources
	observer    func(Event)
}

// WithTimeout sets the budget's deadline to now + d, measured when the budget
// is created. A non-positive d is ignored.
func WithTimeout(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.timeout = d
		}
	}
}

// WithDeadline sets an absolute deadline for the budget. If both WithTimeout
// and WithDeadline are given, the earliest one wins.
func WithDeadline(t time.Time) Option {
	return func(c *config) { c.deadline = t }
}

// WithName labels the budget. The name shows up in Budget.Name, Snapshot and
// in a *LimitError raised by this budget, which helps tell budgets apart in
// logs. Children do not inherit it.
func WithName(name string) Option {
	return func(c *config) { c.name = name }
}

// capDeadline caps the budget's deadline at t, a deadline inherited from a
// context. Like a parent's deadline, it only tightens and it is the base that
// WithTimeoutFraction takes a share of.
func capDeadline(t time.Time) Option {
	return func(c *config) { c.inherited = earliest(c.inherited, t) }
}

// WithReserve makes the budget expire d before the deadline it would otherwise
// have, keeping time back for work after the operation, such as writing a
// response or cleaning up. Deadline, TimeLeft, Expired and the context from
// Budget.Context all use the earlier time. Children are capped by that earlier
// deadline, so they keep the reserve without subtracting it again. A
// non-positive d, or a budget without a deadline, is unaffected.
func WithReserve(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.reserve = d
		}
	}
}

// WithTimeoutFraction gives a child budget at most f of the time its parent
// has left, measured when the child is created: with 2s left, 0.25 gives the
// child 500ms. The parent's deadline includes one adopted from the context by
// the package-level Child. It has no effect on a budget whose parent has no
// deadline, and f outside (0, 1) is ignored (1 or more would not tighten
// anything anyway).
func WithTimeoutFraction(f float64) Option {
	return func(c *config) {
		if f > 0 && f < 1 {
			c.fraction = f
		}
	}
}

// WithCancelOnExceed makes a rejected charge stop the whole operation, not
// just the call that made it. When this budget rejects a charge on one of
// resources (or on any resource, if none are given), every context returned by
// its Context method is cancelled with the *LimitError as its cause (see
// context.Cause), and so is every context derived from them, including those
// of child budgets made with the package-level Child. Contexts the budget
// hands out afterwards are cancelled from the start.
//
// Only the budget whose limit rejects the charge decides: a child's charge
// that breaks its parent's limit cancels the parent's contexts if the parent
// has this option, whatever the child's options say. Calling it more than once
// adds to the list.
func WithCancelOnExceed(resources ...string) Option {
	return func(c *config) {
		if len(resources) == 0 {
			c.cancelAll = true
		}
		for _, r := range resources {
			c.cancelOn[r] = true
		}
	}
}

// WithAcquireTimeout caps how long Acquire waits for a slot of resource. When
// the wait runs out, Acquire returns ErrConcurrencyExceeded, as TryAcquire
// does. A child also honors its ancestors' caps: the shortest one in the chain
// applies. A non-positive d is ignored.
func WithAcquireTimeout(resource string, d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.acquireWait[resource] = d
		}
	}
}

// WithLimit caps the total amount of resource that can be consumed. A negative
// max is treated as zero. Resources without a limit are still tracked but
// never rejected.
func WithLimit(resource string, max int64) Option {
	return func(c *config) {
		if max < 0 {
			max = 0
		}
		c.limits[resource] = max
	}
}

// WithConcurrency caps how many operations on resource may be in flight at
// the same time (see Budget.Acquire). A negative max is treated as zero, which
// means no operation can ever acquire a slot. Resources without a concurrency
// limit are still tracked but never block.
func WithConcurrency(resource string, max int64) Option {
	return func(c *config) {
		if max < 0 {
			max = 0
		}
		c.conc[resource] = max
	}
}
