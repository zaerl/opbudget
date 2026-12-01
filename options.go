package opbudget

import "time"

// Option configures a Budget.
type Option func(*config)

type config struct {
	timeout  time.Duration
	deadline time.Time
	limits   map[string]int64
	conc     map[string]int64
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
