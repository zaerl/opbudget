package opbudget

import (
	"errors"
	"fmt"
)

var (
	// ErrLimitExceeded is returned (wrapped in a *LimitError) when consuming a
	// resource would exceed its limit.
	ErrLimitExceeded = errors.New("opbudget: limit exceeded")

	// ErrExpired is returned when the budget's deadline has passed. It is also
	// the cause of contexts derived from an expired budget (see context.Cause).
	ErrExpired = errors.New("opbudget: budget expired")

	// ErrConcurrencyExceeded is returned by TryAcquire when no slot is free,
	// and by Acquire when a WithAcquireTimeout wait runs out.
	ErrConcurrencyExceeded = errors.New("opbudget: concurrency limit reached")
)

// LimitError describes a rejected consumption. It matches ErrLimitExceeded
// with errors.Is.
type LimitError struct {
	budget *Budget // the rejecting budget, for observers

	Name      string // Name of the budget that rejected the request (see WithName); may be empty.
	Resource  string // Resource that was being consumed.
	Limit     int64  // Limit of the budget that rejected the request.
	Used      int64  // Amount already consumed in that budget.
	Requested int64  // Amount that was requested.
}

func (e *LimitError) Error() string {
	if e.Name != "" {
		return fmt.Sprintf("opbudget: limit exceeded for %q in budget %q: used %d + requested %d > limit %d",
			e.Resource, e.Name, e.Used, e.Requested, e.Limit)
	}
	return fmt.Sprintf("opbudget: limit exceeded for %q: used %d + requested %d > limit %d",
		e.Resource, e.Used, e.Requested, e.Limit)
}

// Is reports whether target is ErrLimitExceeded.
func (e *LimitError) Is(target error) bool { return target == ErrLimitExceeded }
