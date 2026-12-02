package opbudget

import "context"

type ctxKey struct{}

// Context returns a copy of parent that carries b. If b has a deadline, the
// returned context is cancelled when it passes, with ErrExpired as its cause
// (see context.Cause). If parent's own deadline comes first (or at the same
// time), parent's deadline and cause apply instead. b itself is not changed:
// use the package-level Child to get a budget that adopts parent's deadline.
//
// With WithCancelOnExceed, the context is also cancelled when b rejects a
// charge, with the *LimitError as its cause. Always call cancel to release
// resources.
func (b *Budget) Context(parent context.Context) (ctx context.Context, cancel context.CancelFunc) {
	ctx = context.WithValue(parent, ctxKey{}, b)
	ctx, cancelCause := context.WithCancelCause(ctx)
	unregister := b.register(cancelCause)
	release := func() {
		unregister()
		cancelCause(nil)
	}

	deadline, ok := b.Deadline()
	if !ok {
		return ctx, release
	}
	if pd, ok := parent.Deadline(); ok && !pd.After(deadline) {
		return ctx, release // parent expires first, with its own cause
	}
	ctx, stop := context.WithDeadlineCause(ctx, deadline, ErrExpired)
	return ctx, func() {
		stop()
		release()
	}
}

// From returns the budget carried by ctx, if any.
func From(ctx context.Context) (*Budget, bool) {
	b, ok := ctx.Value(ctxKey{}).(*Budget)
	return b, ok
}

// Consume charges n units of resource to the budget carried by ctx. It
// returns nil if ctx carries no budget, so instrumented code works the same
// with or without one. If ctx is already done, its cause is returned.
func Consume(ctx context.Context, resource string, n int64) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	b, ok := From(ctx)
	if !ok {
		return nil
	}
	return b.Consume(resource, n)
}

// Acquire takes a concurrency slot for resource from the budget carried by
// ctx (see Budget.Acquire). If ctx carries no budget it returns a no-op
// release and nil, so instrumented code works the same with or without one.
func Acquire(ctx context.Context, resource string) (release func(), err error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	b, ok := From(ctx)
	if !ok {
		return func() {}, nil
	}
	return b.Acquire(ctx, resource)
}

// Child derives a child of the budget carried by ctx (or a new root budget if
// there is none) and returns a context carrying it. If ctx has a deadline, the
// new budget's deadline is capped by it, so Budget.TimeLeft and Budget.Expired
// agree with the context.
func Child(ctx context.Context, opts ...Option) (context.Context, context.CancelFunc) {
	if d, ok := ctx.Deadline(); ok {
		opts = append(opts[:len(opts):len(opts)], capDeadline(d))
	}
	var b *Budget
	if parent, ok := From(ctx); ok {
		b = parent.Child(opts...)
	} else {
		b = New(opts...)
	}
	return b.Context(ctx)
}
