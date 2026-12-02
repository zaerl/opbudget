package opbudget

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestConsumeWithinLimit(t *testing.T) {
	b := New(WithLimit("http", 3))
	for i := range 3 {
		if err := b.Consume("http", 1); err != nil {
			t.Fatalf("consume %d: %v", i, err)
		}
	}
	if got := b.Used("http"); got != 3 {
		t.Fatalf("Used = %d, want 3", got)
	}
	if rem, ok := b.Remaining("http"); !ok || rem != 0 {
		t.Fatalf("Remaining = %d, %v; want 0, true", rem, ok)
	}
}

func TestConsumeExceedsLimit(t *testing.T) {
	b := New(WithLimit("sql", 2))
	if err := b.Consume("sql", 2); err != nil {
		t.Fatal(err)
	}
	err := b.Consume("sql", 1)
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("err = %v, want ErrLimitExceeded", err)
	}
	var le *LimitError
	if !errors.As(err, &le) || le.Resource != "sql" || le.Limit != 2 || le.Used != 2 || le.Requested != 1 {
		t.Fatalf("unexpected LimitError: %+v", le)
	}
	if got := b.Used("sql"); got != 2 {
		t.Fatalf("rejected consumption was charged: Used = %d", got)
	}
}

func TestUnlimitedResourceIsTracked(t *testing.T) {
	b := New()
	if err := b.Consume("bytes", 1024); err != nil {
		t.Fatal(err)
	}
	if got := b.Used("bytes"); got != 1024 {
		t.Fatalf("Used = %d, want 1024", got)
	}
	if _, ok := b.Remaining("bytes"); ok {
		t.Fatal("Remaining reported a limit for an unlimited resource")
	}
}

func TestChildChargesParent(t *testing.T) {
	parent := New(WithLimit("http", 5))
	child := parent.Child(WithLimit("http", 2))

	if err := child.Consume("http", 2); err != nil {
		t.Fatal(err)
	}
	if err := child.Consume("http", 1); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("child limit not enforced: %v", err)
	}
	if got := parent.Used("http"); got != 2 {
		t.Fatalf("parent Used = %d, want 2", got)
	}
	if rem, _ := parent.Remaining("http"); rem != 3 {
		t.Fatalf("parent Remaining = %d, want 3", rem)
	}
}

func TestChildRespectsParentLimit(t *testing.T) {
	parent := New(WithLimit("http", 2))
	child := parent.Child(WithLimit("http", 10))

	if rem, _ := child.Remaining("http"); rem != 2 {
		t.Fatalf("child Remaining = %d, want 2", rem)
	}
	if err := child.Consume("http", 3); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("parent limit not enforced: %v", err)
	}
	if child.Used("http") != 0 || parent.Used("http") != 0 {
		t.Fatal("rejected consumption was partially charged")
	}
}

func TestChildDeadlineIsCappedByParent(t *testing.T) {
	parent := New(WithTimeout(time.Second))
	child := parent.Child(WithTimeout(time.Hour))
	pd, _ := parent.Deadline()
	cd, _ := child.Deadline()
	if !cd.Equal(pd) {
		t.Fatalf("child deadline %v, want parent's %v", cd, pd)
	}
}

func TestExpired(t *testing.T) {
	b := New(WithDeadline(time.Now().Add(-time.Millisecond)), WithLimit("http", 10))
	if !b.Expired() {
		t.Fatal("budget should be expired")
	}
	if err := b.Consume("http", 1); !errors.Is(err, ErrExpired) {
		t.Fatalf("err = %v, want ErrExpired", err)
	}
}

func TestContextDeadlineCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := New(WithTimeout(10 * time.Second))
		ctx, cancel := b.Context(context.Background())
		defer cancel()

		start := time.Now()
		<-ctx.Done()
		if waited := time.Since(start); waited != 10*time.Second {
			t.Fatalf("context done after %v, want exactly 10s", waited)
		}
		if cause := context.Cause(ctx); !errors.Is(cause, ErrExpired) {
			t.Fatalf("cause = %v, want ErrExpired", cause)
		}
		if err := Consume(ctx, "http", 1); !errors.Is(err, ErrExpired) {
			t.Fatalf("Consume on expired ctx = %v, want ErrExpired", err)
		}
	})
}

func TestContextHelpers(t *testing.T) {
	if err := Consume(context.Background(), "http", 1); err != nil {
		t.Fatalf("Consume without budget = %v, want nil", err)
	}

	root := New(WithLimit("http", 1))
	ctx, cancel := root.Context(context.Background())
	defer cancel()

	if got, ok := From(ctx); !ok || got != root {
		t.Fatal("From did not return the attached budget")
	}

	childCtx, childCancel := Child(ctx, WithLimit("sql", 1))
	defer childCancel()
	if err := Consume(childCtx, "http", 1); err != nil {
		t.Fatal(err)
	}
	if err := Consume(ctx, "http", 1); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("child consumption not charged to root: %v", err)
	}
}

func TestConcurrentConsume(t *testing.T) {
	const limit = 100
	root := New(WithLimit("http", limit))
	a, b := root.Child(), root.Child()

	var wg sync.WaitGroup
	var mu sync.Mutex
	ok := 0
	for i := range 4 * limit {
		budget := a
		if i%2 == 1 {
			budget = b
		}
		wg.Go(func() {
			if budget.Consume("http", 1) == nil {
				mu.Lock()
				ok++
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	if ok != limit || root.Used("http") != limit {
		t.Fatalf("ok = %d, root used = %d; want %d", ok, root.Used("http"), limit)
	}
	if a.Used("http")+b.Used("http") != limit {
		t.Fatal("children usage does not add up to root usage")
	}
}

func TestSnapshotCreatedAt(t *testing.T) {
	before := time.Now()
	b := New(WithTimeout(time.Second), WithLimit("http", 2))
	after := time.Now()

	s := b.Snapshot()
	if s.CreatedAt.Before(before) || s.CreatedAt.After(after) {
		t.Fatalf("CreatedAt %v not within [%v, %v]", s.CreatedAt, before, after)
	}
	if want := s.CreatedAt.Add(time.Second); !s.Deadline.Equal(want) {
		t.Fatalf("Deadline = %v, want CreatedAt + timeout = %v", s.Deadline, want)
	}

	child := b.Child()
	if cs := child.Snapshot(); cs.CreatedAt.Before(s.CreatedAt) {
		t.Fatalf("child CreatedAt %v before parent's %v", cs.CreatedAt, s.CreatedAt)
	}
}

func TestChildAdoptsContextDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	want, _ := ctx.Deadline()

	// No budget in ctx: the new root budget adopts the context's deadline.
	rootCtx, rootCancel := Child(ctx, WithLimit("http", 1))
	defer rootCancel()
	root, _ := From(rootCtx)
	if got, ok := root.Deadline(); !ok || !got.Equal(want) {
		t.Fatalf("root deadline = %v, %v; want %v", got, ok, want)
	}

	// An earlier deadline from the options still wins.
	shortCtx, shortCancel := Child(ctx, WithTimeout(time.Minute))
	defer shortCancel()
	short, _ := From(shortCtx)
	if got, _ := short.Deadline(); !got.Before(want) {
		t.Fatalf("option deadline %v was loosened to the context's %v", got, want)
	}
}

func TestChildAdoptsTighterContextDeadlineUnderBudget(t *testing.T) {
	parent := New(WithTimeout(time.Hour))
	ctx, cancel := parent.Context(context.Background())
	defer cancel()
	ctx, cancel2 := context.WithTimeout(ctx, time.Minute)
	defer cancel2()
	want, _ := ctx.Deadline()

	childCtx, childCancel := Child(ctx)
	defer childCancel()
	child, _ := From(childCtx)
	if got, _ := child.Deadline(); !got.Equal(want) {
		t.Fatalf("child deadline = %v, want context's %v", got, want)
	}
	if child == parent {
		t.Fatal("Child did not create a new budget")
	}
}

func TestChildDoesNotWriteIntoOptsArray(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()

	opts := make([]Option, 1, 4)
	opts[0] = WithLimit("http", 1)
	_, childCancel := Child(ctx, opts...)
	defer childCancel()
	if opts[:2][1] != nil {
		t.Fatal("Child appended into the caller's backing array")
	}
}

func TestContextKeepsParentCauseWhenParentExpiresFirst(t *testing.T) {
	// Without synctest the two timers (parent's and budget's) could fire in
	// either order; this checks the cause no longer depends on that.
	synctest.Test(t, func(t *testing.T) {
		parentCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		ctx, childCancel := Child(parentCtx) // budget deadline == parent's deadline
		defer childCancel()
		<-ctx.Done()

		if cause := context.Cause(ctx); !errors.Is(cause, context.DeadlineExceeded) {
			t.Fatalf("cause = %v, want context.DeadlineExceeded", cause)
		}
		b, _ := From(ctx)
		if !b.Expired() {
			t.Fatal("budget does not report the context's deadline as expired")
		}
		if left, ok := b.TimeLeft(); !ok || left != 0 {
			t.Fatalf("TimeLeft = %v, %v; want 0, true", left, ok)
		}
	})
}

func TestWithName(t *testing.T) {
	root := New(WithName("checkout"), WithLimit("http", 1))
	child := root.Child()

	if root.Name() != "checkout" || root.Snapshot().Name != "checkout" {
		t.Fatalf("Name = %q, Snapshot.Name = %q; want checkout", root.Name(), root.Snapshot().Name)
	}
	if child.Name() != "" {
		t.Fatalf("child inherited name %q", child.Name())
	}

	if err := child.Consume("http", 2); err != nil {
		var le *LimitError
		if !errors.As(err, &le) || le.Name != "checkout" {
			t.Fatalf("LimitError = %+v, want Name checkout", le)
		}
		want := `opbudget: limit exceeded for "http" in budget "checkout": used 0 + requested 2 > limit 1`
		if err.Error() != want {
			t.Fatalf("Error() = %q, want %q", err.Error(), want)
		}
	} else {
		t.Fatal("consume over the root limit succeeded")
	}
}

func TestWithReserve(t *testing.T) {
	b := New(WithTimeout(time.Hour), WithReserve(time.Minute))
	s := b.Snapshot()
	if got := s.Deadline.Sub(s.CreatedAt); got != 59*time.Minute {
		t.Fatalf("deadline is %v after creation, want 59m", got)
	}

	// Children are capped by the reserved deadline, not reserved again.
	child := b.Child()
	if cd, _ := child.Deadline(); !cd.Equal(s.Deadline) {
		t.Fatalf("child deadline %v, want parent's %v", cd, s.Deadline)
	}

	// The context expires at the reserved deadline, with ErrExpired.
	ctx, cancel := b.Context(context.Background())
	defer cancel()
	if d, _ := ctx.Deadline(); !d.Equal(s.Deadline) {
		t.Fatalf("context deadline %v, want %v", d, s.Deadline)
	}

	if _, ok := New(WithReserve(time.Minute)).Deadline(); ok {
		t.Fatal("WithReserve gave a deadline to a budget without one")
	}
	if !New(WithTimeout(time.Minute), WithReserve(time.Hour)).Expired() {
		t.Fatal("a reserve longer than the timeout should expire the budget at once")
	}
}

func TestWithReserveAppliesToContextDeadline(t *testing.T) {
	parentCtx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	want, _ := parentCtx.Deadline()

	ctx, childCancel := Child(parentCtx, WithReserve(time.Minute))
	defer childCancel()
	b, _ := From(ctx)
	if got, _ := b.Deadline(); !got.Equal(want.Add(-time.Minute)) {
		t.Fatalf("deadline = %v, want context's minus 1m = %v", got, want.Add(-time.Minute))
	}
	if d, _ := ctx.Deadline(); !d.Equal(want.Add(-time.Minute)) {
		t.Fatal("returned context does not expire at the reserved deadline")
	}
}

func TestWithTimeoutFraction(t *testing.T) {
	parent := New(WithTimeout(time.Hour))
	child := parent.Child(WithTimeoutFraction(0.25))
	if left, _ := child.TimeLeft(); left > 15*time.Minute || left < 15*time.Minute-time.Second {
		t.Fatalf("child TimeLeft = %v, want about 15m", left)
	}

	// An explicit shorter timeout still wins.
	short := parent.Child(WithTimeoutFraction(0.5), WithTimeout(time.Minute))
	if left, _ := short.TimeLeft(); left > time.Minute {
		t.Fatalf("TimeLeft = %v, want at most 1m", left)
	}

	// Out-of-range fractions are ignored: the child keeps the parent's deadline.
	pd, _ := parent.Deadline()
	for _, f := range []float64{0, -1, 1, 1.5} {
		if cd, _ := parent.Child(WithTimeoutFraction(f)).Deadline(); !cd.Equal(pd) {
			t.Fatalf("fraction %v: child deadline %v, want parent's %v", f, cd, pd)
		}
	}

	// No deadline above: no effect.
	if _, ok := New(WithTimeoutFraction(0.5)).Deadline(); ok {
		t.Fatal("WithTimeoutFraction gave a root budget a deadline")
	}
	if _, ok := New().Child(WithTimeoutFraction(0.5)).Deadline(); ok {
		t.Fatal("WithTimeoutFraction gave a deadline under a parent without one")
	}
}

func TestWithTimeoutFractionOfContextDeadline(t *testing.T) {
	parentCtx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()

	ctx, childCancel := Child(parentCtx, WithTimeoutFraction(0.5))
	defer childCancel()
	b, _ := From(ctx)
	if left, _ := b.TimeLeft(); left > 30*time.Minute || left < 30*time.Minute-time.Second {
		t.Fatalf("TimeLeft = %v, want about 30m", left)
	}
}
