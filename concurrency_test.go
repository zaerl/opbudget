package opbudget

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTryAcquire(t *testing.T) {
	b := New(WithConcurrency("db", 2))

	r1, err := b.TryAcquire("db")
	if err != nil {
		t.Fatal(err)
	}
	r2, err := b.TryAcquire("db")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.TryAcquire("db"); !errors.Is(err, ErrConcurrencyExceeded) {
		t.Fatalf("err = %v, want ErrConcurrencyExceeded", err)
	}
	if got := b.InFlight("db"); got != 2 {
		t.Fatalf("InFlight = %d, want 2", got)
	}

	r1()
	r1() // release is idempotent
	if got := b.InFlight("db"); got != 1 {
		t.Fatalf("InFlight after release = %d, want 1", got)
	}
	r3, err := b.TryAcquire("db")
	if err != nil {
		t.Fatal(err)
	}
	r2()
	r3()
	if got := b.InFlight("db"); got != 0 {
		t.Fatalf("InFlight = %d, want 0", got)
	}
}

func TestUnlimitedConcurrencyIsTracked(t *testing.T) {
	b := New()
	release, err := b.TryAcquire("http")
	if err != nil {
		t.Fatal(err)
	}
	if got := b.InFlight("http"); got != 1 {
		t.Fatalf("InFlight = %d, want 1", got)
	}
	release()
}

func TestAcquireBlocksUntilRelease(t *testing.T) {
	b := New(WithConcurrency("db", 1))
	release, err := b.Acquire(context.Background(), "db")
	if err != nil {
		t.Fatal(err)
	}

	acquired := make(chan struct{})
	go func() {
		r, err := b.Acquire(context.Background(), "db")
		if err != nil {
			t.Error(err)
			return
		}
		r()
		close(acquired)
	}()

	select {
	case <-acquired:
		t.Fatal("second Acquire did not block")
	case <-time.After(20 * time.Millisecond):
	}

	release()
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("second Acquire was not woken by release")
	}
}

func TestAcquireContextCancel(t *testing.T) {
	b := New(WithConcurrency("db", 0))
	ctx, cancel := context.WithCancelCause(context.Background())
	stop := errors.New("stop")
	time.AfterFunc(10*time.Millisecond, func() { cancel(stop) })

	if _, err := b.Acquire(ctx, "db"); !errors.Is(err, stop) {
		t.Fatalf("err = %v, want cancel cause", err)
	}
}

func TestAcquireDeadline(t *testing.T) {
	b := New(WithTimeout(10*time.Millisecond), WithConcurrency("db", 0))
	if _, err := b.Acquire(context.Background(), "db"); !errors.Is(err, ErrExpired) {
		t.Fatalf("err = %v, want ErrExpired", err)
	}
	if _, err := b.TryAcquire("db"); !errors.Is(err, ErrExpired) {
		t.Fatalf("TryAcquire err = %v, want ErrExpired", err)
	}
}

func TestChildSharesParentSlots(t *testing.T) {
	parent := New(WithConcurrency("db", 1))
	a, c := parent.Child(), parent.Child(WithConcurrency("db", 5))

	release, err := a.TryAcquire("db")
	if err != nil {
		t.Fatal(err)
	}
	if got := parent.InFlight("db"); got != 1 {
		t.Fatalf("parent InFlight = %d, want 1", got)
	}
	if _, err := c.TryAcquire("db"); !errors.Is(err, ErrConcurrencyExceeded) {
		t.Fatalf("sibling bypassed parent concurrency: %v", err)
	}
	release()
	r, err := c.TryAcquire("db")
	if err != nil {
		t.Fatal(err)
	}
	r()
}

func TestChildConcurrencyIsAllOrNothing(t *testing.T) {
	parent := New(WithConcurrency("db", 5))
	child := parent.Child(WithConcurrency("db", 0))
	if _, err := child.TryAcquire("db"); !errors.Is(err, ErrConcurrencyExceeded) {
		t.Fatalf("err = %v, want ErrConcurrencyExceeded", err)
	}
	if got := parent.InFlight("db"); got != 0 {
		t.Fatalf("parent slot leaked: InFlight = %d", got)
	}
}

func TestAcquireViaContext(t *testing.T) {
	release, err := Acquire(context.Background(), "db")
	if err != nil || release == nil {
		t.Fatalf("Acquire without budget = %v", err)
	}
	release()

	b := New(WithConcurrency("db", 1))
	ctx, cancel := b.Context(context.Background())
	defer cancel()
	release, err = Acquire(ctx, "db")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if got := b.InFlight("db"); got != 1 {
		t.Fatalf("InFlight = %d, want 1", got)
	}
}

func TestConcurrencyNeverExceeded(t *testing.T) {
	const limit = 3
	root := New(WithConcurrency("db", limit))
	children := []*Budget{root.Child(), root.Child(WithConcurrency("db", 2)), root}

	var cur, peak atomic.Int64
	var wg sync.WaitGroup
	for i := range 200 {
		b := children[i%len(children)]
		wg.Go(func() {
			release, err := b.Acquire(context.Background(), "db")
			if err != nil {
				t.Error(err)
				return
			}
			n := cur.Add(1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			time.Sleep(100 * time.Microsecond)
			cur.Add(-1)
			release()
		})
	}
	wg.Wait()

	if p := peak.Load(); p > limit {
		t.Fatalf("peak concurrency %d exceeded limit %d", p, limit)
	}
	if got := root.InFlight("db"); got != 0 {
		t.Fatalf("slots leaked: InFlight = %d", got)
	}
}

func TestAcquireTimeout(t *testing.T) {
	b := New(WithConcurrency("db", 1), WithAcquireTimeout("db", 20*time.Millisecond))
	release, err := b.TryAcquire("db")
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	if _, err := b.Acquire(ctx, "db"); !errors.Is(err, ErrConcurrencyExceeded) {
		t.Fatalf("err = %v, want ErrConcurrencyExceeded", err)
	}
	if waited := time.Since(start); waited < 20*time.Millisecond {
		t.Fatalf("gave up after %v, before the 20ms timeout", waited)
	}
	if got := b.InFlight("db"); got != 1 {
		t.Fatalf("InFlight = %d, want 1", got)
	}
}

func TestAcquireTimeoutSucceedsWhenSlotFrees(t *testing.T) {
	b := New(WithConcurrency("db", 1), WithAcquireTimeout("db", 5*time.Second))
	release, err := b.TryAcquire("db")
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(10*time.Millisecond, release)

	r, err := b.Acquire(context.Background(), "db")
	if err != nil {
		t.Fatalf("Acquire = %v, want a slot once it was released", err)
	}
	r()
}

func TestAcquireTimeoutShortestInChainWins(t *testing.T) {
	parent := New(WithConcurrency("db", 1), WithAcquireTimeout("db", 20*time.Millisecond))
	child := parent.Child(WithAcquireTimeout("db", time.Hour))
	release, err := parent.TryAcquire("db")
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := child.Acquire(ctx, "db"); !errors.Is(err, ErrConcurrencyExceeded) {
		t.Fatalf("err = %v, want ErrConcurrencyExceeded from the parent's 20ms cap", err)
	}

	// Other resources are not capped.
	if wait, ok := child.acquireTimeout("http"); ok {
		t.Fatalf("acquireTimeout(http) = %v, want none", wait)
	}
}
