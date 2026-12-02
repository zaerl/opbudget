package opbudget

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// queued returns how many Acquire callers are queued in b for resource.
func queued(b *Budget, resource string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.queues[resource])
}

// waitQueued waits until every goroutine in the synctest bubble is blocked,
// then checks that n callers are queued in b for resource. Because nothing can
// still be on its way into the queue, the check is exact, not a poll.
func waitQueued(t *testing.T, b *Budget, resource string, n int) {
	t.Helper()
	synctest.Wait()
	if got := queued(b, resource); got != n {
		t.Fatalf("queued = %d, want %d", got, n)
	}
}

func TestAcquireIsFirstComeFirstServed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 20
		b := New(WithConcurrency("db", 1))
		hold, err := b.TryAcquire("db")
		if err != nil {
			t.Fatal(err)
		}

		var (
			mu    sync.Mutex
			order []int
			wg    sync.WaitGroup
		)
		for i := range n {
			wg.Go(func() {
				release, err := b.Acquire(context.Background(), "db")
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				order = append(order, i)
				mu.Unlock()
				release()
			})
			waitQueued(t, b, "db", i+1) // start the next one only once this one waits
		}

		hold()
		wg.Wait()
		for i, got := range order {
			if got != i {
				t.Fatalf("slots were granted in order %v, want 0..%d", order, n-1)
			}
		}
	})
}

func TestAcquireFullChildDoesNotBlockSibling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent := New(WithConcurrency("db", 2))
		a := parent.Child(WithConcurrency("db", 1))
		sibling := parent.Child()

		holdA, err := a.TryAcquire("db")
		if err != nil {
			t.Fatal(err)
		}
		defer holdA()

		// a is full: its next caller waits in a's queue, not the parent's.
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, err := a.Acquire(ctx, "db")
			done <- err
		}()
		waitQueued(t, a, "db", 1)
		if queued(parent, "db") != 0 {
			t.Fatal("a caller blocked by its own budget was queued in the parent")
		}

		// The parent still has a free slot, so the sibling gets it at once.
		release, err := sibling.TryAcquire("db")
		if err != nil {
			t.Fatalf("sibling TryAcquire = %v, want a slot", err)
		}
		release()

		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("waiter err = %v, want context.Canceled", err)
		}
		if queued(a, "db") != 0 {
			t.Fatal("a caller that gave up stayed in the queue")
		}
	})
}

func TestTryAcquireDoesNotJumpQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := New(WithConcurrency("db", 1))
		hold, err := b.TryAcquire("db")
		if err != nil {
			t.Fatal(err)
		}

		got := make(chan func(), 1)
		go func() {
			release, err := b.Acquire(context.Background(), "db")
			if err != nil {
				t.Error(err)
			}
			got <- release
		}()
		waitQueued(t, b, "db", 1)

		// The slot is free now, but it belongs to the waiter.
		hold()
		if _, err := b.TryAcquire("db"); !errors.Is(err, ErrConcurrencyExceeded) {
			t.Fatalf("TryAcquire = %v, want ErrConcurrencyExceeded while someone waits", err)
		}
		(<-got)()
		if b.InFlight("db") != 0 || queued(b, "db") != 0 {
			t.Fatalf("InFlight = %d, queued = %d; want 0, 0", b.InFlight("db"), queued(b, "db"))
		}
	})
}

func TestAcquireGivingUpLeavesQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := New(WithConcurrency("db", 1))
		hold, err := b.TryAcquire("db")
		if err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		first := make(chan error, 1)
		go func() {
			_, err := b.Acquire(ctx, "db")
			first <- err
		}()
		waitQueued(t, b, "db", 1)

		second := make(chan func(), 1)
		go func() {
			release, err := b.Acquire(context.Background(), "db")
			if err != nil {
				t.Error(err)
			}
			second <- release
		}()
		waitQueued(t, b, "db", 2)

		cancel()
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Fatalf("first waiter err = %v, want context.Canceled", err)
		}
		hold()
		(<-second)() // the second waiter gets the slot the first gave up
	})
}

func TestWakeUpIsPassedOn(t *testing.T) {
	// A waiter that is woken but leaves without taking the slot must hand
	// the wake-up to the next one, or the free slot would sit unused.
	b := New(WithConcurrency("db", 1))
	w1 := &waiter{seq: 1, ready: make(chan struct{}, 1)}
	w2 := &waiter{seq: 2, ready: make(chan struct{}, 1)}

	b.mu.Lock()
	b.enqueueLocked("db", w2)
	b.enqueueLocked("db", w1) // inserted ahead: it arrived first
	b.wakeLocked("db")
	b.mu.Unlock()

	select {
	case <-w1.ready:
	default:
		t.Fatal("the head of the queue was not woken")
	}
	w1.ready <- struct{}{} // pretend it is still pending, then leave

	b.leave(w1, "db")
	select {
	case <-w2.ready:
	default:
		t.Fatal("leaving did not pass the wake-up on")
	}
	if b.queues["db"][0] != w2 || len(b.queues["db"]) != 1 {
		t.Fatal("queue does not hold just w2")
	}
}

func TestAcquireStress(t *testing.T) {
	// Waiters across a tree of budgets, some giving up early. Nobody may
	// ever exceed a limit, and everyone who does not give up must get a slot:
	// a lost wake-up shows up as a hang.
	root := New(WithConcurrency("db", 3))
	children := []*Budget{
		root.Child(WithConcurrency("db", 2)),
		root.Child(WithConcurrency("db", 1)),
		root.Child(),
		root.Child(WithConcurrency("db", 2)),
	}
	grandchild := children[0].Child(WithConcurrency("db", 1))
	budgets := append(children, grandchild)

	limits := map[*Budget]int64{root: 3, children[0]: 2, children[1]: 1, children[3]: 2, grandchild: 1}
	var inFlight sync.Map // *Budget -> *atomic.Int64, counted along each chain
	for b := range limits {
		inFlight.Store(b, new(atomic.Int64))
	}
	track := func(b *Budget, delta int64) {
		for cur := b; cur != nil; cur = cur.parent {
			if c, ok := inFlight.Load(cur); ok {
				if n := c.(*atomic.Int64).Add(delta); n > limits[cur] {
					t.Errorf("%d operations in flight, limit %d", n, limits[cur])
				}
			}
		}
	}

	var wg sync.WaitGroup
	var granted, gaveUp atomic.Int64
	for i := range 200 {
		b := budgets[i%len(budgets)]
		wg.Go(func() {
			for range 10 {
				ctx, cancel := context.Background(), context.CancelFunc(func() {})
				if rand.IntN(4) == 0 {
					ctx, cancel = context.WithTimeout(ctx, time.Duration(rand.IntN(200))*time.Microsecond)
				}
				release, err := b.Acquire(ctx, "db")
				cancel()
				if err != nil {
					gaveUp.Add(1)
					continue
				}
				track(b, 1)
				if rand.IntN(2) == 0 {
					time.Sleep(time.Duration(rand.IntN(50)) * time.Microsecond)
				}
				track(b, -1)
				release()
				granted.Add(1)
			}
		})
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("waiters still blocked after 30s: lost wake-up")
	}

	if granted.Load()+gaveUp.Load() != 2000 || granted.Load() == 0 {
		t.Fatalf("granted %d, gave up %d; want 2000 in total", granted.Load(), gaveUp.Load())
	}
	for _, b := range append(budgets, root) {
		if b.InFlight("db") != 0 || queued(b, "db") != 0 {
			t.Fatalf("leftover state: InFlight = %d, queued = %d", b.InFlight("db"), queued(b, "db"))
		}
	}
}
