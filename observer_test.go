package opbudget

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// recorder collects the events reported to an observer.
type recorder struct {
	mu     sync.Mutex
	events []Event
}

func (r *recorder) observe(e Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

func (r *recorder) all() []Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Event(nil), r.events...)
}

func TestObserverLimitExceeded(t *testing.T) {
	var rootRec, childRec recorder
	root := New(WithName("root"), WithLimit("http", 3), WithObserver(rootRec.observe))
	child := root.Child(WithLimit("http", 1), WithObserver(childRec.observe))
	sibling := root.Child()

	if err := child.Consume("http", 1); err != nil {
		t.Fatal(err)
	}
	if len(rootRec.all()) != 0 {
		t.Fatal("a successful charge reported an event")
	}

	childErr := child.Consume("http", 1)  // the child's own limit rejects
	rootErr := sibling.Consume("http", 5) // the root's limit rejects

	got := rootRec.all()
	if len(got) != 2 {
		t.Fatalf("root observer got %d events, want 2: %v", len(got), got)
	}
	if e := got[0]; e.Kind != LimitExceeded || e.Budget != child || e.Resource != "http" || e.Err != childErr {
		t.Fatalf("first event = %+v, want LimitExceeded by the child", e)
	}
	if e := got[1]; e.Kind != LimitExceeded || e.Budget != root || e.Err != rootErr {
		t.Fatalf("second event = %+v, want LimitExceeded by the root", e)
	}
	if c := childRec.all(); len(c) != 1 || c[0].Budget != child {
		t.Fatalf("child observer got %v, want only the child's event", c)
	}
}

func TestObserverExpiredOnce(t *testing.T) {
	var rec recorder
	b := New(WithDeadline(time.Now().Add(-time.Second)), WithObserver(rec.observe), WithConcurrency("db", 1))

	for range 3 {
		if err := b.Consume("http", 1); !errors.Is(err, ErrExpired) {
			t.Fatalf("err = %v, want ErrExpired", err)
		}
	}
	if _, err := b.TryAcquire("db"); !errors.Is(err, ErrExpired) {
		t.Fatalf("TryAcquire = %v, want ErrExpired", err)
	}

	got := rec.all()
	if len(got) != 1 || got[0].Kind != Expired || got[0].Budget != b || got[0].Err != ErrExpired {
		t.Fatalf("events = %+v, want a single Expired", got)
	}
}

func TestObserverExpiredThroughContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rec recorder
		b := New(WithTimeout(time.Second), WithObserver(rec.observe))
		ctx, cancel := b.Context(context.Background())
		defer cancel()

		time.Sleep(2 * time.Second)
		// The context is done, so these return its cause without asking the
		// budget, and must still report the expiry.
		if err := Consume(ctx, "http", 1); !errors.Is(err, ErrExpired) {
			t.Fatalf("Consume = %v, want ErrExpired", err)
		}
		if _, err := Acquire(ctx, "db"); !errors.Is(err, ErrExpired) {
			t.Fatalf("Acquire = %v, want ErrExpired", err)
		}

		if got := rec.all(); len(got) != 1 || got[0].Kind != Expired {
			t.Fatalf("events = %+v, want a single Expired", got)
		}
	})
}

func TestObserverAcquireWaited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rec recorder
		b := New(WithConcurrency("db", 1), WithObserver(rec.observe))
		hold, err := b.TryAcquire("db")
		if err != nil {
			t.Fatal(err)
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			release, err := b.Acquire(context.Background(), "db")
			if err != nil {
				t.Error(err)
				return
			}
			release()
		}()

		time.Sleep(3 * time.Second)
		hold()
		<-done

		got := rec.all()
		if len(got) != 1 {
			t.Fatalf("events = %+v, want one AcquireWaited", got)
		}
		if e := got[0]; e.Kind != AcquireWaited || e.Budget != b || e.Resource != "db" || e.Waited != 3*time.Second || e.Err != nil {
			t.Fatalf("event = %+v, want AcquireWaited after 3s", e)
		}
	})
}

func TestObserverAcquireGaveUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rec recorder
		b := New(
			WithTimeout(time.Minute),
			WithConcurrency("db", 1),
			WithAcquireTimeout("db", 2*time.Second),
			WithObserver(rec.observe),
		)
		hold, err := b.TryAcquire("db")
		if err != nil {
			t.Fatal(err)
		}
		defer hold()

		if _, err := b.Acquire(context.Background(), "db"); !errors.Is(err, ErrConcurrencyExceeded) {
			t.Fatalf("err = %v, want ErrConcurrencyExceeded", err)
		}
		got := rec.all()
		if len(got) != 1 {
			t.Fatalf("events = %+v, want one AcquireGaveUp", got)
		}
		if e := got[0]; e.Kind != AcquireGaveUp || e.Waited != 2*time.Second || !errors.Is(e.Err, ErrConcurrencyExceeded) {
			t.Fatalf("event = %+v, want AcquireGaveUp after 2s", e)
		}
	})
}

func TestObserverAcquireGaveUpAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var rec recorder
		b := New(WithTimeout(5*time.Second), WithConcurrency("db", 1), WithObserver(rec.observe))
		hold, err := b.TryAcquire("db")
		if err != nil {
			t.Fatal(err)
		}
		defer hold()

		time.Sleep(time.Second)
		if _, err := b.Acquire(context.Background(), "db"); !errors.Is(err, ErrExpired) {
			t.Fatalf("err = %v, want ErrExpired", err)
		}
		got := rec.all()
		if len(got) != 2 || got[0].Kind != Expired || got[1].Kind != AcquireGaveUp || got[1].Waited != 4*time.Second {
			t.Fatalf("events = %+v, want Expired then AcquireGaveUp after 4s", got)
		}
	})
}

func TestObserverQuietWithoutWaiting(t *testing.T) {
	var rec recorder
	b := New(WithConcurrency("db", 1), WithLimit("http", 5), WithObserver(rec.observe))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	release, err := b.Acquire(context.Background(), "db")
	if err != nil {
		t.Fatal(err)
	}
	release()
	_ = b.Consume("http", 1)
	if _, err := b.Acquire(ctx, "db"); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if got := rec.all(); len(got) != 0 {
		t.Fatalf("events = %+v, want none", got)
	}
}

func TestObserverMayUseBudget(t *testing.T) {
	// Observers run after every lock is released, so they can call back in.
	var used int64
	var b *Budget
	b = New(WithLimit("http", 1), WithObserver(func(e Event) {
		used = b.Used("http")
		_ = b.Consume("audit", 1)
		_ = e.Budget.Snapshot()
	}))
	_ = b.Consume("http", 2)
	if used != 0 || b.Used("audit") != 1 {
		t.Fatalf("used = %d, audit = %d; want 0, 1", used, b.Used("audit"))
	}
}

func TestEventKindString(t *testing.T) {
	for k, want := range map[EventKind]string{
		LimitExceeded: "LimitExceeded",
		Expired:       "Expired",
		AcquireWaited: "AcquireWaited",
		AcquireGaveUp: "AcquireGaveUp",
		EventKind(0):  "EventKind(0)",
	} {
		if got := k.String(); got != want {
			t.Errorf("%d.String() = %q, want %q", int(k), got, want)
		}
	}
}
