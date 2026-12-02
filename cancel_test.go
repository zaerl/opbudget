package opbudget

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

// isCancelledBy reports whether ctx is done with a *LimitError for resource as
// its cause.
func isCancelledBy(ctx context.Context, resource string) bool {
	if ctx.Err() == nil {
		return false
	}
	var le *LimitError
	return errors.As(context.Cause(ctx), &le) && le.Resource == resource
}

func TestCancelOnExceed(t *testing.T) {
	b := New(WithLimit("http", 1), WithCancelOnExceed("http"))
	ctx, cancel := b.Context(context.Background())
	defer cancel()
	other, cancelOther := b.Context(context.Background())
	defer cancelOther()

	if err := Consume(ctx, "http", 1); err != nil {
		t.Fatal(err)
	}
	if ctx.Err() != nil {
		t.Fatal("context cancelled before any charge was rejected")
	}

	err := Consume(ctx, "http", 1)
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("err = %v, want ErrLimitExceeded", err)
	}
	if !isCancelledBy(ctx, "http") || !isCancelledBy(other, "http") {
		t.Fatalf("contexts not cancelled by the limit: %v, %v", context.Cause(ctx), context.Cause(other))
	}

	// Later charges fail with the same cause, even on other resources.
	if err := Consume(ctx, "sql", 1); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("later Consume = %v, want the LimitError cause", err)
	}

	// New contexts start cancelled.
	late, cancelLate := b.Context(context.Background())
	defer cancelLate()
	if !isCancelledBy(late, "http") {
		t.Fatalf("new context cause = %v, want the LimitError", context.Cause(late))
	}
}

func TestCancelOnExceedWithDeadline(t *testing.T) {
	b := New(WithTimeout(time.Hour), WithLimit("http", 0), WithCancelOnExceed())
	ctx, cancel := b.Context(context.Background())
	defer cancel()

	_ = b.Consume("http", 1)
	if !isCancelledBy(ctx, "http") {
		t.Fatalf("cause = %v, want the LimitError", context.Cause(ctx))
	}
}

func TestCancelOnExceedOnlyListedResources(t *testing.T) {
	b := New(WithLimit("http", 0), WithLimit("sql", 0), WithCancelOnExceed("http"))
	ctx, cancel := b.Context(context.Background())
	defer cancel()

	if err := Consume(ctx, "sql", 1); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("err = %v, want ErrLimitExceeded", err)
	}
	if ctx.Err() != nil {
		t.Fatal("a rejected sql charge cancelled a budget that cancels on http only")
	}
	_ = Consume(ctx, "http", 1)
	if !isCancelledBy(ctx, "http") {
		t.Fatalf("cause = %v, want the http LimitError", context.Cause(ctx))
	}
}

func TestCancelOnExceedAllResources(t *testing.T) {
	b := New(WithLimit("sql", 0), WithCancelOnExceed())
	ctx, cancel := b.Context(context.Background())
	defer cancel()

	_ = Consume(ctx, "sql", 1)
	if !isCancelledBy(ctx, "sql") {
		t.Fatalf("cause = %v, want the sql LimitError", context.Cause(ctx))
	}
}

func TestCancelOnExceedRejectingBudgetDecides(t *testing.T) {
	// The parent cancels; a child's charge breaks the parent's limit.
	root := New(WithLimit("http", 1), WithCancelOnExceed())
	rootCtx, cancel := root.Context(context.Background())
	defer cancel()
	childCtx, childCancel := Child(rootCtx)
	defer childCancel()

	_ = Consume(childCtx, "http", 2)
	if !isCancelledBy(rootCtx, "http") || !isCancelledBy(childCtx, "http") {
		t.Fatalf("causes = %v, %v; want the LimitError in both",
			context.Cause(rootCtx), context.Cause(childCtx))
	}

	// The child cancels, but the parent's limit rejects: nothing is cancelled.
	quiet := New(WithLimit("http", 1))
	quietCtx, cancelQuiet := quiet.Context(context.Background())
	defer cancelQuiet()
	childCtx2, childCancel2 := Child(quietCtx, WithCancelOnExceed())
	defer childCancel2()

	if err := Consume(childCtx2, "http", 2); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("err = %v, want ErrLimitExceeded", err)
	}
	if childCtx2.Err() != nil || quietCtx.Err() != nil {
		t.Fatal("a limit without WithCancelOnExceed cancelled a context")
	}

	// The child's own limit rejects: only the child's contexts are cancelled.
	childCtx3, childCancel3 := Child(quietCtx, WithLimit("http", 0), WithCancelOnExceed())
	defer childCancel3()
	_ = Consume(childCtx3, "http", 1)
	if !isCancelledBy(childCtx3, "http") || quietCtx.Err() != nil {
		t.Fatal("the child's limit should cancel the child's context and leave the parent's alone")
	}
}

func TestCancelOnExceedFromReader(t *testing.T) {
	b := New(WithLimit("bytes", 4), WithCancelOnExceed("bytes"))
	ctx, cancel := b.Context(context.Background())
	defer cancel()

	if _, err := io.ReadAll(Reader(ctx, strings.NewReader("too long"), "bytes")); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("err = %v, want ErrLimitExceeded", err)
	}
	if !isCancelledBy(ctx, "bytes") {
		t.Fatalf("cause = %v, want the bytes LimitError", context.Cause(ctx))
	}
}

func TestCancelForgetsContexts(t *testing.T) {
	b := New(WithLimit("http", 1), WithCancelOnExceed())
	for range 10 {
		_, cancel := b.Context(context.Background())
		cancel()
	}
	_, cancel := b.Context(context.Background())
	b.mu.Lock()
	tracked := len(b.cancels)
	b.mu.Unlock()
	cancel()
	if tracked != 1 {
		t.Fatalf("tracking %d contexts, want 1 (cancelled ones must be forgotten)", tracked)
	}

	plain := New()
	_, cancelPlain := plain.Context(context.Background())
	defer cancelPlain()
	if len(plain.cancels) != 0 {
		t.Fatal("a budget without WithCancelOnExceed tracks its contexts")
	}
}

func TestCancelOnExceedConcurrent(t *testing.T) {
	const workers = 50
	b := New(WithLimit("http", workers/2), WithCancelOnExceed())

	var wg sync.WaitGroup
	ctxs := make([]context.Context, workers)
	for i := range workers {
		wg.Go(func() {
			ctx, cancel := b.Context(context.Background())
			defer cancel()
			ctxs[i] = ctx
			_ = Consume(ctx, "http", 1)
			<-ctx.Done()
		})
	}
	wg.Wait()

	// Every worker waited for its context to be done before cancelling it,
	// so every context was cancelled by the rejected charge.
	for i, ctx := range ctxs {
		if !isCancelledBy(ctx, "http") {
			t.Fatalf("context %d cause = %v, want the LimitError", i, context.Cause(ctx))
		}
	}
	if got := b.Used("http"); got != workers/2 {
		t.Fatalf("Used = %d, want %d", got, workers/2)
	}
}
