package opbudget_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/zaerl/opbudget"
)

func fetchProduct(ctx context.Context) error {
	// Charge the operation's budget before doing the outbound call.
	if err := opbudget.Consume(ctx, "http", 1); err != nil {
		return err
	}
	// ... perform the HTTP request ...
	return nil
}

func Example() {
	budget := opbudget.New(
		opbudget.WithTimeout(3*time.Second),
		opbudget.WithLimit("http", 2),
		opbudget.WithLimit("sql", 10),
	)

	ctx, cancel := budget.Context(context.Background())
	defer cancel()

	for range 3 {
		if err := fetchProduct(ctx); errors.Is(err, opbudget.ErrLimitExceeded) {
			fmt.Println("rejected:", err)
		}
	}

	remaining, _ := budget.Remaining("http")
	fmt.Println("http used:", budget.Used("http"), "remaining:", remaining)

	// Output:
	// rejected: opbudget: limit exceeded for "http": used 2 + requested 1 > limit 2
	// http used: 2 remaining: 0
}

func ExampleBudget_Acquire() {
	budget := opbudget.New(opbudget.WithConcurrency("db", 2))
	ctx, cancel := budget.Context(context.Background())
	defer cancel()

	release, err := opbudget.Acquire(ctx, "db")
	if err != nil {
		return
	}
	defer release()

	fmt.Println("db in flight:", budget.InFlight("db"))
	// Output:
	// db in flight: 1
}

func ExampleWithName() {
	budget := opbudget.New(
		opbudget.WithName("checkout"),
		opbudget.WithLimit("http", 1),
	)
	_ = budget.Consume("http", 1)
	fmt.Println(budget.Consume("http", 1))
	// Output:
	// opbudget: limit exceeded for "http" in budget "checkout": used 1 + requested 1 > limit 1
}

func ExampleChild() {
	// A caller-imposed deadline, e.g. from an incoming request.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	ctx, cancelBudget := opbudget.Child(ctx, opbudget.WithLimit("http", 5))
	defer cancelBudget()

	budget, _ := opbudget.From(ctx)
	_, hasDeadline := budget.Deadline()
	fmt.Println("budget adopted the context deadline:", hasDeadline)
	// Output:
	// budget adopted the context deadline: true
}

func ExampleWithReserve() {
	// Stop downstream work 200ms early, leaving time to write the response.
	budget := opbudget.New(
		opbudget.WithTimeout(3*time.Second),
		opbudget.WithReserve(200*time.Millisecond),
	)
	s := budget.Snapshot()
	fmt.Println("budget lasts:", s.Deadline.Sub(s.CreatedAt))
	// Output:
	// budget lasts: 2.8s
}

func ExampleWithTimeoutFraction() {
	parent := opbudget.New(opbudget.WithTimeout(2 * time.Second))

	// The shipping quote may use at most a quarter of the time left.
	child := parent.Child(opbudget.WithTimeoutFraction(0.25))
	left, _ := child.TimeLeft()
	fmt.Println("child time:", left.Round(100*time.Millisecond))
	// Output:
	// child time: 500ms
}

func ExampleWithAcquireTimeout() {
	budget := opbudget.New(
		opbudget.WithConcurrency("db", 1),
		opbudget.WithAcquireTimeout("db", 10*time.Millisecond),
	)
	ctx, cancel := budget.Context(context.Background())
	defer cancel()

	release, _ := opbudget.Acquire(ctx, "db")
	defer release()

	// The only slot is taken: give up after 10ms instead of waiting longer.
	_, err := opbudget.Acquire(ctx, "db")
	fmt.Println(errors.Is(err, opbudget.ErrConcurrencyExceeded))
	// Output:
	// true
}

func ExampleReader() {
	budget := opbudget.New(opbudget.WithLimit("bytes", 5))
	ctx, cancel := budget.Context(context.Background())
	defer cancel()

	data, err := io.ReadAll(opbudget.Reader(ctx, strings.NewReader("hello, world"), "bytes"))
	fmt.Printf("%q %v\n", data, errors.Is(err, opbudget.ErrLimitExceeded))
	// Output:
	// "hello" true
}

func ExampleWithCancelOnExceed() {
	budget := opbudget.New(
		opbudget.WithLimit("sql", 2),
		opbudget.WithCancelOnExceed("sql"),
	)
	ctx, cancel := budget.Context(context.Background())
	defer cancel()

	for range 3 {
		_ = opbudget.Consume(ctx, "sql", 1)
	}

	// The third query broke the limit, which stopped the whole operation:
	// work that only watches ctx sees it too.
	<-ctx.Done()
	fmt.Println(context.Cause(ctx))
	// Output:
	// opbudget: limit exceeded for "sql": used 2 + requested 1 > limit 2
}

func ExampleWithObserver() {
	budget := opbudget.New(
		opbudget.WithName("checkout"),
		opbudget.WithLimit("http", 1),
		opbudget.WithObserver(func(e opbudget.Event) {
			// Export to metrics, logs or traces. Keep it quick: the caller waits.
			fmt.Printf("%s in %q on %s\n", e.Kind, e.Budget.Name(), e.Resource)
		}),
	)
	// Children report to their ancestors' observers too.
	child := budget.Child(opbudget.WithName("shipping"), opbudget.WithLimit("http", 5))

	_ = child.Consume("http", 1)
	_ = child.Consume("http", 1) // rejected by the parent's limit
	// Output:
	// LimitExceeded in "checkout" on http
}
