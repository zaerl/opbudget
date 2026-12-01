package opbudget_test

import (
	"context"
	"errors"
	"fmt"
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
