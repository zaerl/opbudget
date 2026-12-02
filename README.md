# opbudget

Resource budgets for whole operations in Go.

Timeouts and rate limits usually apply to a single call. opbudget lets you set limits for an
entire operation, such as one HTTP request, one job or one checkout, and enforce them anywhere in
the call tree through the `context.Context` you already pass around.

```
POST /api/checkout            budget: 3s, 5 HTTP calls, 10 SQL queries, 2 concurrent DB ops
    ├── Validate customer        ─┐
    ├── Fetch product information │
    ├── Check inventory           │  every step draws from the same budget
    ├── Calculate shipping        │
    ├── Charge payment            │
    └── Create order             ─┘
```

## Install

```bash
go get github.com/zaerl/opbudget
```

Requires Go 1.25 or later.

## Quick start

```go
budget := opbudget.New(
	opbudget.WithTimeout(3*time.Second),
	opbudget.WithLimit("http", 5),
	opbudget.WithLimit("sql", 10),
	opbudget.WithLimit("retry", 3),
	opbudget.WithConcurrency("db", 2),
)

ctx, cancel := budget.Context(r.Context())
defer cancel()

if err := service.Checkout(ctx, req); err != nil {
	return err
}
```

Deep inside the call tree, charge the budget before doing the work:

```go
func (c *Client) GetProduct(ctx context.Context, id string) (*Product, error) {
	if err := opbudget.Consume(ctx, "http", 1); err != nil {
		return nil, err // limit reached, or the budget has expired
	}
	// ... perform the request ...
}
```

`opbudget.Consume` and `opbudget.Acquire` do nothing when the context carries no budget, so
instrumented code works the same with or without one.

## Features

| Capability    | API                                                                         |
| ------------- | --------------------------------------------------------------------------- |
| Deadlines     | `WithTimeout`, `WithDeadline`, `WithReserve`, `Budget.Context`              |
| Counters      | `Consume`, `Used`, `Reader`                                                 |
| Limits        | `WithLimit`, `WithCancelOnExceed`, `ErrLimitExceeded`, `*LimitError`        |
| Concurrency   | `WithConcurrency`, `WithAcquireTimeout`, `Acquire`, `TryAcquire`            |
| Cancellation  | The context from `Budget.Context` is cancelled at the deadline              |
| Child budgets | `Budget.Child`, `opbudget.Child`, `WithTimeoutFraction`                     |
| Observability | `WithName`, `WithObserver`, `Remaining`, `InFlight`, `TimeLeft`, `Snapshot` |
| HTTP          | `httpbudget.Transport`, `httpbudget.Middleware`                             |

### Deadlines and cancellation

`WithTimeout` starts counting when `New` is called. `WithDeadline` sets an absolute time; if you
give both, the earliest one wins.

`Budget.Context` returns a context that is cancelled when the deadline passes, with `ErrExpired`
as its cause:

```go
<-ctx.Done()
errors.Is(context.Cause(ctx), opbudget.ErrExpired) // true
```

Always call the returned `cancel`, as with `context.WithTimeout`. If the parent context has an
earlier deadline (or the same one), that deadline and its cause apply instead.

`opbudget.Child` adopts the deadline of the context it is given, so a budget created inside a
handler whose request already has a deadline reports it through `TimeLeft` and `Expired`. An
earlier deadline from `WithTimeout` or `WithDeadline` still wins. `Budget.Context` never changes
the budget itself, because one budget can be attached to several contexts.

`WithReserve(d)` makes the budget expire `d` early, keeping time back for what happens after the
operation, such as writing the response:

```go
budget := opbudget.New(
	opbudget.WithTimeout(3*time.Second),
	opbudget.WithReserve(200*time.Millisecond), // downstream work stops at 2.8s
)
```

`Deadline`, `TimeLeft`, `Expired` and the context all use the earlier time. Children are capped by
it, so they keep the reserve without subtracting it again.

### Counters and limits

`Consume(resource, n)` adds `n` to a named counter. Resource names are plain strings you choose
(`"http"`, `"sql"`, `"retry"`, `"bytes"`, ...). Every resource is counted; only those with a
`WithLimit` are rejected.

A charge is all-or-nothing: if it would exceed the limit, nothing is charged and the error tells
you why:

```go
err := opbudget.Consume(ctx, "sql", 1)

if errors.Is(err, opbudget.ErrLimitExceeded) {
	var le *opbudget.LimitError
	errors.As(err, &le) // le.Resource, le.Limit, le.Used, le.Requested
}
```

Counters only go up, which makes them a good fit for byte totals too:
`WithLimit("bytes", 5<<20)` caps the total payload at 5 MB.

By default a rejected charge fails only the call that made it. With `WithCancelOnExceed`, it
stops the whole operation: the budget's contexts are cancelled with the `*LimitError` as their
cause, so work that only watches `ctx` stops too.

```go
budget := opbudget.New(
	opbudget.WithLimit("sql", 10),
	opbudget.WithCancelOnExceed("sql"), // no arguments: any limited resource
)
ctx, cancel := budget.Context(r.Context())
defer cancel()

// ... the 11th query is rejected, and then:
errors.Is(context.Cause(ctx), opbudget.ErrLimitExceeded) // true
```

Only the budget whose limit rejects the charge decides. If a child's charge breaks its parent's
limit, the parent's contexts are cancelled when the parent has the option, and contexts derived
from them (such as the child's, from `opbudget.Child`) go with them. Contexts handed out after
that start cancelled.

### Concurrency

`WithConcurrency(resource, max)` caps how many operations on a resource may run at the same time.
Take a slot before the work and give it back afterwards:

```go
release, err := opbudget.Acquire(ctx, "db")
if err != nil {
	return err // context cancelled, or the budget has expired
}
defer release()
```

`Acquire` waits for a free slot. `TryAcquire` never waits and returns `ErrConcurrencyExceeded`
instead. Calling `release` more than once is safe.

Waiting is first come, first served. Callers blocked on the same budget get slots in the order they
started waiting, and a later caller, including `TryAcquire`, never takes a slot ahead of them. A
caller only waits behind others blocked on the same budget, so a child that is full does not hold
back its siblings while the parent has room. A release wakes one waiter, not all of them.

`WithAcquireTimeout(resource, d)` caps how long `Acquire` waits for a slot, separately from the
budget's deadline. When the wait runs out, `Acquire` returns `ErrConcurrencyExceeded`. The
shortest cap set in a budget or its ancestors applies.

### Child budgets

Give part of an operation a smaller budget of its own:

```go
ctx, cancel := opbudget.Child(ctx,
	opbudget.WithTimeout(500*time.Millisecond),
	opbudget.WithLimit("http", 2),
)
defer cancel()

err := shipping.Quote(ctx, order)
```

Everything a child spends also counts against its parents, and a child's deadline is the earliest
of its own, its parents' and (for `opbudget.Child`) the context's.

`WithTimeoutFraction(f)` gives a child a share of the time its parent has left, instead of a fixed
timeout, so one step cannot use up the whole deadline:

```go
ctx, cancel := opbudget.Child(ctx, opbudget.WithTimeoutFraction(0.25)) // 2s left: 500ms
```

It has no effect when nothing above the child has a deadline. A child can therefore never outspend
its parent. Charges and concurrency slots are taken in the whole chain or not at all.

### Observability

```go
budget.Name()            // label set with WithName
budget.Used("http")      // consumed so far, including children
budget.Remaining("http") // what is left, taking parent limits into account
budget.InFlight("db")    // operations currently holding a slot
budget.TimeLeft()        // time until the deadline
budget.Snapshot()        // copy of name, creation time, deadline, limits, usage and in-flight counts
```

`Snapshot` is handy for logging or exporting metrics at the end of an operation.

`WithName("checkout")` labels a budget. The name appears in `Snapshot` and in the `*LimitError`
of the budget that rejected a charge (`le.Name`, and `... in budget "checkout" ...` in the
message), which tells you which level of a budget tree said no. Children do not inherit it.

`WithObserver` reports events as they happen, for metrics, logs or traces:

```go
budget := opbudget.New(
	opbudget.WithLimit("http", 5),
	opbudget.WithObserver(func(e opbudget.Event) {
		metrics.Inc("budget_events", e.Kind.String(), e.Resource)
	}),
)
```

| `Event.Kind`    | When                                                               |
| --------------- | ------------------------------------------------------------------ |
| `LimitExceeded` | A charge was rejected; `Budget` is the one whose limit said no     |
| `Expired`       | A call failed because the deadline had passed (once per budget)    |
| `AcquireWaited` | `Acquire` got a slot after waiting; `Waited` says how long         |
| `AcquireGaveUp` | `Acquire` gave up after waiting; `Err` says why, `Waited` how long |

An event goes to the observers of the budget it happened in and of all its ancestors, so one
observer on the root sees the whole tree. Successful charges and acquisitions that did not wait
report nothing; use `Snapshot` for totals. The observer runs on the goroutine that triggered the
event, after every budget lock is released, so it may call the budget's methods, but the caller
waits for it: keep it quick.

### Charging without calling Consume

`opbudget.Reader` charges every byte read to a counter. Each read asks for no more than the budget
has left, and once the limit is reached `Read` returns the `*LimitError`:

```go
body := opbudget.Reader(ctx, file, "bytes") // with WithLimit("bytes", 5<<20): at most 5 MB
```

### HTTP

The `httpbudget` subpackage charges budgets from `net/http` code. It lives in its own package so
that the core does not import `net/http`.

```go
import "github.com/zaerl/opbudget/httpbudget"
```

`httpbudget.Transport` wraps an `http.RoundTripper`. Each field names the resource to charge;
empty fields are skipped:

```go
client := &http.Client{Transport: &httpbudget.Transport{
	Requests:    "http",  // charge 1 per request
	Concurrency: "http",  // hold a slot while the request is in flight
	Bytes:       "bytes", // charge response body bytes
}}
```

The slot and the request charge are taken before the request is sent; if either is refused, the
request is not sent and `client.Do` returns an error that matches the opbudget sentinels with
`errors.Is`. The slot is held until the response body is read to the end or closed, so always
close response bodies.

`httpbudget.Middleware` gives every incoming request a budget of its own. It adopts the request's
deadline and is named after the route that matched, so wrap the handlers you register, not the
mux:

```go
mux.Handle("POST /api/checkout", httpbudget.Middleware(checkout,
	opbudget.WithTimeout(3*time.Second),
	opbudget.WithLimit("http", 5),
)) // budget.Name() == "POST /api/checkout"
```

## Errors

| Error                    | When                                                                                      |
| ------------------------ | ----------------------------------------------------------------------------------------- |
| `ErrExpired`             | The budget's deadline has passed                                                          |
| `ErrLimitExceeded`       | A charge would exceed a limit (wrapped in `*LimitError`)                                  |
| `ErrConcurrencyExceeded` | `TryAcquire` found no free slot, or an `Acquire` wait set by `WithAcquireTimeout` ran out |

If the context is cancelled for another reason, `Consume` and `Acquire` return
`context.Cause(ctx)`. With `WithCancelOnExceed`, that cause is the `*LimitError` that stopped the
operation, so it still matches `ErrLimitExceeded`.

## Concurrency safety

A `Budget` is safe for concurrent use by multiple goroutines.

## Testing code that uses budgets

Deadlines, `WithTimeout`, `WithAcquireTimeout` and the contexts from `Budget.Context` all use the
standard `time` and `context` packages, so tests can fake time with
[`testing/synctest`](https://pkg.go.dev/testing/synctest) instead of sleeping:

```go
func TestCheckoutTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		budget := opbudget.New(opbudget.WithTimeout(3 * time.Second))
		ctx, cancel := budget.Context(context.Background())
		defer cancel()

		time.Sleep(4 * time.Second) // instant: time is fake inside the bubble
		err := opbudget.Consume(ctx, "http", 1)
		// errors.Is(err, opbudget.ErrExpired) == true
	})
}
```

## Versioning

opbudget follows [Semantic Versioning](https://semver.org/). Releases are git tags (`v0.2.0`),
and the `opbudget.Version` constant holds the current version without the `v`. While the major
version is 0, minor releases may change the API. See [CHANGELOG.md](CHANGELOG.md) for what each
release changed.

```bash
go get github.com/zaerl/opbudget@v0.2.0
```
