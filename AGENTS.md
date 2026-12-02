# opbudget

Go library for resource budgets that span a whole operation (an HTTP request, a job), not a single
call. One `Budget` holds a shared deadline, named counters with limits, and concurrency caps. It
rides on `context.Context`, so any code in the call tree can charge it.

```go
budget := opbudget.New(
    opbudget.WithTimeout(3*time.Second),  // shared deadline
    opbudget.WithLimit("http", 5),        // counter with a limit
    opbudget.WithConcurrency("db", 2),    // max operations in flight
)
ctx, cancel := budget.Context(parent)
defer cancel()

// anywhere below:
err := opbudget.Consume(ctx, "http", 1)
release, err := opbudget.Acquire(ctx, "db")
```

[README.md](README.md) is the user documentation and the full API tour. Read it before changing the
public API, and update it in the same change.

## Commands

```bash
gofmt -l .           # must print nothing
go vet ./...
go test -race ./...  # always with -race
```

All three must be clean before a change is done.

## Rules

### Behavior (don't break these)
- **Children charge their ancestors.** Counters and concurrency slots apply to the whole chain from
  the child to the root, all-or-nothing: if any budget rejects, nothing is charged anywhere.
- **Lock order is child first, then parents.** Take chain locks only through `lockChain`.
- **A child's deadline is never later than its parent's.** `WithTimeout` counts from `New`/`Child`,
  not from `Context`.
- **Package-level `Child` adopts the context's deadline** (only tightening). `Budget.Context` never
  mutates the budget: one budget may be attached to many contexts.
- **A budget's configuration is immutable after `New`/`Child`** (deadline, limits, concurrency
  caps, acquire timeouts, cancel-on-exceed resources), so it is read without locks. Compute
  everything deadline-related (timeout, fraction, reserve) once, in `newBudget`. Mutable state
  (counters, in-flight slots, wait queues, the cancel registry) lives under `mu`.
- **`Acquire` is first come, first served.** A blocked caller waits in the queue of exactly one
  budget: the first in its chain (child first) that is full or has an earlier caller queued. A
  release wakes only the head of each queue in its chain; a woken caller that cannot use the slot,
  or that gives up, must wake the next one (`leaveLocked`). Never grant a slot across chains under
  the wrong locks: woken callers retry under their own chain's locks.
- **Observers run outside every lock,** on the goroutine that triggered the event, and receive
  events from the budget and all its descendants. Never call `notify` while holding `mu`.
- **`WithCancelOnExceed`: the rejecting budget decides.** It cancels the contexts its own `Context`
  handed out, with the `*LimitError` as cause. Cancel functions run after the chain locks are
  released, never under them.
- **No budget means no limits.** Package-level helpers taking a `context.Context` are no-ops when
  the context carries no budget.
- **Errors match sentinels** (`ErrExpired`, `ErrLimitExceeded`, `ErrConcurrencyExceeded`) via
  `errors.Is`. When the context is done, return `context.Cause(ctx)`.
- **Every `Budget` method is safe for concurrent use.**

### Code
- Go 1.25 minimum (`go.mod`): no newer language or library features.
- Standard library only. Ask before adding a dependency.
- Every exported identifier needs a doc comment, tests and a README mention.
- Tests that use unexported state go in `package opbudget`; runnable examples go in
  `example_test.go` (`package opbudget_test`) with an `// Output:` block. Subpackages follow the
  same pattern (`httpbudget/example_test.go`, `package httpbudget_test`).
- Time-dependent tests use `testing/synctest` (fake time) instead of sleeping, where possible.
- No license headers in source files: the root `LICENSE` (MIT) covers the whole module.

## Layout

The core is a single package at the repository root, with no `net/http` import. Integrations
live in subpackages that use only the core's public API (no unexported access), so they could be
written by users too.

| File | Contents |
| ---- | -------- |
| `budget.go` | Package doc, `Budget`, `New`, `Child`, `Consume`, cancel-on-exceed registry, observability methods, `lockChain` |
| `concurrency.go` | `Acquire`, `TryAcquire`, `InFlight`, FIFO wait queues and wake-up hand-off |
| `context.go` | `Budget.Context`, `From`, package-level `Consume` / `Acquire` / `Child` |
| `options.go` | `Option` and the `With*` functions |
| `reader.go` | `Reader`: an `io.Reader` that charges bytes read |
| `observer.go` | `WithObserver`, `Event`, `EventKind`, and the `notify` / `expired` helpers |
| `errors.go` | Sentinel errors and `*LimitError` |
| `version.go` | `Version` constant (semver, matches the latest `vX.Y.Z` tag) |
| `httpbudget/` | `Transport` (outgoing requests) and `Middleware` (incoming requests) |

## Releasing
- Bump `Version` in `version.go`, move the `[Unreleased]` entries in `CHANGELOG.md` under the new
  version, then tag the release commit `v<Version>`.
