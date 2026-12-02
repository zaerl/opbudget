# Changelog

All notable changes to this module are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the module uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

### Changed


### Fixed

## [0.3.0] - 2026-12-02

### Added

- `opbudget.Reader`: charges every byte read to a counter and stops at its limit.
- `httpbudget` subpackage: `Transport` charges requests, concurrency slots and response body bytes
  for outgoing HTTP requests; `Middleware` gives each incoming request a budget named after its
  route.
- `WithCancelOnExceed`: a charge rejected by the budget cancels the budget's contexts, with the
  `*LimitError` as their cause, so the whole operation stops.
- `WithObserver`, `Event` and `EventKind`: report rejected charges, expiry, and `Acquire` calls that
  waited or gave up, to observers on the budget and its ancestors.

### Changed

- `Acquire` is first come, first served: callers blocked on the same budget get slots in arrival
  order, and `TryAcquire` no longer takes a slot ahead of waiting callers. A release wakes one
  waiter instead of all of them.

### Fixed

## [0.2.0] - 2026-12-02

### Added

- `WithName` and `Budget.Name`. The name is included in `Snapshot.Name` and, for the budget that
  rejected a charge, in `LimitError.Name` and its message.
- `WithReserve`: expire a budget early, keeping time back for work after the operation.
- `WithTimeoutFraction`: give a child a share of the time its parent (or context) has left.
- `WithAcquireTimeout`: cap how long `Acquire` waits for a slot; it then returns
  `ErrConcurrencyExceeded`. The shortest cap in the chain applies.

### Changed

- `opbudget.Child` caps the new budget's deadline at the context's deadline, so `TimeLeft`,
  `Expired` and `Snapshot` agree with the context.
- `Budget.Context` keeps the parent context's deadline and cause when the parent expires no later
  than the budget, instead of racing two timers that fire together.

## [0.1.0] - 2026-12-02

First release.

### Added

- `Budget` with a shared deadline (`WithTimeout`), named counters with limits (`WithLimit`) and
  concurrency caps (`WithConcurrency`).
- Child budgets that charge their ancestors all-or-nothing.
- `context.Context` integration: `Budget.Context`, `From`, and package-level `Consume`, `Acquire`
  and `Child`.
- Observability methods and `Snapshot`.
- Sentinel errors `ErrExpired`, `ErrLimitExceeded`, `ErrConcurrencyExceeded` and `*LimitError`.
- `Version` constant.

[Unreleased]: https://github.com/zaerl/opbudget/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/zaerl/opbudget/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/zaerl/opbudget/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/zaerl/opbudget/releases/tag/v0.1.0
