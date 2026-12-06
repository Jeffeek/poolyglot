# Changelog

All notable changes to the Swift implementation are documented here. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Versions are shared across every poolyglot language (one root `VERSION`, one
behavior spec).

## [Released]

### Added

- **Initial Swift implementation** (SwiftPM product `ConnPool`, module
  `ConnPool`; Swift 6, macOS 13+/iOS 16+/tvOS 16+/watchOS 9+ and Linux) at
  feature parity with the Python `connpool` package, the C# `ConnPool` package,
  the Java `connpool` package, the Go `connpool` module, the TypeScript
  `@jeffeek/connpool` package, the Rust `connpool-rs` crate, and the shared
  behavior spec:
  - `ConnectionPool<T>` (thread-safe, `NSCondition`, **zero package
    dependencies**) and `AsyncConnectionPool<F>` (async/await, cooperative
    `Task` cancellation with `defer`-based slot/borrow cleanup) as parallel
    implementations of the same model. `T` is tracked by reference identity
    (`AnyObject` — the Swift analog of Go's `comparable`).
  - Sizing (`minSize`/`maxSize` hard cap with slot reservation), rotation
    (`maxLifetime` with jitter, `maxUses`, `maxIdleTime`, LIFO/FIFO), health
    (validate-on-checkout, optional background `validateIdle`), resilience
    (`RetryPolicy` + `CircuitBreaker`, one failure per logical creation),
    backpressure (`maxWaiters`), observability (`PoolListener` + `PoolStats`
    with avg/p50/p95/p99 for acquire-wait and create-latency), graceful
    `close(timeout)`, warn-only leak detection, and `PoolRegistry` /
    `AsyncPoolRegistry` (pool-per-key).
  - `ConnectionFactory` / `AsyncConnectionFactory` (and `FnFactory` /
    `AsyncFnFactory` variants) as the seam users implement to pool anything.
  - Errors are a single `PoolError` enum, preserving the cross-language
    taxonomy; the factory create cause is available via `PoolError.sourceError`.
  - `CloseReason` / `BreakerState` / `IdleStrategy` raw values and
    `PoolStats.toDictionary()` keys are the snake_case wire strings shared
    across every language.
