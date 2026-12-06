# Changelog

All notable changes to the C++ implementation are documented here. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Versions are shared across every poolyglot language (one root `VERSION`, one
behavior spec).

## [Released]

### Added

- **Initial C++ implementation** (CMake library, module `connpool`, header
  namespace `connpool`; C++20, Clang toolchain) at feature parity with the
  Python `connpool` package, the C# `ConnPool` package, the Java `connpool`
  package, the Go `connpool` module, the TypeScript `@jeffeek/connpool` package,
  the Rust `connpool-rs` crate, the Swift `ConnPool` package, and the shared
  behavior spec:
  - `ConnectionPool<T>` (thread-safe, `std::mutex` + `std::condition_variable`,
    **zero runtime dependencies**) and `AsyncConnectionPool<T>` (C++20
    coroutines over a hand-rolled, zero-dependency single-threaded executor;
    cancellation is "destroy the Task", with coroutine-frame RAII drop-guards —
    `SlotGuard`/`BorrowGuard`/`WaiterGuard` — the analog of Rust's Drop guards)
    as parallel implementations of the same model. `T` is tracked by value
    identity (copyable + `std::hash`-able — the C++ analog of Go's `comparable`;
    use `std::shared_ptr<Conn>` or an id).
  - Circuit breaker, exponential-backoff retry with jitter, connection rotation
    (max lifetime with per-connection jitter, max idle time, max uses), lazy +
    background validation, leak detection, `PoolListener` observability hooks,
    `PoolStats`, and `PoolRegistry`/`AsyncPoolRegistry` (pool-per-key).
  - A single `PoolError` exception hierarchy (`PoolConfigError`,
    `PoolClosedError`, `PoolTimeoutError`, `PoolExhaustedError`,
    `ConnectionCreateError`, `CircuitOpenError`, `InvalidReleaseError`) — the
    C++ idiom for the shared error taxonomy.
  - **Identical wire values** to every sibling language: `close_reason_value`,
    `breaker_state_value`, `idle_strategy_value`, the
    `PoolConfig`/`RetryPolicy`/`BreakerConfig` defaults, and the
    `PoolStats::to_dictionary()` snake_case keys all match.
  - Public API facade `connpool/connpool.hpp`; the single `connpool` namespace;
    strict downward-only layering
    `core → resilience → policy → factories/observability → pools`.
  - 100% line-coverage gate via `run_tests.sh` (Clang source-based coverage →
    LCOV), GoogleTest suite, clang-tidy lint gate + clang-format report via
    `lint.sh`, a runnable `examples/demo`, and a `Dockerfile` pinning the CI
    Clang toolchain for contributors without a local one.
