# connpool (Swift)

The Swift member of [poolyglot](https://github.com/Jeffeek/poolyglot): one
connection-pool model implemented per language, kept API-parallel. Field names,
event names, defaults, and `CloseReason`/`BreakerState`/`IdleStrategy` wire
values are identical to the Python, C#, Java, Go, TypeScript and Rust
implementations — switching languages is a syntax change, not a model change.

It pools _anything_ a small user-supplied `ConnectionFactory` can `create`,
`validate`, `reset` and `close` — DB drivers, HTTP clients, SSH sessions, raw
sockets. The pool knows nothing about your connection except what the factory
tells it.

- **Dependency-free** — standard library + `Foundation` only (no SwiftPM
  dependencies).
- `ConnectionPool<T>` (blocking, `NSCondition`) and `AsyncConnectionPool<F>`
  (async/await, cooperative cancellation) are **parallel implementations** of
  the same model.
- Swift 6, SwiftPM. Targets macOS 13+/iOS 16+/tvOS 16+/watchOS 9+ and Linux.

## Install

Add the package to your `Package.swift` (SwiftPM resolves it from the git tag
`v<version>`):

```swift
.package(url: "https://github.com/Jeffeek/poolyglot", from: "1.0.17"),
```

…and depend on the `ConnPool` product:

```swift
.target(name: "YourApp", dependencies: [.product(name: "ConnPool", package: "poolyglot")]),
```

## Project layout

```text
Sources/ConnPool/
  Core/          errors, clocks, connection bookkeeping, timeout math
  Resilience/    circuit breaker, retry/backoff
  Policy/        PoolConfig + the pure retirement rules (Lifecycle)
  Factories/     ConnectionFactory / AsyncConnectionFactory: the seam you implement
  Observability/ PoolListener + PoolStats
  Pools/         ConnectionPool, AsyncConnectionPool, registries, async primitives
  Rng.swift      a tiny SplitMix64 jitter source (no dependency)
```

The module `ConnPool` is itself the public-API facade — every public type lives
in it. Layers depend only downward:
`Core → Resilience → Policy → Factories/Observability → Pools`.

## What you get

| Concern        | Knob                                                                                     |
| -------------- | ---------------------------------------------------------------------------------------- |
| Sizing         | `minSize`, `maxSize` (hard cap via slot reservation)                                     |
| Timeouts       | `acquireTimeout`, `createTimeout` (async), per-call `Timeout`                            |
| Rotation       | `maxLifetime` (+ `lifetimeJitter`), `maxUses`, `maxIdleTime`, `idleStrategy` (LIFO/FIFO) |
| Health         | validate-on-checkout (`validateAfterIdle`), background `validateIdle`                    |
| Resilience     | `RetryPolicy` (backoff + jitter), `CircuitBreaker` (one failure per logical creation)    |
| Backpressure   | `maxWaiters`                                                                             |
| Observability  | `PoolListener` hooks + `PoolStats` (avg/p50/p95/p99 acquire-wait & create-latency)       |
| Shutdown       | graceful `close(timeout)`                                                                |
| Leak detection | `leakDetectionTimeout` (warn-only)                                                       |
| Pool-per-key   | `PoolRegistry` / `AsyncPoolRegistry`                                                     |

## Writing a factory

Blocking:

```swift
import ConnPool

final class MyConn { /* a socket, DB handle, … */ }

struct MyFactory: ConnectionFactory {
    func create() throws -> MyConn { MyConn() }
    func validate(_ c: MyConn) -> Bool { true }       // optional
    func reset(_ c: MyConn) throws {}                 // optional
    func close(_ c: MyConn) throws {}                 // optional
}

let pool = try ConnectionPool(factory: MyFactory(), config: PoolConfig(maxSize: 8))
let conn = try pool.acquire()
defer { try? pool.release(conn) }
// … use conn …
```

Async:

```swift
struct MyAsyncFactory: AsyncConnectionFactory {
    func create() async throws -> MyConn { MyConn() }
}

let pool = try AsyncConnectionPool(factory: MyAsyncFactory(), config: PoolConfig(maxSize: 8))
let conn = try await pool.acquire()
defer { Task { try? await pool.release(conn) } }
```

Or build one from closures with `FnFactory` / `AsyncFnFactory`.

## Configuration (`PoolConfig`)

Defaults are identical across every poolyglot language:

| Field                  | Default               | Meaning                                                           |
| ---------------------- | --------------------- | ----------------------------------------------------------------- |
| `minSize`              | `0`                   | Warm connections kept by `open()`                                 |
| `maxSize`              | `10`                  | Hard cap (must be ≥ 1)                                            |
| `acquireTimeout`       | `30`                  | Default wait in `acquire()` (`nil` = forever)                     |
| `createTimeout`        | `10`                  | Async only; enforced by racing a timer                            |
| `maxWaiters`           | `nil`                 | Backpressure cap (`nil` = unlimited, `0` = never wait when full)  |
| `maxLifetime`          | `1800`                | Retire after age (seconds)                                        |
| `lifetimeJitter`       | `0.1`                 | Fraction shaved off each lifetime                                 |
| `maxIdleTime`          | `600`                 | Evict idle beyond this (down to `minSize`)                        |
| `maxUses`              | `nil`                 | Retire after N checkouts                                          |
| `idleStrategy`         | `.lifo`               | LIFO (hot) or FIFO (rotate)                                       |
| `validateAfterIdle`    | `30`                  | Validate on checkout if idle ≥ this (`0` = always, `nil` = never) |
| `maintenanceInterval`  | `30`                  | Background sweep period (`nil` = off)                             |
| `leakDetectionTimeout` | `nil`                 | Warn when held longer than this (needs `open()`)                  |
| `validateIdle`         | `false`               | Validate idle connections during the sweep                        |
| `retry`                | 3 / 0.1 / 5 / 2 / 0.5 | `RetryPolicy` (attempts / base / max / multiplier / jitter)       |
| `breaker`              | on (5 / 30 / 1 / 1)   | `BreakerConfig`, or `nil` to disable                              |

## Build, test, run the example

```bash
swift build                       # the library
swift test                        # run the swift-testing suites
./run_tests.sh                    # tests under coverage (gate: 100% line)
./run_tests.sh -m                 # ...also list uncovered lines
swift run ConnPoolExample         # runnable blocking + async demo
./lint.sh                         # SwiftLint gate + swift-format report
./lint.sh -f                      # ...auto-fix
```

### No local Swift toolchain? Use Docker

CI runs on the Linux Swift toolchain, and so does the `swift:6.4.3-slim` image
(pinned by digest; Dependabot bumps it). If
you cannot build locally (e.g. the Windows Swift 6.x toolchain crashes
`swift build` with a VCTools layout assertion), a `Dockerfile` here gives you
the exact toolchain CI uses — so `swift build` / `swift test` / `./run_tests.sh`
and the 100% coverage gate are reproducible off-CI. It is a dev/CI convenience
only; the library has zero runtime dependencies and is not shipped as a
container.

```bash
docker build -t connpool-swift .
docker run --rm -v "$PWD":/pkg -w /pkg connpool-swift swift test
docker run --rm -v "$PWD":/pkg -w /pkg connpool-swift bash run_tests.sh -m   # coverage gate
docker run --rm -v "$PWD":/pkg -w /pkg connpool-swift swift run ConnPoolExample
```

On Git Bash / MSYS prefix with `MSYS_NO_PATHCONV=1` so the `-v`/`-w` paths are
not rewritten.

```

## Fuzzing

`fuzz/` is a seeded-PRNG op-sequence fuzzer for `AsyncConnectionPool` (`swift run ConnPoolFuzz`),
the Swift analog of the Go/Rust fuzz targets — see `fuzz/README.md`. It's a separate executable
target excluded from `swift test` and the coverage gate, and runs weekly in CI
(`.github/workflows/fuzz-swift.yml`).

## Idiom mapping from Python / Rust

- `camelCase` members, `PascalCase` types.
- Optional seconds/counts are `Double?` / `Int?` (`nil` = no limit).
- Errors are one `PoolError` enum with associated values (cases mirror the sibling taxonomy); the
  factory create cause is available via `PoolError.sourceError`.
- Enums are `enum: String` whose raw value **is** the snake_case wire string; `.value` returns it
  (the sibling languages' `as_str()`/`value()`).
- Configs (`PoolConfig`, `RetryPolicy`, `BreakerConfig`) are value types validated by `validate()`;
  copy a value, mutate, hand it to the pool (which re-validates).
- Blocking cancellation is the explicit `Timeout` enum; async cancellation is cooperative `Task`
  cancellation, with `defer`-based slot/borrow cleanup so a cancelled `acquire` never leaks a slot
  (the analog of the Rust port's drop guards).

## Limits / extension points

- **`T` is tracked by reference identity** (`AnyObject`) — the Swift analog of Go's `comparable`
  / Rust's `Clone + Eq + Hash`. Pool a class; value types must be boxed.
- The circuit breaker guards *creation*, not every request.
- Leak detection is **warn-only** (it reports via `onConnectionLeak`; it never reclaims).
- Pool size is fixed at construction — use a `PoolRegistry` for per-key pools rather than resizing.
- Listener hooks are **non-throwing** (Swift has no recoverable traps); a hook must not crash.
- The blocking pool uses `NSCondition` from `Foundation` (present on every Swift platform) — still
  zero *package* dependencies.
- The 100% coverage gate measures LCOV **lines** (not region/branch), matching the Rust/C#
  calibration: async state-machine codegen leaves region artifacts that aren't real untested paths.

## License

MIT (see the repository root).
```
