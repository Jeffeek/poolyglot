# connpool (C++)

[![connpool](https://raw.githubusercontent.com/Jeffeek/poolyglot/main/docs/assets/package_icon.png)](https://github.com/Jeffeek/poolyglot#readme)

**Connection pooling for C++20 — blocking & coroutine-based async, zero runtime
dependencies.**

The C++ member of [**poolyglot**](https://github.com/Jeffeek/poolyglot#readme) ·
_Pool once. Speak everywhere._

[![cpp CI](https://github.com/Jeffeek/poolyglot/actions/workflows/cpp.yml/badge.svg)](https://github.com/Jeffeek/poolyglot/actions/workflows/cpp.yml)
[![CMake (git tag)](https://img.shields.io/badge/cmake-FetchContent%20%2F%20add__subdirectory-blue?logo=cmake)](#install)
[![coverage](https://img.shields.io/codecov/c/github/Jeffeek/poolyglot?flag=cpp&logo=codecov&label=coverage)](https://app.codecov.io/gh/Jeffeek/poolyglot?flags%5B0%5D=cpp)
[![C++20](https://img.shields.io/badge/C%2B%2B-20-blue?logo=cplusplus)](#install)
[![license](https://img.shields.io/badge/license-MIT-blue)](https://github.com/Jeffeek/poolyglot/blob/main/LICENSE)

---

A generic connection pool for C++20. The blocking `ConnectionPool<T>` and the
coroutine-based `AsyncConnectionPool<T>` are **standard-library only (zero
runtime dependencies)** — the async pool is built on a small hand-rolled
coroutine kit (`Task<T>`/`sync_wait`), not a bundled runtime. It pools
_anything_: DB drivers, HTTP clients, SSH sessions, sockets… because the pool
knows nothing about connections except what a small `ConnectionFactory<T>` tells
it. `T` is tracked by **value identity** (copyable, equality-comparable,
`std::hash`-able) — e.g. `std::shared_ptr<Conn>` — the C++ analog of Rust's
`Clone + Eq + Hash` / Go's `comparable`.

```cpp
#include "connpool/connpool.hpp"
#include <memory>

using namespace connpool;

struct FakeDb { int id; };
using Handle = std::shared_ptr<FakeDb>;

class SyncFactory : public ConnectionFactory<Handle> {
public:
    Handle create() override { return std::make_shared<FakeDb>(FakeDb{next_++}); }
private:
    int next_ = 1;
};

PoolConfig cfg;
cfg.max_size = 4;
cfg.min_size = 1;
ConnectionPool<Handle> pool(std::make_shared<SyncFactory>(), cfg);
pool.open();                              // optional: warm-up + background sweeper thread

Handle conn = pool.acquire();             // acquire -> use -> release
// ... use conn ...
pool.release(conn);
pool.close();
```

This is the C++ member of
[**poolyglot**](https://github.com/Jeffeek/poolyglot#readme): one pooling model,
implemented per language, kept API-parallel. Field names, event names, defaults,
and `CloseReason`/`BreakerState`/`IdleStrategy` wire values are identical to the
Python, C#, Java, Go, TypeScript, Rust and Swift implementations — switching
languages is a syntax change, not a model change.

## Install

There is no package registry for this port — it's a header-plus-source CMake
library, consumed by git tag like the Swift and Go ports. Pull it with
`FetchContent`:

```cmake
include(FetchContent)
FetchContent_Declare(connpool
    GIT_REPOSITORY https://github.com/Jeffeek/poolyglot.git
    GIT_TAG        v1.0.17
    SOURCE_SUBDIR  cpp)
FetchContent_MakeAvailable(connpool)

target_link_libraries(your_app PRIVATE connpool::connpool)
```

...or vendor the repo and `add_subdirectory(path/to/poolyglot/cpp)` directly.
Either way you get the `connpool::connpool` target
(`#include "connpool/connpool.hpp"`).

Requires **C++20** (concepts, coroutines) and a **Clang** toolchain (CI's
reference compiler; GCC with full coroutine support should also work but isn't
the gated target). Zero runtime dependencies — the library links only against
the standard library and `Threads::Threads` (for `std::thread`/`std::mutex`,
used by the blocking pool's background sweeper).

### No local C++20/Clang toolchain? Use Docker

`cpp/Dockerfile` pins the exact Clang image CI uses (`silkeh/clang:19`, by digest), with
`llvm-cov`, `llvm-profdata`, `clang-tidy` and `clang-format` included — so
`cmake`/`ctest`/`run_tests.sh` and the 100% coverage gate are reproducible
off-CI (e.g. on Windows). It's a dev/CI convenience only; the library ships no
container.

```bash
docker build -t connpool-cpp .
docker run --rm -v "$PWD":/pkg -w /pkg connpool-cpp bash run_tests.sh
```

On Git Bash / MSYS prefix with `MSYS_NO_PATHCONV=1` so the `-v`/`-w` paths are
not rewritten.

### Build + test natively on Windows (no Docker)

Build and run the full test suite without a container using **scoop LLVM** +
**Visual Studio's** MSVC runtime. Scoop's `clang++` uses the MSVC ABI, so it
links against the VS CRT (`msvcrtd.lib` …) — those libs are on the linker path
only after `vcvars64.bat` runs. The simplest way to get that environment is to
open **"x64 Native Tools Command Prompt for VS"** from the Start menu (it calls
`vcvars64.bat` for you), then:

```bat
set PATH=%USERPROFILE%\scoop\apps\llvm\current\bin;%PATH%
cmake -S . -B build -G Ninja -DCMAKE_CXX_COMPILER=clang++ -DCONNPOOL_BUILD_TESTS=ON
cmake --build build -j
build\connpool_tests.exe
```

Prereqs: `scoop install llvm cmake ninja` and any VS 2022/18 edition (for the
MSVC CRT + Windows SDK). `clang-tidy`/`clang-format` (via `lint.sh`) also work
from that shell.

**The 100% coverage gate (`run_tests.sh`) still wants Docker/CI** — it needs the
bash `llvm-profdata`/`llvm-cov` pipeline _and_ **Clang 19** specifically
(llvm-cov's line mapping, and the gate's calibrated `// coverage-ignore`
discounts, shift across Clang versions; a newer local Clang may report phantom
uncovered lines). Iterate natively; let the pinned container or CI own the gate.

## Project layout

```text
include/connpool/
  core/            clock.hpp, connection.hpp (PooledConnection/CloseReason), errors.hpp, rng.hpp, timeouts.hpp (Timeout)
  resilience/      breaker.hpp (CircuitBreaker + BreakerState/BreakerConfig), retry.hpp (RetryPolicy)
  policy/          config.hpp (PoolConfig/IdleStrategy), lifecycle.hpp (pure "when must a connection retire?" rules)
  factories/       factory.hpp, async_factory.hpp  <- what YOU implement
  observability/   events.hpp (PoolListener), stats.hpp (PoolStats)
  pools/           sync_pool.hpp, async_pool.hpp, async_primitives.hpp (Task/Executor/AsyncCondition), registry.hpp, async_registry.hpp
  connpool.hpp     the umbrella public-API facade (CONNPOOL_VERSION)
src/                 the handful of non-template .cpp pieces (e.g. errors.cpp)
tests/               *_test.cpp (GoogleTest, fetched at configure time; 100% line gate via llvm-cov)
examples/            demo.cpp — client code, NOT part of the library target
```

Dependency direction is strictly downward (a layer only uses layers listed above
it): `core → resilience → policy → factories/observability → pools`. The library
is mostly header-only (every pool/factory/config type is a template on `T`);
`#include "connpool/connpool.hpp"` pulls in the whole public API via that one
umbrella header.

## What you get

| Concern         | How it works                                                                                                                                                                                                                    |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Sizing          | `min_size` kept warm, `max_size` is a _hard_ cap (slot reserved before create)                                                                                                                                                  |
| Timeouts        | `acquire_timeout` (per-call override via `Timeout`), `create_timeout` (async), retries never sleep past the deadline                                                                                                            |
| Rotation        | `max_lifetime` (with jitter), `max_uses`, `max_idle_time`, LIFO/FIFO reuse                                                                                                                                                      |
| Health          | validate on checkout if idle ≥ `validate_after_idle`; `reset()` on release; after an error: fatal → discard, otherwise re-validate; optional `validate_idle` pings idle connections in the background sweep and reaps dead ones |
| Retries         | exponential backoff + jitter, configurable retry filter                                                                                                                                                                         |
| Circuit breaker | closed → open → half-open, probe limits, state-change events; open = fail fast. Counts **one failure per logical creation** (a whole retry sequence), not per attempt                                                           |
| Backpressure    | `max_waiters` caps the blocked-caller queue; excess callers get `PoolExhaustedError`                                                                                                                                            |
| Leak detection  | `leak_detection_timeout` warns (via `PoolListener::on_connection_leak`) when a borrowed connection is held too long; warn-only, never force-reclaimed                                                                           |
| Observability   | `PoolListener<T>` hooks + `pool.stats()` snapshot (counters, **avg + p50/p95/p99** for both acquire-wait and create-latency over a recent window)                                                                               |
| Shutdown        | idempotent `close()`, wakes blocked callers, in-use connections close on release; `close(timeout)` drains gracefully                                                                                                            |
| Cancellation    | async cancellation (destroy the `Task`) never leaks a slot                                                                                                                                                                      |
| Many backends   | `PoolRegistry<K, T>` / `AsyncPoolRegistry<K, T>` = one lazily-created pool per key (host, tenant, DB)                                                                                                                           |
| Async runtime   | a tiny hand-rolled `Task<T>`/`Executor`/`AsyncCondition`/`sync_wait` coroutine kit — no bundled scheduler                                                                                                                       |

## Writing a factory

Implement `ConnectionFactory<T>` (or build one from closures with
`FnFactory<T>`):

```cpp
#include "connpool/connpool.hpp"
using namespace connpool;

class MyFactory : public ConnectionFactory<std::shared_ptr<MyConn>> {
public:
    std::shared_ptr<MyConn> create() override {
        return std::make_shared<MyConn>(dial());        // enforce your own connect timeout
    }
    bool validate(const std::shared_ptr<MyConn>& c) override {
        return c->ping();                                // cheap liveness check
    }
    void reset(const std::shared_ptr<MyConn>& c) override {
        c->rollback();                                    // scrub session state on release
    }
    void close(const std::shared_ptr<MyConn>& c) override {
        c->disconnect();                                  // default: no-op
    }
    bool is_fatal_error(const std::exception& err) override {
        return std::string(err.what()).find("connection reset") != std::string::npos;
    }
};
```

Or build one inline from closures:

```cpp
auto factory = std::make_shared<FnFactory<Handle>>(
    [] { return std::make_shared<FakeDb>(FakeDb{next_id()}); });
factory->with_validate([](const Handle& c) { return c->ping(); });
```

Async: implement `AsyncConnectionFactory<T>`, whose methods return `Task<...>`
and use `co_return`/`co_await`, or build one from closures with
`AsyncFnFactory<T>`:

```cpp
class MyAsyncFactory : public AsyncConnectionFactory<Handle> {
public:
    Task<Handle> create() override {
        co_return std::make_shared<FakeDb>(FakeDb{next_++});
    }
private:
    int next_ = 1;
};
```

`T` must be copyable and `std::hash`-able (and equality-comparable) because the
pool tracks borrow state by connection value in an `std::unordered_map<T, ...>`
— use a cheap handle such as `std::shared_ptr<Conn>` or an id, never a value
type whose copies compare unequal.

## Configuration (`PoolConfig`)

`PoolConfig` is a plain struct with in-class defaults — build one, set the
fields you need, and either call `.validate()` yourself or just hand it to the
pool constructor (which validates and throws `PoolConfigError` on the first
violation). Optional seconds/counts are `std::optional<double>` /
`std::optional<std::size_t>` / etc.; `std::nullopt` means "no limit".

| Field                              | Default                           | Meaning                                                                                                                                  |
| ---------------------------------- | --------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `min_size` / `max_size`            | 0 / 10                            | warm connections / hard cap                                                                                                              |
| `acquire_timeout`                  | 30.0                              | seconds to wait (`std::nullopt` = forever, `0` = don't wait)                                                                             |
| `max_waiters`                      | `std::nullopt`                    | backpressure: cap callers blocked in `acquire()` (excess → `PoolExhaustedError`; `std::nullopt` = unlimited, `0` = never wait when full) |
| `create_timeout`                   | 10.0                              | async only; sync factories enforce their own                                                                                             |
| `max_lifetime` / `lifetime_jitter` | 1800.0 / 0.1                      | retire after age, shaved by up to 10%                                                                                                    |
| `max_idle_time`                    | 600.0                             | evict idle connections (never below `min_size`)                                                                                          |
| `max_uses`                         | `std::nullopt`                    | retire after N checkouts                                                                                                                 |
| `idle_strategy`                    | `IdleStrategy::Lifo`              | `Fifo` spreads load evenly                                                                                                               |
| `validate_after_idle`              | 30.0                              | validate on checkout if idle this long (`0` = always, `std::nullopt` = never)                                                            |
| `maintenance_interval`             | 30.0                              | background sweep period (`std::nullopt` = off)                                                                                           |
| `leak_detection_timeout`           | `std::nullopt`                    | warn when a borrowed connection is held longer than this (needs `open()`; checked once per sweep; `std::nullopt` = off)                  |
| `validate_idle`                    | `false`                           | also validate idle connections during the background sweep and reap dead ones (needs `open()`; adds I/O)                                 |
| `retry`                            | 3 attempts, 0.1s base, ×2, 5s cap | `RetryPolicy` (`RetryPolicy::no_retry()` disables)                                                                                       |
| `breaker`                          | 5 failures / 30s recovery         | `std::optional<BreakerConfig>` (`std::nullopt` disables); `failure_threshold` counts failed _creations_, not retry attempts              |

## Build, test, run examples

```bash
cmake -S . -B build -DCONNPOOL_BUILD_TESTS=ON   # configure (GoogleTest fetched at configure time)
cmake --build build                              # build the library + tests
./build/connpool_tests                           # run the suite directly (or `ctest`)
./run_tests.sh                                   # tests under llvm-cov coverage (gate: 100% lines)
./run_tests.sh -m                                 # ...also list uncovered lines
cmake -S . -B build-ex -DCONNPOOL_BUILD_EXAMPLES=ON && cmake --build build-ex
./build-ex/connpool_demo                          # runnable blocking + async demo
./lint.sh                                         # clang-tidy gate + clang-format report
./lint.sh -f                                      # ...auto-fix (clang-format -i + clang-tidy --fix)
```

Needs a Clang toolchain with `llvm-profdata`/`llvm-cov` for coverage and
`clang-tidy`/`clang-format` for linting. No local toolchain? Run the same
commands inside the pinned container:

```bash
docker build -t connpool-cpp . && docker run --rm -v "$PWD":/pkg -w /pkg connpool-cpp bash run_tests.sh
```

## Idiom mapping from Python/Rust

- Errors are an exception hierarchy rooted at `PoolError` (a
  `std::runtime_error`), the C++ analog of Python's `except PoolTimeoutError` /
  Rust's matching on a `PoolError` enum variant —
  `catch (const PoolTimeoutError&)`.
- Optional seconds/counts are `std::optional<double>` /
  `std::optional<std::size_t>` (Rust's `Option<f64>`/`Option<usize>`, Python's
  `Optional[float]`).
- Connections are tracked by value identity, so `T` must be copyable,
  equality-comparable, and `std::hash`-able — use `std::shared_ptr<Conn>` or an
  id, the direct analog of Rust's `Clone + Eq + Hash` / Go's `comparable`.
- No RAII guard type for the caller — borrowing is explicit
  `acquire()`/`release()`, mirroring Rust's current state (not C#'s
  `using lease = pool.Connection()`).
- Async cancellation is **"destroy the `Task`"**, not a token: destroying an
  in-flight `acquire()`/`release()` `Task` runs coroutine-frame-local RAII
  guards (`SlotGuard`, `BorrowGuard`, `WaiterGuard`) at the current suspend
  point — the direct analog of Rust dropping a future, and of the TypeScript
  port's `AbortSignal`-free cleanup.
- There is **no bundled async runtime**: `Task<T>`/`Executor`/`AsyncCondition`
  in `async_primitives.hpp` are a small hand-rolled, single-threaded coroutine
  kit purpose-built for the pool (no work-stealing, no I/O reactor) — the C++
  analog of Rust needing the `tokio` feature, except here it ships inside the
  zero-dependency library itself rather than behind a feature flag.
  `sync_wait(task)` is the only driver exposed; there is no background executor
  thread.
- Enums pair with a free `*_value()` function returning the snake_case wire
  string (`close_reason_value()`, `breaker_state_value()`,
  `idle_strategy_value()`) — the C++ analog of Rust's `as_str()` / Swift's
  `.value` / Go's `.Value()`.
- Wire values stay identical across languages: `close_reason_value()`,
  `breaker_state_value()`, `idle_strategy_value()`, and
  `PoolStats::to_dictionary()` keys are snake_case and match Python, C#, Java,
  Go, TypeScript, Rust and Swift exactly.

## Limits / extension points

- **The async pool ships no background maintenance task and no bundled
  runtime.** `run_maintenance()` is manual — call it from your own scheduler (a
  timer, a cron-style loop, or just before/after a batch of work). This is the
  direct cost of staying zero-dependency: there is no
  `tokio`/`asyncio`/event-loop to hang a periodic task off, so async code is
  driven either by `sync_wait(task)` (runs one `Task` to completion on a fresh
  `Executor`) or by the caller's own executor loop. The **blocking** pool _does_
  run a real background `std::thread` sweeper once `open()`ed — only the async
  pool has this limit, because spinning up a dedicated thread just to drive
  coroutines would defeat the point of a cooperative single-threaded design.
- The breaker guards connection _creation_. To also trip on request failures,
  wrap calls with `CircuitBreaker::call()`.
- The breaker counts consecutive failed creations (one per logical acquire,
  retries included). A real backend failure or a `create_timeout` firing both
  count; an acquire-timeout (caller impatience) or cancellation mid-create does
  not.
- Leak detection is **warn-only** by design and only runs while the pool is
  `open()`ed (the maintenance sweep drives it), so registry pools need an
  explicit `open()`, and a warning can lag by up to one `maintenance_interval`.
- **Not fork-safe / not process-shared.** `max_size` is per-process; create a
  fresh pool per process.
- Pool size is fixed at construction; there is no runtime resize. Use a new
  pool, or a `PoolRegistry<K, T>` keyed by profile.
- Wake-up order of blocked callers is not strictly FIFO (the condition
  broadcasts/notifies on every change).
- A blocking `create()` can't be interrupted by the pool; give your client a
  connect timeout. For the async pool, `create_timeout` races the create against
  a timer and only fires while the create is genuinely blocked (nothing else
  runnable on the executor).
- Listener hooks are synchronous and run outside the pool lock; push heavy work
  to a queue.
- A factory's `create()` must return a **distinct** object each call (`T` is
  pooled by value identity); returning a shared/already-managed connection is
  rejected with `ConnectionCreateError`.
- `T` is constrained to copyable + equality-comparable + `std::hash`-able
  because the pool tracks borrow state by connection value in an
  `std::unordered_map`.
- Acquire-wait / create-latency percentiles are estimated over the last 1024
  samples (bounded memory), not the full history.
- With `validate_idle` on, idle connections being pinged by the background sweep
  are briefly reserved and count as in-use (not idle) in `stats()` for the
  duration of that check.
- Coverage gate is **100% lines** (the LCOV metric Codecov reports, via
  `llvm-cov`), enforced by `run_tests.sh`. LLVM _region/branch_ coverage is
  intentionally not gated: coroutine state-machine codegen leaves a few
  region/line-attribution artifacts that aren't real untested paths (documented
  inline with `// coverage-ignore` comments, matching the Rust/Swift
  calibration).

## When to use (and when not to)

**Use a connection pool when:**

- Creating connections is expensive (≥10ms network handshake, TLS negotiation,
  auth)
- You make many requests over a connection's lifetime (reuse justifies overhead)
- Backends impose connection limits (DB `max_connections`, API rate limits)
- You need connection health checks or automatic retries

**Don't pool when:**

- Connection creation is cheap (<1ms). Example: in-memory SQLite, local Unix
  domain sockets
- Connections are single-use. Example: SMTP without keep-alive, one-shot
  subprocess pipes
- You have ≤1 concurrent thread/coroutine (no contention, just create-and-close)
- Short-lived serverless functions — pool setup cost > function lifetime; use
  the runtime's persistent connection cache instead

**Common anti-patterns:**

| Anti-pattern                                       | Why it's wrong                                                                            | Fix                                                           |
| -------------------------------------------------- | ----------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| **One global pool for all backends**               | Cross-backend contention: slow DB queries block HTTP API calls                            | Use `PoolRegistry<K, T>` keyed by backend type/host           |
| **Pool in a serverless function**                  | Pool setup (`min_size` warm connections) > function cold-start time                       | Use a managed pooler, or skip pooling                         |
| **Undersized `max_size`**                          | High concurrency but `max_size = 4` → many callers always wait                            | Set `max_size` ≥ peak concurrency                             |
| **No `acquire_timeout`**                           | Infinite wait (default 30s is finite, but `std::nullopt` = forever) masks backend outages | Set a finite timeout (5-30s) and fail fast                    |
| **Pooling stateful connections without `reset()`** | Transaction/session state bleeds between requests                                         | Implement `factory.reset()` (rollback, clear session vars)    |
| **Running `run_maintenance()` never (async pool)** | Leaked/idle/expired connections never get swept, leak detection never fires               | Call `run_maintenance()` periodically from your own scheduler |

## PoolRegistry patterns

### Pattern 1: Per-host TCP keep-alive

```cpp
#include "connpool/connpool.hpp"
using namespace connpool;

PoolRegistry<std::string, Handle> hosts(
    [](const std::string& host) {
        return std::make_shared<TcpFactory>(host);          // your ConnectionFactory<Handle>
    },
    []() { PoolConfig c; c.max_size = 8; c.validate_after_idle = 5.0; return c; }(),
    [](const std::string& host) { return "host-" + host; });

ConnectionPool<Handle> pool = hosts.pool("api.example.com");
Handle conn = pool.acquire();
// ... use conn ...
pool.release(conn);
```

One slow host never starves requests to fast hosts, because each key gets its
own `max_size`.

### Pattern 2: Multi-tenant isolation

```cpp
PoolRegistry<std::string, Handle> tenants(
    [](const std::string& tenant_id) {
        return std::make_shared<DbFactory>(tenant_id);
    },
    []() {
        PoolConfig c;
        c.max_size = 10;
        c.max_waiters = 20;
        return c;
    }(),
    [](const std::string& tenant_id) { return "tenant-" + tenant_id; });

tenants.with_connection(request.tenant_id, Timeout::unset(), [](const Handle& conn) {
    // ... execute queries ...
});
```

Give higher tiers a bigger `PoolConfig.max_size`/`max_waiters` by building the
registry per-tier, or by looking the tier up inside `factory_for`.

### Pattern 3: Regional failover with a breaker

```cpp
PoolConfig cfg;
cfg.max_size = 20;
cfg.breaker = BreakerConfig{.failure_threshold = 5};

PoolRegistry<std::string, Handle> primary(
    [](const std::string& region) { return std::make_shared<DbFactory>(region); },
    cfg,
    [](const std::string& region) { return "region-" + region; });

ConnectionPool<Handle> pool;
try {
    pool = primary.pool("us-east-1");
    Handle conn = pool.acquire();
    // ... use conn ...
    pool.release(conn);
} catch (const CircuitOpenError&) {
    // Primary's breaker is open; fail over.
    ConnectionPool<Handle> fallback = primary.pool("us-west-2");
    Handle conn = fallback.acquire();
    // ...
    fallback.release(conn);
}
```

Override `PoolListener<Handle>::on_breaker_state_change` (via `with_listeners`)
to alert when the primary region's breaker opens.

## Considered, not implemented

- An RAII guard type that releases on scope exit (like C#'s
  `using lease = pool.Connection()`) — skipped for now; `acquire()`/`release()`
  stays explicit, matching Rust's current state. An exception escaping mid-use
  still leaves the connection checked out until the caller calls
  `release()`/`discard()` (typically from a `try`/`catch`), the same tradeoff
  the other guard-less ports accept.
- Runtime pool resize — same rationale as the other languages: a
  `PoolRegistry<K, T>` keyed by profile covers the common case without adding
  mutable shared config.
- A bundled async runtime / background executor thread for `AsyncConnectionPool`
  — see "Limits / extension points" above; this is the deliberate
  zero-dependency tradeoff.

## Fuzzing

A Clang libFuzzer harness lives in [`fuzz/`](fuzz/), exercising the async pool's
cancellation path (destroying an in-flight `Task` mid-suspend) with adversarial
byte-driven op sequences. It is a standalone project, excluded from the main
build/coverage gate; see `fuzz/README.md` for local run instructions. CI runs it
weekly via `.github/workflows/fuzz-cpp.yml`.

## License

MIT — see [LICENSE](https://github.com/Jeffeek/poolyglot/blob/main/LICENSE).
