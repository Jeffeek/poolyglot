// Fuzz target for the divergent async primitives: the AsyncCondition waiter coordination
// (`include/connpool/pools/async_primitives.hpp`) and the Drop-guard-style cancellation path
// (`SlotGuard`/`BorrowGuard`/`WaiterGuard` in `include/connpool/pools/async_pool.hpp`) that
// stands in for a cancellation token in this port's "cancel = destroy the Task" model. Driven
// through the public `AsyncConnectionPool<T>` surface, including destroying an in-flight
// acquire `Task` mid-suspend on a tiny pool so waiters queue and the create/borrow cancellation
// windows get exercised with adversarial byte-driven op sequences (the same technique the
// library's own tests use, e.g. `CancelledCreateFreesSlot` / `CancelledWaiterDoesNotLeakWaiterSlot`
// in tests/async_pool_test.cpp).
//
// This is a byte-for-byte structural port of rust/fuzz/fuzz_targets/async_pool_cancel.rs: same
// op%4 dispatch, same tiny pool shape (max_size=2, acquire_timeout=0.2), same 32-op cap, same
// final idle+in_use==size invariant. The only divergence is how "drop the future mid-flight" is
// expressed: Rust drops a `Future`; here we destroy a suspended `Task<T>` (see cancel_midflight
// below) — the two drop-guard-firing mechanisms this port's README documents as equivalent.
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "connpool/pools/async_pool.hpp"

using namespace connpool;

namespace {

struct Conn {
    std::uint64_t id = 0;
    bool operator==(const Conn& o) const { return id == o.id; }
};

}  // namespace

template <>
struct std::hash<Conn> {
    std::size_t operator()(const Conn& c) const noexcept {
        return std::hash<std::uint64_t>{}(c.id);
    }
};

namespace {

// A minimal AsyncConnectionFactory, inline like the Rust target's own `Factory` — not the test
// harness's AsyncTestFactory, to keep the fuzz target dependency-light (no tests/ include path).
class Factory : public AsyncConnectionFactory<Conn> {
public:
    Task<Conn> create() override { co_return Conn{next_++}; }
    Task<void> close(const Conn&) override { co_return; }

private:
    std::uint64_t next_ = 0;
};

// Starts `task` on a fresh Executor and pumps it until it either completes or genuinely parks
// (no more ready work, deadlocked). Mirrors CancelledWaiterDoesNotLeakWaiterSlot /
// CancelledCreateFreesSlot: run_until returns false when parked rather than finished.
template <class T>
void pump_until_parked_or_done(Task<T>& task) {
    Executor exec;
    Executor* prev = current_executor();
    current_executor() = &exec;
    exec.schedule(task.handle());
    exec.run_until([&] { return task.handle().done(); });
    current_executor() = prev;
}

Task<void> run(const std::uint8_t* data, std::size_t size) {
    PoolConfig cfg;
    cfg.max_size = 2;
    cfg.min_size = 0;
    cfg.maintenance_interval = std::nullopt;
    cfg.acquire_timeout = 0.2;

    auto pool = std::make_shared<AsyncConnectionPool<Conn>>(std::make_shared<Factory>(), cfg);
    co_await pool->open();

    std::vector<Conn> held;

    // Bound the op count so one input can't run forever under libFuzzer's watchdog.
    std::size_t n = size < 32 ? size : 32;
    for (std::size_t i = 0; i < n; ++i) {
        std::uint8_t op = data[i];
        switch (op % 4) {
            case 0: {
                // Plain acquire, run to completion.
                Task<Conn> fut = pool->acquire(Timeout::unset());
                try {
                    held.push_back(co_await fut);
                } catch (...) {
                    // Timeout / exhausted — expected under a 2-slot pool.
                }
                break;
            }
            case 1: {
                // Release the oldest held connection, if any.
                if (!held.empty()) {
                    Conn c = held.front();
                    held.erase(held.begin());
                    try {
                        co_await pool->release(c);
                    } catch (...) {
                    }
                }
                break;
            }
            case 2: {
                // Acquire, then destroy the Task mid-flight (before it resumes) — exercises
                // SlotGuard/WaiterGuard unwinding a reserved slot / waiter count on
                // cancellation, the analog of Rust dropping `pool.acquire()` mid-poll.
                Task<Conn> fut = pool->acquire(Timeout::infinite());
                pump_until_parked_or_done(fut);
                if (fut.handle().done()) {
                    try {
                        held.push_back(fut.await_resume());
                    } catch (...) {
                    }
                }
                // else: still parked -> fut destroyed here on scope exit, guard runs
                // synchronously in the coroutine frame's destructors.
                break;
            }
            default: {
                // Release, but destroy that Task mid-flight too (disposal-under-cancellation
                // path) — exercises BorrowGuard / the release path's cancellation window.
                if (!held.empty()) {
                    Conn c = held.front();
                    held.erase(held.begin());
                    Task<void> fut = pool->release(c);
                    pump_until_parked_or_done(fut);
                    // else: still parked -> fut destroyed here on scope exit.
                }
                break;
            }
        }
    }

    // Drain whatever is still held, then assert the pool's invariant: every connection the pool
    // thinks it owns is accounted for (idle + in_use == size) — i.e. no reserved slot or
    // briefly-borrowed connection leaked from a Task destroyed mid-acquire/mid-release.
    for (const Conn& c : held) {
        try {
            co_await pool->release(c);
        } catch (...) {
        }
    }
    co_await pool->close(1.0);

    PoolStats stats = pool->stats();
    assert(stats.idle + stats.in_use == stats.size &&
           "invariant violated: idle + in_use != size");
    co_return;
}

}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    sync_wait(run(data, size));
    return 0;
}
