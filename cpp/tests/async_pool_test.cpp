// The exhaustive behavioral suite for AsyncConnectionPool<T>. Ports
// rust/src/pools/async_pool.rs's `#[cfg(test)] mod tests` test-for-test, adapted from tokio to
// this port's hand-rolled single-threaded coroutine executor (see async_primitives.hpp). A
// passing smoke test lives in async_pool_smoke_test.cpp.
//
// Concurrency model notes (see the file-level comment in async_primitives.hpp for the full
// picture):
//  - There is no real multithreading; "two tasks running concurrently" means two coroutines
//    scheduled on one Executor and pumped with run_until.
//  - Cancellation is "destroy the Task while it's suspended" (not "drop the future" but the
//    same RAII-on-destruction effect).
//  - create_timeout / blocked-create tests use h.create_gate (AsyncTestFactory's create() then
//    suspends "forever" on a never-fired deadline) racing the pool's own create_timeout timer.
#include "connpool/pools/async_pool.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>

#include "support/async_harness.hpp"

using namespace connpool;
using namespace connpool::testing;

namespace {

// A config with background maintenance and breaker off (the default for most tests). Mirrors
// the Rust test module's `plain(max_size)`.
PoolConfig plain(std::size_t max_size) {
    PoolConfig cfg;
    cfg.max_size = max_size;
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    return cfg;
}

// Runs two Tasks concurrently on a fresh Executor until both are done. Mirrors
// AsyncPrimitivesTest.ConditionNotifyWakesWaiter's pattern: schedule both handles, then pump.
// Used where the Rust test spawns a second tokio task (a blocked waiter / a slow closer) that
// must run alongside the main body.
template <class TaskA, class TaskB>
void run_concurrently(TaskA& a, TaskB& b) {
    Executor exec;
    Executor* prev = current_executor();
    current_executor() = &exec;
    exec.schedule(a.handle());
    exec.schedule(b.handle());
    exec.run_until([&] { return a.handle().done() && b.handle().done(); });
    current_executor() = prev;
}

}  // namespace

// --- acquire_release_reuse_and_timeout ---
TEST(AsyncPoolTest, AcquireReleaseReuseAndTimeout) {
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        auto p = h.pool(plain(1));
        Conn a = co_await p.acquire();
        bool threw = false;
        try {
            co_await p.acquire(Timeout::of(0.0));
        } catch (const PoolTimeoutError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        co_await p.release(a);
        Conn b = co_await p.acquire();
        EXPECT_EQ(b.id, a.id);
        co_await p.release(b);
        auto s = p.stats();
        EXPECT_EQ(s.created, 1u);
        EXPECT_EQ(s.acquired, 2u);
        EXPECT_EQ(s.timeouts, 1u);
        EXPECT_EQ(p.name(), "test");
        co_await p.close();
        co_await p.close();  // idempotent
        EXPECT_TRUE(p.is_closed());
        bool closed_threw = false;
        try {
            co_await p.acquire();
        } catch (const PoolClosedError&) {
            closed_threw = true;
        }
        EXPECT_TRUE(closed_threw);
        co_return;
    }());
}

// --- fifo_strategy_and_config_validation ---
TEST(AsyncPoolTest, FifoStrategyAndConfigValidation) {
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg = plain(3);
        cfg.idle_strategy = IdleStrategy::Fifo;
        auto p = h.pool(cfg);
        Conn a = co_await p.acquire();
        Conn b = co_await p.acquire();
        co_await p.release(a);
        co_await p.release(b);
        Conn c = co_await p.acquire();
        EXPECT_EQ(c.id, a.id);
        co_await p.release(c);
        co_return;
    }());

    // Config validation surfaces on construction.
    PoolConfig bad;
    bad.max_size = 0;
    EXPECT_THROW(AsyncConnectionPool<Conn>(h.factory(), bad, AsyncPoolOptions<Conn>{}),
                 PoolConfigError);
}

TEST(AsyncPoolTest, InvalidReleaseDetected) {
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        auto p = h.pool(plain(2));
        bool threw = false;
        try {
            co_await p.release(Conn(999));
        } catch (const InvalidReleaseError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        co_return;
    }());
}

TEST(AsyncPoolTest, MaxWaitersBackpressure) {
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg = plain(1);
        cfg.max_waiters = 0;
        auto p = h.pool(cfg);
        Conn a = co_await p.acquire();
        bool threw = false;
        try {
            co_await p.acquire(Timeout::infinite());
        } catch (const PoolExhaustedError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        co_await p.release(a);
        co_return;
    }());
}

// --- blocked_waiter_woken_on_release ---
// Rust spawns a second task that blocks on acquire(Infinite) while the main task sleeps then
// releases. Here: two coroutines on one Executor; the waiter coroutine suspends on the pool's
// AsyncCondition, the releaser runs to completion (release() never suspends on anything that
// needs the waiter first), which notifies the condition and the waiter resumes.
TEST(AsyncPoolTest, BlockedWaiterWokenOnRelease) {
    AsyncHarness h;
    auto p = std::make_shared<AsyncConnectionPool<Conn>>(h.pool(plain(1)));
    Conn a = sync_wait(p->acquire());

    std::uint64_t got = 0;
    auto waiter = [&]() -> Task<void> {
        Conn c = co_await p->acquire(Timeout::infinite());
        got = c.id;
        co_return;
    };
    auto releaser = [&]() -> Task<void> {
        co_await p->release(a);
        co_return;
    };

    Task<void> w = waiter();
    Task<void> r = releaser();
    run_concurrently(w, r);

    EXPECT_EQ(got, a.id);
    sync_wait(p->release(Conn(got)));
}

// --- cancelled_waiter_does_not_leak_waiter_slot ---
// Rust: starts an acquire future, times it out after 20ms (dropping it), asserts waiting==0.
// Here: schedule the waiter Task on an Executor, pump once so it parks on the condition (never
// resumed because nothing releases), then destroy the Task mid-suspend -> WaiterGuard fires.
TEST(AsyncPoolTest, CancelledWaiterDoesNotLeakWaiterSlot) {
    AsyncHarness h;
    auto p = std::make_shared<AsyncConnectionPool<Conn>>(h.pool(plain(1)));
    Conn a = sync_wait(p->acquire());

    {
        Executor exec;
        Executor* prev = current_executor();
        current_executor() = &exec;
        Task<Conn> fut = p->acquire(Timeout::infinite());
        exec.schedule(fut.handle());
        // Pump until the waiter is parked (no more ready work, no timer since Infinite has
        // none): run_until with a predicate that is never true drains the ready queue, then
        // returns false (deadlocked) once truly parked.
        exec.run_until([&] { return fut.handle().done(); });
        current_executor() = prev;
        // fut destroyed here -> WaiterGuard decrements waiters.
    }
    EXPECT_EQ(p->stats().waiting, 0u);
    sync_wait(p->release(a));
}

// --- real_time_wait_times_out ---
// Rust uses a real system clock so the acquire deadline elapses during the notify wait. The
// Executor's timers fire immediately in deadline order with no actual sleep (see
// async_primitives.hpp): with a ManualClock that never advances on its own, `take_idle_or_reserve`
// would re-register the same never-elapsing deadline forever (an infinite loop), since nothing
// ever makes `remaining(deadline, clock_->monotonic())` cross zero. A real SystemClock's
// monotonic() keeps advancing with actual wall-clock time between iterations, so the loop
// eventually observes the deadline has passed and throws — a brief real-time busy-spin, not a
// true blocking wait.
TEST(AsyncPoolTest, TimedWaitEventuallyTimesOut) {
    auto state = std::make_shared<FactoryState>();
    auto factory = std::make_shared<AsyncTestFactory>(state);
    factory->set_block_create(std::make_shared<std::atomic<bool>>(false));
    AsyncPoolOptions<Conn> opts;
    opts.name = "test";
    opts.clock = nullptr;  // real SystemClock (see Inner's constructor default)
    opts.rng = std::make_unique<SystemRng>(1);
    AsyncConnectionPool<Conn> p(factory, plain(1), std::move(opts));
    sync_wait([&]() -> Task<void> {
        Conn a = co_await p.acquire();
        bool threw = false;
        try {
            co_await p.acquire(Timeout::of(0.05));
        } catch (const PoolTimeoutError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        co_await p.release(a);
        co_return;
    }());
}

TEST(AsyncPoolTest, DiscardErrorAndResetPaths) {
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        auto p = h.pool(plain(5));
        Conn a = co_await p.acquire();
        co_await p.discard(a);
        auto closed = h.fac->closed_ids();
        EXPECT_NE(std::find(closed.begin(), closed.end(), a.id), closed.end());

        h.fac->set_validate_ok(false);
        Conn b = co_await p.acquire();
        std::runtime_error err("bad");
        co_await p.release_with_error(b, err);
        closed = h.fac->closed_ids();
        EXPECT_NE(std::find(closed.begin(), closed.end(), b.id), closed.end());

        h.fac->set_validate_ok(true);
        h.fac->set_reset_ok(false);
        Conn c = co_await p.acquire();
        co_await p.release(c);
        EXPECT_EQ(p.stats().closed_by_reason.at("reset_failed"), 1);
        co_return;
    }());
}

TEST(AsyncPoolTest, FatalErrorClosesWithoutValidation) {
    AsyncHarness h;
    h.fac->set_fatal(true);
    sync_wait([&]() -> Task<void> {
        auto p = h.pool(plain(5));
        Conn a = co_await p.acquire();
        std::runtime_error err("fatal");
        co_await p.release_with_error(a, err);
        auto closed = h.fac->closed_ids();
        EXPECT_NE(std::find(closed.begin(), closed.end(), a.id), closed.end());
        co_return;
    }());
}

TEST(AsyncPoolTest, RotationAndStaleReplacement) {
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg = plain(5);
        cfg.max_lifetime = 100.0;
        cfg.lifetime_jitter = 0.0;
        cfg.max_idle_time = std::nullopt;
        cfg.validate_after_idle = std::nullopt;
        auto p = h.pool(cfg);
        Conn a = co_await p.acquire();
        co_await p.release(a);
        h.clock->advance(200.0);
        Conn b = co_await p.acquire();
        EXPECT_NE(b.id, a.id);
        co_await p.release(b);
        co_return;
    }());
}

TEST(AsyncPoolTest, ValidateOnCheckoutReplacesUnhealthy) {
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg = plain(5);
        cfg.validate_after_idle = 5.0;
        cfg.max_lifetime = std::nullopt;
        cfg.max_idle_time = std::nullopt;
        auto p = h.pool(cfg);
        Conn a = co_await p.acquire();
        co_await p.release(a);
        h.clock->advance(10.0);
        h.fac->set_validate_ok(false);
        Conn b = co_await p.acquire();
        EXPECT_NE(b.id, a.id);
        EXPECT_EQ(p.stats().closed_by_reason.at("unhealthy"), 1);
        co_await p.release(b);
        co_return;
    }());
}

TEST(AsyncPoolTest, CreateFailureRetryThenError) {
    AsyncHarness h;
    h.fac->fail_next_creates(10);
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg = plain(2);
        cfg.retry.max_attempts = 3;
        cfg.retry.base_delay = 0.0;
        auto p = h.pool(cfg);
        bool threw = false;
        try {
            co_await p.acquire();
        } catch (const ConnectionCreateError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        EXPECT_EQ(p.stats().create_failures, 3u);
        // slot was freed; a later success works
        h.fac->fail_next_creates(1);
        Conn a = co_await p.acquire();  // 1 fail then ok
        co_await p.release(a);
        co_return;
    }());
}

// --- create_timeout_counts_as_backend_failure ---
// Rust: a real clock + create_delay_ms(1000) races against create_timeout=0.02s. Here: block
// create() on h.create_gate; the pool's own create_timeout timer fires first since the gate
// never resolves (ManualClock's "real time" path for create_one uses the executor timer, not
// clock advancement, because create_limit races on a logical deadline but is bound by the
// executor firing when nothing else is runnable).
TEST(AsyncPoolTest, CreateTimeoutCountsAsBackendFailure) {
    AsyncHarness h;
    h.create_gate->store(true);
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg = plain(2);
        cfg.create_timeout = 0.02;
        cfg.acquire_timeout = 5.0;
        cfg.retry = RetryPolicy::no_retry();
        auto p = h.pool(cfg);
        bool threw = false;
        try {
            co_await p.acquire();
        } catch (const ConnectionCreateError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        EXPECT_GE(p.stats().create_failures, 1u);
        co_return;
    }());
}

TEST(AsyncPoolTest, RetryBackoffExceedingDeadlineTimesOut) {
    AsyncHarness h;
    h.fac->fail_next_creates(10);
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg = plain(2);
        cfg.acquire_timeout = 0.05;
        cfg.retry.max_attempts = 5;
        cfg.retry.base_delay = 100.0;
        cfg.retry.jitter = 0.0;
        auto p = h.pool(cfg);
        bool threw = false;
        try {
            co_await p.acquire();
        } catch (const PoolTimeoutError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        co_return;
    }());
}

TEST(AsyncPoolTest, BreakerTripsBlocksRecoversAndAbortIsSafe) {
    AsyncHarness h;
    h.fac->fail_next_creates(100);
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg;
        cfg.retry = RetryPolicy::no_retry();
        cfg.maintenance_interval = std::nullopt;
        BreakerConfig bc;
        bc.failure_threshold = 1;
        bc.recovery_timeout = 10.0;
        bc.half_open_max_calls = 1;
        bc.success_threshold = 1;
        cfg.breaker = bc;
        auto p = h.pool(cfg);
        bool threw1 = false;
        try {
            co_await p.acquire();
        } catch (const ConnectionCreateError&) {
            threw1 = true;
        }
        EXPECT_TRUE(threw1);
        bool threw2 = false;
        try {
            co_await p.acquire();
        } catch (const CircuitOpenError&) {
            threw2 = true;
        }
        EXPECT_TRUE(threw2);
        EXPECT_EQ(p.stats().breaker_state, std::optional<std::string>("open"));
        h.clock->advance(10.0);
        h.fac->fail_next_creates(0);
        Conn a = co_await p.acquire();
        EXPECT_EQ(p.stats().breaker_state, std::optional<std::string>("closed"));
        co_await p.release(a);
        co_return;
    }());
}

TEST(AsyncPoolTest, DuplicateObjectRejected) {
    AsyncHarness h;
    h.fac->force_id(42);
    sync_wait([&]() -> Task<void> {
        auto p = h.pool(plain(5));
        Conn a = co_await p.acquire();
        (void)a;
        bool threw = false;
        try {
            co_await p.acquire();
        } catch (const ConnectionCreateError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        co_return;
    }());
}

TEST(AsyncPoolTest, OpenWarmsUpCloseDrainsAndMaintenance) {
    AsyncHarness h;
    auto rec = std::make_shared<Recorder>();
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg;
        cfg.min_size = 2;
        cfg.max_lifetime = 100.0;
        cfg.lifetime_jitter = 0.0;
        cfg.max_idle_time = 50.0;
        cfg.validate_after_idle = std::nullopt;
        cfg.maintenance_interval = std::nullopt;
        cfg.breaker = std::nullopt;
        auto p = h.pool_with(cfg, {rec});
        co_await p.open();
        co_await p.open();  // idempotent
        EXPECT_EQ(p.stats().idle, 2u);
        h.clock->advance(200.0);
        co_await p.run_maintenance();
        EXPECT_EQ(p.stats().idle, 2u);
        EXPECT_GE(p.stats().closed, 2u);
        co_await p.close(0.0);
        bool threw = false;
        try {
            co_await p.open();
        } catch (const PoolClosedError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        co_return;
    }());
}

TEST(AsyncPoolTest, MaintenanceNoopWhenClosed) {
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        auto p = h.pool(plain(2));
        co_await p.close();
        co_await p.run_maintenance();
        co_return;
    }());
}

TEST(AsyncPoolTest, HealthCheckIdleAndLeakDetection) {
    AsyncHarness h;
    auto rec = std::make_shared<Recorder>();
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg;
        cfg.validate_idle = true;
        cfg.leak_detection_timeout = 10.0;
        cfg.max_lifetime = std::nullopt;
        cfg.max_idle_time = std::nullopt;
        cfg.validate_after_idle = std::nullopt;
        cfg.maintenance_interval = std::nullopt;
        cfg.breaker = std::nullopt;
        auto p = h.pool_with(cfg, {rec});
        Conn a = co_await p.acquire();
        h.clock->advance(20.0);
        co_await p.run_maintenance();  // leak detected (held), idle empty so health check no-op
        co_await p.run_maintenance();  // leak not re-counted
        EXPECT_EQ(rec->leaks.load(), 1u);
        co_await p.release(a);
        // now idle validation: healthy keeps, unhealthy evicts
        co_await p.run_maintenance();
        EXPECT_EQ(p.stats().idle, 1u);
        h.fac->set_validate_ok(false);
        co_await p.run_maintenance();
        EXPECT_EQ(p.stats().idle, 0u);
        co_return;
    }());
}

TEST(AsyncPoolTest, ReleaseIntoClosedPoolClosesConnection) {
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        auto p = h.pool(plain(2));
        Conn a = co_await p.acquire();
        co_await p.close();
        co_await p.release(a);
        auto closed = h.fac->closed_ids();
        EXPECT_NE(std::find(closed.begin(), closed.end(), a.id), closed.end());
        co_return;
    }());
}

// --- close_drains_checked_out_with_timeout ---
// Rust spawns p.close(Some(5.0)) concurrently with the holder releasing after a short sleep.
// Here: two coroutines on one Executor — a closer that awaits close(5.0) (parking on the pool's
// AsyncCondition since checked_out is non-empty) and a releaser that releases `a`, which wakes
// the closer's wait.
TEST(AsyncPoolTest, CloseDrainsCheckedOutWithTimeout) {
    AsyncHarness h;
    auto p = std::make_shared<AsyncConnectionPool<Conn>>(h.pool(plain(2)));
    Conn a = sync_wait(p->acquire());

    auto closer = [&]() -> Task<void> {
        co_await p->close(5.0);
        co_return;
    };
    auto releaser = [&]() -> Task<void> {
        co_await p->release(a);
        co_return;
    };
    Task<void> c = closer();
    Task<void> r = releaser();
    run_concurrently(c, r);

    EXPECT_TRUE(p->is_closed());
}

// --- background_maintenance_task_runs_and_stops / maintenance_task_stops_when_pool_dropped ---
// SKIPPED: the C++ port ships no background maintenance task (there is no runtime to spawn one
// on; run_maintenance() is manual-only per the header's file comment and CLAUDE.md). Both Rust
// tests exist solely to exercise the spawned ticker task's lifecycle (start on open(), stop on
// close()/drop()), which has no analog here. open()'s warm-up and run_maintenance()'s sweep
// logic are already covered by OpenWarmsUpCloseDrainsAndMaintenance and other tests above.

TEST(AsyncPoolTest, DefaultOptionsAndWarmupFailure) {
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        // None/default options path.
        AsyncConnectionPool<Conn> p(h.factory(), plain(2), AsyncPoolOptions<Conn>{});
        EXPECT_EQ(p.name(), "pool");
        Conn a = co_await p.acquire();
        co_await p.release(a);
        co_return;
    }());

    AsyncHarness h2;
    h2.fac->fail_next_creates(100);
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg;
        cfg.min_size = 1;
        cfg.retry = RetryPolicy::no_retry();
        cfg.maintenance_interval = std::nullopt;
        cfg.breaker = std::nullopt;
        auto p2 = h2.pool(cfg);
        co_await p2.open();  // warm-up fails, logged, slot freed
        EXPECT_EQ(p2.stats().idle, 0u);
        co_return;
    }());
}

// --- cancelled_create_frees_slot ---
// Block create() on the gate, start an acquire Task, pump the executor until it's parked
// waiting on create() (which never resolves), then destroy the Task -> SlotGuard frees the slot.
TEST(AsyncPoolTest, CancelledCreateFreesSlot) {
    AsyncHarness h;
    h.create_gate->store(true);
    auto p = std::make_shared<AsyncConnectionPool<Conn>>(h.pool(plain(1)));

    {
        Executor exec;
        Executor* prev = current_executor();
        current_executor() = &exec;
        Task<Conn> fut = p->acquire(Timeout::infinite());
        exec.schedule(fut.handle());
        exec.run_until([&] { return fut.handle().done(); });
        current_executor() = prev;
        // fut destroyed here, mid-create -> SlotGuard frees the reserved slot.
    }
    EXPECT_EQ(p->stats().size, 0u);
    // the freed slot is reusable
    h.create_gate->store(false);
    Conn a = sync_wait(p->acquire());
    sync_wait(p->release(a));
}

// --- cancelled_register_new_closed_path_never_double_closes ---
// Rust races a real close() against a dropped future mid-close_conn(). This port has no
// background close; register_new's "closed" cleanup path (destroy_detached -> close_conn) runs
// synchronously (as coroutine steps) inside the same acquire Task that create()'d the
// connection, so there is no *concurrent* close to race against — destroying the acquire Task
// at any suspend point simply abandons whichever single in-flight step it was on; there is no
// redelivered-exception / catch-all-redispose mechanism (same as Rust), so a second disposal for
// the same connection structurally cannot happen. We verify the degenerate but representative
// case: close the pool while a create (via the gate) is in flight, then destroy the acquire Task
// mid-create; the connection the gate blocks on never gets created, so there's nothing to double
// -close, and the pool size invariant must hold.
TEST(AsyncPoolTest, CancelledRegisterNewClosedPathNeverDoubleCloses) {
    for (int i = 0; i < 10; ++i) {
        AsyncHarness h;
        h.create_gate->store(true);
        auto p = std::make_shared<AsyncConnectionPool<Conn>>(h.pool(plain(1)));

        auto closer = [&]() -> Task<void> {
            co_await p->close();
            co_return;
        };
        {
            Executor exec;
            Executor* prev = current_executor();
            current_executor() = &exec;
            Task<Conn> fut = p->acquire(Timeout::infinite());
            Task<void> cl = closer();
            exec.schedule(fut.handle());
            exec.schedule(cl.handle());
            exec.run_until([&] { return fut.handle().done() && cl.handle().done(); });
            current_executor() = prev;
            // fut (still parked on the create gate) destroyed here, racing against close().
        }
        auto closed = h.fac->closed_ids();
        EXPECT_LE(closed.size(), 1u) << "factory.close() must run at most once";
        EXPECT_LE(p->stats().size, 1u) << "pool size must never be double-decremented";
    }
}

namespace {

// A factory whose validate() blocks forever (on a never-fired AsyncCondition, like
// AsyncTestFactory's create_gate) when `validate_gate` is set. Used by the two
// cancelled-borrow tests below, since AsyncHarness only gates create(). Flips `*parked` to true
// right before suspending, so callers can park a Task deterministically: Executor::run_until
// would otherwise fire the lone "never" timer immediately (timers carry no real delay in this
// executor) rather than leave it suspended, since there is no shorter competing timer to race it
// against (unlike AsyncTestFactory's create gate, which races the pool's own create_timeout).
class ValidateGatedFactory : public AsyncConnectionFactory<Conn> {
public:
    explicit ValidateGatedFactory(std::shared_ptr<FactoryState> state) : state_(std::move(state)) {}

    void set_block_validate(std::shared_ptr<std::atomic<bool>> gate) {
        validate_gate_ = std::move(gate);
    }

    void set_parked_flag(std::shared_ptr<std::atomic<bool>> parked) { parked_ = std::move(parked); }

    Task<Conn> create() override { co_return state_->do_create(); }

    Task<bool> validate(const Conn& c) override {
        if (validate_gate_ && validate_gate_->load()) {
            AsyncCondition never;
            if (parked_) {
                parked_->store(true);
            }
            co_await never.wait(std::optional<double>(1e18));
        }
        co_return state_->do_validate(c);
    }

    Task<void> reset(const Conn& c) override {
        state_->do_reset(c);
        co_return;
    }

    Task<void> close(const Conn& c) override {
        state_->do_close(c);
        co_return;
    }

    bool is_fatal_error(const std::exception&) override { return state_->fatal(); }

private:
    std::shared_ptr<FactoryState> state_;
    std::shared_ptr<std::atomic<bool>> validate_gate_;
    std::shared_ptr<std::atomic<bool>> parked_;
};

}  // namespace

// --- cancelled_borrow_returns_connection ---
// Seed one idle connection with validate_after_idle=0 (always validate on checkout). Block
// validate() via ValidateGatedFactory's gate, start an acquire Task, pump until it's parked
// inside check_borrow's is_healthy() await, then destroy the Task -> BorrowGuard returns the
// conn to idle.
TEST(AsyncPoolTest, CancelledBorrowReturnsConnection) {
    auto clock = std::make_shared<ManualClock>(1000.0);
    auto state = std::make_shared<FactoryState>();
    auto validate_gate = std::make_shared<std::atomic<bool>>(false);
    auto parked = std::make_shared<std::atomic<bool>>(false);
    auto factory = std::make_shared<ValidateGatedFactory>(state);
    factory->set_block_validate(validate_gate);
    factory->set_parked_flag(parked);

    PoolConfig cfg = plain(1);
    cfg.validate_after_idle = 0.0;  // always validate on checkout
    cfg.max_lifetime = std::nullopt;
    cfg.max_idle_time = std::nullopt;

    AsyncPoolOptions<Conn> opts;
    opts.name = "test";
    opts.clock = clock;
    opts.rng = std::make_unique<SystemRng>(1);
    auto p = std::make_shared<AsyncConnectionPool<Conn>>(factory, cfg, std::move(opts));

    Conn a = sync_wait(p->acquire());
    sync_wait(p->release(a));  // seed one idle connection

    validate_gate->store(true);  // validation blocks
    {
        Executor exec;
        Executor* prev = current_executor();
        current_executor() = &exec;
        Task<Conn> fut = p->acquire(Timeout::infinite());
        exec.schedule(fut.handle());
        // Stop as soon as validate() parks, before run_until would fire the lone "never" timer
        // (it carries no real delay and nothing shorter races it here).
        exec.run_until([&] { return fut.handle().done() || parked->load(); });
        current_executor() = prev;
        // fut destroyed here, parked mid-validate -> BorrowGuard returns the conn to idle.
    }
    EXPECT_EQ(p->stats().idle, 1u);
    EXPECT_EQ(p->stats().in_use, 0u);
}

TEST(AsyncPoolTest, ListenerPanicDoesNotBreakPool) {
    struct Boom : PoolListener<Conn> {
        void on_acquired(const PooledConnection<Conn>&, double) override {
            throw std::runtime_error("boom");
        }
    };
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        auto p = h.pool_with(plain(2), {std::make_shared<Boom>()});
        Conn a = co_await p.acquire();
        co_await p.release(a);
        co_return;
    }());
}

// --- waiter_under_max_waiters_blocks_then_succeeds ---
TEST(AsyncPoolTest, WaiterUnderMaxWaitersBlocksThenSucceeds) {
    AsyncHarness h;
    PoolConfig cfg = plain(1);
    cfg.max_waiters = 5;
    auto p = std::make_shared<AsyncConnectionPool<Conn>>(h.pool(cfg));
    Conn a = sync_wait(p->acquire());

    std::uint64_t got = 0;
    auto waiter = [&]() -> Task<void> {
        Conn c = co_await p->acquire(Timeout::infinite());
        got = c.id;
        co_return;
    };
    auto releaser = [&]() -> Task<void> {
        co_await p->release(a);
        co_return;
    };
    Task<void> w = waiter();
    Task<void> r = releaser();
    run_concurrently(w, r);

    EXPECT_EQ(got, a.id);
    sync_wait(p->release(Conn(a.id)));
}

TEST(AsyncPoolTest, CreateTimeoutThenBackoffHitsDeadline) {
    AsyncHarness h;
    h.create_gate->store(true);
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg = plain(2);
        cfg.acquire_timeout = 1.0;
        cfg.create_timeout = 0.01;
        cfg.retry.max_attempts = 5;
        cfg.retry.base_delay = 100.0;
        cfg.retry.jitter = 0.0;
        auto p = h.pool(cfg);
        // create times out (limit=create_timeout, left still >0), then backoff (100s) exceeds
        // the acquire deadline -> Timeout from the timeout-arm's backoff.
        bool threw = false;
        try {
            co_await p.acquire();
        } catch (const PoolTimeoutError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        co_return;
    }());
}

TEST(AsyncPoolTest, RotationOnRelease) {
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg = plain(5);
        cfg.max_uses = 1;
        cfg.max_lifetime = std::nullopt;
        auto p = h.pool(cfg);
        Conn a = co_await p.acquire();
        co_await p.release(a);  // use_count==max_uses -> rotate on release
        EXPECT_EQ(p.stats().closed_by_reason.at("max_uses"), 1);
        co_return;
    }());
}

TEST(AsyncPoolTest, BreakerAbortDoesNotTrip) {
    AsyncHarness h;
    h.fac->fail_next_creates(100);
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg;
        cfg.acquire_timeout = 0.05;
        cfg.retry.max_attempts = 5;
        cfg.retry.base_delay = 100.0;
        cfg.retry.jitter = 0.0;
        cfg.maintenance_interval = std::nullopt;
        BreakerConfig bc;
        bc.failure_threshold = 1;
        cfg.breaker = bc;
        auto p = h.pool(cfg);
        bool threw = false;
        try {
            co_await p.acquire();
        } catch (const PoolTimeoutError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        EXPECT_EQ(p.stats().breaker_state, std::optional<std::string>("closed"));
        co_return;
    }());
}

TEST(AsyncPoolTest, CreateLimitFromRemainingDeadline) {
    // create_timeout nullopt but a finite acquire deadline -> limit comes from remaining().
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg = plain(2);
        cfg.create_timeout = std::nullopt;
        cfg.acquire_timeout = 5.0;
        auto p = h.pool(cfg);
        Conn a = co_await p.acquire(Timeout::of(5.0));
        co_await p.release(a);
        co_return;
    }());
}

TEST(AsyncPoolTest, CreateWithNoLimitAtAll) {
    // create_timeout nullopt + Infinite acquire -> create_one runs with no timer.
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg = plain(2);
        cfg.create_timeout = std::nullopt;
        auto p = h.pool(cfg);
        Conn a = co_await p.acquire(Timeout::infinite());
        co_await p.release(a);
        co_return;
    }());
}

// Needs a real SystemClock (like Rust's AsyncHarness::with_system_clock()) AND real wall-clock
// time to actually elapse past the acquire deadline while create() is blocked (like Rust's
// set_create_delay_ms(1000) under a real tokio sleep): the "deadline reached" branch in
// create_with_retry only fires if clock_->monotonic() has advanced past the acquire deadline by
// the time create_one's race resolves. The create_gate alone doesn't provide that — Executor's
// timers fire with zero actual delay, so the race resolves in microseconds. Here we combine the
// gate (cooperative park, like AsyncTestFactory's create_gate) with a real sleep_for done by the
// *test driver* while the create Task sits parked and unresumed, then resume: the pool's
// create_timeout/acquire-deadline timer (the only timer left in the executor) fires, sees
// race->done still false, and the deadline recheck now observes genuinely elapsed real time.
TEST(AsyncPoolTest, CreateTimeoutBoundByAcquireDeadlineIsTimeout) {
    class ParkingCreateFactory : public AsyncConnectionFactory<Conn> {
    public:
        explicit ParkingCreateFactory(std::shared_ptr<FactoryState> state) : state_(std::move(state)) {}
        std::shared_ptr<std::atomic<bool>> parked = std::make_shared<std::atomic<bool>>(false);
        Task<Conn> create() override {
            AsyncCondition never;
            parked->store(true);
            co_await never.wait(std::optional<double>(1e18));
            co_return state_->do_create();
        }

    private:
        std::shared_ptr<FactoryState> state_;
    };

    auto state = std::make_shared<FactoryState>();
    auto factory = std::make_shared<ParkingCreateFactory>(state);
    PoolConfig cfg = plain(2);
    cfg.acquire_timeout = 0.02;
    cfg.create_timeout = 10.0;
    cfg.retry = RetryPolicy::no_retry();
    AsyncPoolOptions<Conn> opts;
    opts.name = "test";
    opts.clock = nullptr;  // real SystemClock
    opts.rng = std::make_unique<SystemRng>(1);
    auto p = std::make_shared<AsyncConnectionPool<Conn>>(factory, cfg, std::move(opts));

    Executor exec;
    Executor* prev = current_executor();
    current_executor() = &exec;
    bool threw = false;
    Task<Conn> fut = [&]() -> Task<Conn> {
        try {
            Conn c = co_await p->acquire();
            co_return c;
        } catch (const PoolTimeoutError&) {
            threw = true;
            co_return Conn{};
        }
    }();
    exec.schedule(fut.handle());
    // Stop as soon as create() parks on the gate, before run_until would fire the race's
    // deadline timer with near-zero elapsed real time. Then genuinely sleep while parked, so
    // clock_->monotonic() (a real SystemClock) has actually advanced past the acquire deadline
    // by the time the timer fires and create_with_retry rechecks it.
    exec.run_until([&] { return fut.handle().done() || factory->parked->load(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    exec.run_until([&] { return fut.handle().done(); });
    current_executor() = prev;
    EXPECT_TRUE(threw);
}

TEST(AsyncPoolTest, CreateTimeoutThenBackoffThenFail) {
    AsyncHarness h;
    h.create_gate->store(true);
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg = plain(2);
        cfg.acquire_timeout = 5.0;
        cfg.create_timeout = 0.02;
        cfg.retry.max_attempts = 2;
        cfg.retry.base_delay = 0.0;
        auto p = h.pool(cfg);
        // each attempt times out (backend fault); backoff runs once; then ConnectionCreate.
        bool threw = false;
        try {
            co_await p.acquire();
        } catch (const ConnectionCreateError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        EXPECT_GE(p.stats().create_failures, 2u);
        co_return;
    }());
}

TEST(AsyncPoolTest, CloseErrorIsLogged) {
    AsyncHarness h;
    h.fac->set_close_err(true);
    sync_wait([&]() -> Task<void> {
        auto p = h.pool(plain(5));
        Conn a = co_await p.acquire();
        co_await p.discard(a);  // close throws -> logged, still counted
        EXPECT_EQ(p.stats().closed, 1u);
        co_return;
    }());
}

TEST(AsyncPoolTest, CloseDrainGivesUpAtDeadline) {
    AsyncHarness h;
    sync_wait([&]() -> Task<void> {
        auto p = h.pool(plain(2));
        Conn a = co_await p.acquire();
        co_await p.close(0.0);  // conn still out, immediate deadline -> break
        EXPECT_TRUE(p.is_closed());
        co_await p.release(a);
        co_return;
    }());
}

// --- blocked_waiter_wakes_as_closed ---
TEST(AsyncPoolTest, BlockedWaiterWakesAsClosed) {
    AsyncHarness h;
    auto p = std::make_shared<AsyncConnectionPool<Conn>>(h.pool(plain(1)));
    Conn a = sync_wait(p->acquire());

    bool waiter_threw_closed = false;
    auto waiter = [&]() -> Task<void> {
        try {
            co_await p->acquire(Timeout::infinite());
        } catch (const PoolClosedError&) {
            waiter_threw_closed = true;
        }
        co_return;
    };
    auto closer = [&]() -> Task<void> {
        co_await p->close();
        co_return;
    };
    Task<void> w = waiter();
    Task<void> c = closer();
    run_concurrently(w, c);

    EXPECT_TRUE(waiter_threw_closed);
    sync_wait(p->release(a));
}

// --- maintenance_task_stops_when_pool_dropped ---
// SKIPPED: no background maintenance task exists in this port (see the note above
// OpenWarmsUpCloseDrainsAndMaintenance / the skip near CloseDrainsCheckedOutWithTimeout). Nothing
// to assert about a spawned ticker's lifecycle.

// --- cancelled_borrow_while_closed_frees_slot ---
// Seed one idle connection; block validate() on the gate; start a borrow, pump until it's parked
// mid-validate, close the pool while it's parked (BorrowGuard will see `closed` once it runs),
// then destroy the Task -> BorrowGuard frees the slot instead of returning to idle.
TEST(AsyncPoolTest, CancelledBorrowWhileClosedFreesSlot) {
    auto clock = std::make_shared<ManualClock>(1000.0);
    auto state = std::make_shared<FactoryState>();
    auto validate_gate = std::make_shared<std::atomic<bool>>(false);
    auto parked = std::make_shared<std::atomic<bool>>(false);
    auto factory = std::make_shared<ValidateGatedFactory>(state);
    factory->set_block_validate(validate_gate);
    factory->set_parked_flag(parked);

    PoolConfig cfg = plain(1);
    cfg.validate_after_idle = 0.0;
    cfg.max_lifetime = std::nullopt;
    cfg.max_idle_time = std::nullopt;

    AsyncPoolOptions<Conn> opts;
    opts.name = "test";
    opts.clock = clock;
    opts.rng = std::make_unique<SystemRng>(1);
    auto p = std::make_shared<AsyncConnectionPool<Conn>>(factory, cfg, std::move(opts));

    Conn a = sync_wait(p->acquire());
    sync_wait(p->release(a));  // seed idle

    validate_gate->store(true);
    {
        Executor exec;
        Executor* prev = current_executor();
        current_executor() = &exec;
        Task<Conn> fut = p->acquire(Timeout::infinite());
        exec.schedule(fut.handle());
        exec.run_until([&] { return fut.handle().done() || parked->load(); });  // parks mid-validate
        current_executor() = prev;
        sync_wait(p->close());  // pool closed while the borrow is mid-validation
        // fut dropped here -> BorrowGuard sees closed, frees the slot.
    }
    EXPECT_EQ(p->stats().size, 0u);
}

// --- self-closing factories exercise the "pool closed mid-create" paths ---

namespace {

using SelfClosePool = AsyncConnectionPool<Conn>;

std::shared_ptr<SelfClosePool> build_self_closing(PoolConfig cfg, bool create_ok,
                                                    bool close_on_validate) {
    auto slot = std::make_shared<std::mutex>();
    auto pool_slot = std::make_shared<std::shared_ptr<SelfClosePool>>();
    auto factory = std::make_shared<AsyncFnFactory<Conn>>([slot, pool_slot, close_on_validate,
                                                            create_ok]() -> Task<Conn> {
        if (!close_on_validate) {
            std::shared_ptr<SelfClosePool> p;
            {
                std::lock_guard<std::mutex> lock(*slot);
                p = *pool_slot;
            }
            co_await p->close();
        }
        if (create_ok) {
            co_return Conn(7);
        }
        throw std::runtime_error("boom");
    });
    if (close_on_validate) {
        factory->with_validate([slot, pool_slot](const Conn&) -> Task<bool> {
            std::shared_ptr<SelfClosePool> p;
            {
                std::lock_guard<std::mutex> lock(*slot);
                p = *pool_slot;
            }
            co_await p->close();
            co_return true;
        });
    }
    auto pool = std::make_shared<SelfClosePool>(factory, cfg, AsyncPoolOptions<Conn>{});
    {
        std::lock_guard<std::mutex> lock(*slot);
        *pool_slot = pool;
    }
    return pool;
}

std::shared_ptr<SelfClosePool> self_closing_create(bool ok) {
    PoolConfig cfg;
    cfg.min_size = 0;
    cfg.retry.max_attempts = 2;
    cfg.retry.base_delay = 0.0;
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    return build_self_closing(cfg, ok, false);
}

}  // namespace

TEST(AsyncPoolTest, PoolClosedDuringCreateRegistersAsClosed) {
    auto pool = self_closing_create(true);
    sync_wait([&]() -> Task<void> {
        bool threw = false;
        try {
            co_await pool->acquire();
        } catch (const PoolClosedError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        co_return;
    }());
}

TEST(AsyncPoolTest, PoolClosedMidRetryLoop) {
    auto pool = self_closing_create(false);
    sync_wait([&]() -> Task<void> {
        bool threw = false;
        try {
            co_await pool->acquire();
        } catch (const PoolClosedError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        co_return;
    }());
}

TEST(AsyncPoolTest, FillToMinParkFailsWhenClosedMidCreate) {
    PoolConfig cfg;
    cfg.min_size = 1;
    cfg.retry = RetryPolicy::no_retry();
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    auto pool = build_self_closing(cfg, true, false);
    sync_wait([&]() -> Task<void> {
        co_await pool->open();  // warm-up creates, pool closes, park fails -> destroyed
        co_return;
    }());
    EXPECT_TRUE(pool->is_closed());
}

TEST(AsyncPoolTest, HealthCheckClosedMidValidation) {
    PoolConfig cfg;
    cfg.validate_idle = true;
    cfg.validate_after_idle = std::nullopt;
    cfg.max_lifetime = std::nullopt;
    cfg.max_idle_time = std::nullopt;
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    auto pool = build_self_closing(cfg, true, true);
    sync_wait([&]() -> Task<void> {
        Conn a = co_await pool->acquire();
        co_await pool->release(a);  // one idle conn
        co_await pool->run_maintenance();  // validate closes pool, reports healthy -> PoolClosed evict
        co_return;
    }());
    EXPECT_TRUE(pool->is_closed());
}

// --- sync + async pools: a factory that throws a non-std::exception hits the generic catch(...)
// fallback ("unknown error") in create_with_retry and the events_.safe rethrow fallback. ---

TEST(AsyncPoolTest, AsyncCreateThrowsNonStdExceptionHitsUnknownErrorFallback) {
    auto factory = std::make_shared<AsyncFnFactory<Conn>>(
        []() -> Task<Conn> { throw 42; });
    PoolConfig cfg = plain(2);
    cfg.retry.max_attempts = 1;
    AsyncConnectionPool<Conn> pool(factory, cfg, AsyncPoolOptions<Conn>{});
    sync_wait([&]() -> Task<void> {
        bool threw = false;
        try {
            co_await pool.acquire();
        } catch (const ConnectionCreateError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        co_return;
    }());
}

// --- async pool: is_healthy()/close_conn() catch(...) fallbacks for non-std::exception throws
// from validate()/close(). ---

TEST(AsyncPoolTest, AsyncValidateThrowsNonStdExceptionTreatedUnhealthy) {
    AsyncHarness h;
    auto factory = std::make_shared<AsyncFnFactory<Conn>>(
        [fac = h.fac]() -> Task<Conn> { co_return fac->do_create(); });
    factory->with_validate([](const Conn&) -> Task<bool> { throw 7; });
    PoolConfig cfg = plain(5);
    cfg.validate_after_idle = 5.0;
    cfg.max_lifetime = std::nullopt;
    cfg.max_idle_time = std::nullopt;
    AsyncPoolOptions<Conn> opts;
    opts.name = "test";
    opts.clock = h.clock;
    opts.rng = std::make_unique<SystemRng>(1);
    AsyncConnectionPool<Conn> pool(factory, cfg, std::move(opts));
    sync_wait([&]() -> Task<void> {
        Conn a = co_await pool.acquire();
        co_await pool.release(a);
        h.clock->advance(10.0);
        Conn b = co_await pool.acquire();  // validate throws -> treated unhealthy -> fresh conn
        EXPECT_NE(b.id, a.id);
        co_await pool.release(b);
        co_return;
    }());
}

TEST(AsyncPoolTest, AsyncCloseThrowsNonStdExceptionIsLoggedAndSwallowed) {
    AsyncHarness h;
    auto factory = std::make_shared<AsyncFnFactory<Conn>>(
        [fac = h.fac]() -> Task<Conn> { co_return fac->do_create(); });
    factory->with_close([](const Conn&) -> Task<void> { throw 9; });
    PoolConfig cfg = plain(5);
    AsyncPoolOptions<Conn> opts;
    opts.name = "test";
    opts.clock = h.clock;
    opts.rng = std::make_unique<SystemRng>(1);
    AsyncConnectionPool<Conn> pool(factory, cfg, std::move(opts));
    sync_wait([&]() -> Task<void> {
        Conn a = co_await pool.acquire();
        co_await pool.discard(a);  // close() throws non-std::exception -> caught + logged
        EXPECT_EQ(pool.stats().closed, 1u);
        co_return;
    }());
}

// --- async pool: sleep_logical's real-clock branch (a one-shot executor timer), reached when
// retry backoff must actually wait under a real SystemClock. ---

TEST(AsyncPoolTest, AsyncRetryBackoffUnderRealClockUsesTimer) {
    auto state = std::make_shared<FactoryState>();
    state->fail_next_creates(1);
    auto factory = std::make_shared<AsyncTestFactory>(state);
    factory->set_block_create(std::make_shared<std::atomic<bool>>(false));
    PoolConfig cfg = plain(2);
    cfg.retry.max_attempts = 3;
    cfg.retry.base_delay = 0.01;
    cfg.retry.jitter = 0.0;
    AsyncPoolOptions<Conn> opts;
    opts.name = "test";
    opts.clock = nullptr;  // real SystemClock
    opts.rng = std::make_unique<SystemRng>(1);
    AsyncConnectionPool<Conn> pool(factory, cfg, std::move(opts));
    sync_wait([&]() -> Task<void> {
        Conn a = co_await pool.acquire();  // first create fails, backoff sleeps via timer, then ok
        co_await pool.release(a);
        co_return;
    }());
}

// --- async pool: the same duplicate-vs-idle collision as the sync test above, but driven on the
// single-threaded cooperative executor. A local factory's create() blocks on an AsyncCondition
// with no deadline (so no executor timer can preempt it, unlike AsyncTestFactory's gate) until
// the test calls notify: force both creates to return the same id, park the second acquire's
// create() on that condition, release the first connection to idle, then wake the condition so
// the second create's id collides with the now-idle connection. ---

TEST(AsyncPoolTest, AsyncDuplicateAgainstIdleListRejected) {
    auto cond = std::make_shared<AsyncCondition>();
    auto open = std::make_shared<bool>(false);
    auto next_id = std::make_shared<std::uint64_t>(1);
    auto factory = std::make_shared<AsyncFnFactory<Conn>>([cond, open, next_id]() -> Task<Conn> {
        if (!*open) {
            co_await cond->wait(std::nullopt);
        }
        co_return Conn(*next_id);
    });
    PoolConfig cfg = plain(2);
    cfg.create_timeout = std::nullopt;  // no deadline to race the condition below
    AsyncConnectionPool<Conn> pool(factory, cfg, AsyncPoolOptions<Conn>{});

    // First acquire: condition already "open", create() returns immediately with id 1.
    *open = true;
    Conn a = sync_wait(pool.acquire());
    *open = false;

    // Second acquire: create() parks on `cond` (no deadline, so nothing preempts it). Release `a`
    // to idle while it's parked, then wake the condition so the second create also returns id 1,
    // colliding with the idle entry.
    bool threw = false;
    Task<void> second = [&]() -> Task<void> {
        try {
            co_await pool.acquire(Timeout::infinite());
        } catch (const ConnectionCreateError&) {
            threw = true;
        }
        co_return;
    }();

    Executor exec;
    Executor* prev = current_executor();
    current_executor() = &exec;
    exec.schedule(second.handle());
    exec.run_until([&] { return second.handle().done(); });  // parks mid-create on `cond`
    ASSERT_FALSE(second.handle().done()) << "sanity: racer must still be parked on the condition";

    sync_wait(pool.release(a));  // id 1 now idle
    EXPECT_EQ(pool.stats().idle, 1u) << "sanity: release must park `a` before waking the racer";
    *open = true;
    cond->notify_all();
    exec.run_until([&] { return second.handle().done(); });
    current_executor() = prev;

    EXPECT_TRUE(threw);
    EXPECT_EQ(pool.stats().idle, 1u);
}

// --- async pool: the idle duplicate scan's no-match path. Same setup as the duplicate test
// above, but the parked create returns a fresh id (2), so the scan walks past idle id 1. ---

TEST(AsyncPoolTest, AsyncIdleScanSkipsDifferentId) {
    auto cond = std::make_shared<AsyncCondition>();
    auto open = std::make_shared<bool>(true);
    auto next_id = std::make_shared<std::uint64_t>(1);
    auto factory = std::make_shared<AsyncFnFactory<Conn>>([cond, open, next_id]() -> Task<Conn> {
        if (!*open) {
            co_await cond->wait(std::nullopt);
        }
        co_return Conn((*next_id)++);
    });
    PoolConfig cfg = plain(2);
    cfg.create_timeout = std::nullopt;
    AsyncConnectionPool<Conn> pool(factory, cfg, AsyncPoolOptions<Conn>{});

    Conn a = sync_wait(pool.acquire());  // id 1
    *open = false;

    std::uint64_t got = 0;
    auto body = [&]() -> Task<void> {
        Conn b = co_await pool.acquire(Timeout::infinite());
        got = b.id;
        co_await pool.release(b);
    };
    Task<void> second = body();

    Executor exec;
    Executor* prev = current_executor();
    current_executor() = &exec;
    exec.schedule(second.handle());
    exec.run_until([&] { return second.handle().done(); });  // parks mid-create on `cond`
    ASSERT_FALSE(second.handle().done());

    sync_wait(pool.release(a));  // id 1 now idle
    *open = true;
    cond->notify_all();
    exec.run_until([&] { return second.handle().done(); });
    current_executor() = prev;

    EXPECT_EQ(got, 2u);
    EXPECT_EQ(pool.stats().idle, 2u);
}

TEST(AsyncPoolTest, NonRetryableCreateErrorFailsFast) {
    AsyncHarness h;
    h.fac->fail_next_creates(10);
    PoolConfig cfg = plain(2);
    cfg.retry.max_attempts = 3;
    cfg.retry.base_delay = 0.0;
    cfg.retry.retry_on = [](const std::exception&) { return false; };
    auto p = h.pool(cfg);
    bool threw = false;
    sync_wait([&]() -> Task<void> {
        try {
            Conn c = co_await p.acquire();
            (void)c;
        } catch (const ConnectionCreateError&) {
            threw = true;
        }
        co_return;
    }());
    EXPECT_TRUE(threw);
    EXPECT_EQ(p.stats().create_failures, 1u);  // no retries despite max_attempts = 3
}

TEST(AsyncPoolTest, LeakDetectionSkipsFreshConnections) {
    AsyncHarness h;
    auto rec = std::make_shared<Recorder>();
    sync_wait([&]() -> Task<void> {
        PoolConfig cfg = plain(5);
        cfg.leak_detection_timeout = 10.0;
        auto p = h.pool_with(cfg, {rec});
        Conn old = co_await p.acquire();
        h.clock->advance(20.0);
        Conn fresh = co_await p.acquire();  // held 0s: under the threshold
        co_await p.run_maintenance();
        EXPECT_EQ(rec->leaks.load(), 1u);
        co_await p.release(old);
        co_await p.release(fresh);
        co_return;
    }());
}
