// Targeted gap-fillers for lines the main behavioral suites don't reach: Clock/StatNull
// defaults, AsyncConnectionFactory/AsyncFnFactory default-vs-hook branches, async_primitives
// corners (timer cancellation skip, Task<void> move-assign, void rethrow through co_await,
// AsyncCondition unlink with multiple waiters), and the sync/async pools' non-std::exception
// catch(...) fallbacks + a couple of structural branches (with_connection void-throw,
// duplicate-vs-idle). Mirrors the Swift port's CoverageGapTests.swift pattern.
#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "connpool/core/clock.hpp"
#include "connpool/factories/async_factory.hpp"
#include "connpool/observability/stats.hpp"
#include "connpool/pools/async_primitives.hpp"
#include "support/async_harness.hpp"
#include "support/harness.hpp"

using namespace connpool;
using namespace connpool::testing;

namespace {

PoolConfig plain(std::size_t max_size) {
    PoolConfig cfg;
    cfg.max_size = max_size;
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    return cfg;
}

}  // namespace

// --- core/clock.hpp: base Clock's default is_logical()/advance_logical() ---

namespace {
// A minimal Clock that doesn't override is_logical/advance_logical, so the base defaults run.
class MinimalClock : public Clock {
public:
    explicit MinimalClock(double start) : now_(start) {}
    double monotonic() const override { return now_; }
    void sleep(double seconds) override { now_ += seconds; }

private:
    double now_;
};
}  // namespace

TEST(CoverageGapTest, ClockBaseDefaults) {
    MinimalClock c(5.0);
    EXPECT_FALSE(c.is_logical());
    c.advance_logical(10.0);  // no-op by default
    EXPECT_DOUBLE_EQ(c.monotonic(), 5.0);
}

// --- observability/stats.hpp: StatNull equality ---

TEST(CoverageGapTest, StatNullEquality) {
    StatNull a;
    StatNull b;
    EXPECT_TRUE(a == b);
}

// --- factories/async_factory.hpp: AsyncConnectionFactory defaults via a minimal subclass ---

namespace {
struct AsyncBoom : std::runtime_error {
    explicit AsyncBoom(const std::string& m) : std::runtime_error(m) {}
};

class MinimalAsyncFactory : public AsyncConnectionFactory<std::uint32_t> {
public:
    Task<std::uint32_t> create() override { co_return 1u; }
};
}  // namespace

TEST(CoverageGapTest, AsyncFactoryDefaultsApplyToMinimalImpl) {
    MinimalAsyncFactory f;
    EXPECT_EQ(sync_wait(f.create()), 1u);
    EXPECT_TRUE(sync_wait(f.validate(1u)));
    EXPECT_NO_THROW(sync_wait(f.reset(1u)));
    EXPECT_NO_THROW(sync_wait(f.close(1u)));
    AsyncBoom e("x");
    EXPECT_FALSE(f.is_fatal_error(e));
}

// --- factories/async_factory.hpp: AsyncFnFactory defaults-when-unset vs custom hooks ---

TEST(CoverageGapTest, AsyncFnFactoryDefaultsApplyWhenUnset) {
    AsyncFnFactory<std::uint32_t> f([]() -> Task<std::uint32_t> { co_return 7u; });
    EXPECT_EQ(sync_wait(f.create()), 7u);
    EXPECT_TRUE(sync_wait(f.validate(7u)));
    EXPECT_NO_THROW(sync_wait(f.reset(7u)));
    EXPECT_NO_THROW(sync_wait(f.close(7u)));
    AsyncBoom e("x");
    EXPECT_FALSE(f.is_fatal_error(e));
}

TEST(CoverageGapTest, AsyncFnFactoryCustomHooksAreUsed) {
    AsyncFnFactory<std::uint32_t> f([]() -> Task<std::uint32_t> { co_return 1u; });
    f.with_validate([](const std::uint32_t& c) -> Task<bool> { co_return c == 1u; })
        .with_reset([](const std::uint32_t&) -> Task<void> { throw AsyncBoom("reset boom"); })
        .with_close([](const std::uint32_t&) -> Task<void> { throw AsyncBoom("close boom"); })
        .with_is_fatal_error(
            [](const std::exception& e) { return std::string(e.what()) == "fatal"; });
    EXPECT_TRUE(sync_wait(f.validate(1u)));
    EXPECT_FALSE(sync_wait(f.validate(2u)));
    EXPECT_THROW(sync_wait(f.reset(1u)), AsyncBoom);
    EXPECT_THROW(sync_wait(f.close(1u)), AsyncBoom);
    AsyncBoom fatal("fatal");
    AsyncBoom ok("meh");
    EXPECT_TRUE(f.is_fatal_error(fatal));
    EXPECT_FALSE(f.is_fatal_error(ok));
}

// --- pools/async_primitives.hpp: timer cancellation is skipped by fire_next_timer's loop ---

TEST(CoverageGapTest, CancelledTimerIsSkippedAndNextTimerFires) {
    // Two waiters, both parked with pending timers, with the first's deadline earlier so it
    // sits at the top of the timer min-heap. The first task is then destroyed WHILE STILL
    // PARKED (never resumed) by a third, always-ready task that runs before either timer could
    // fire — its ~WaitAwaiter cancels the still-pending timer. fire_next_timer must then pop
    // that cancelled entry, find it via `is_cancelled`, `continue`, and fire the second
    // waiter's timer instead.
    AsyncCondition cond;
    bool second_timed_out = false;

    Executor exec;
    Executor* prev = current_executor();
    current_executor() = &exec;

    auto first = std::make_unique<Task<void>>([&]() -> Task<void> {
        co_await cond.wait(std::optional<double>(1.0));
        co_return;
    }());
    exec.schedule(first->handle());

    Task<void> second = [&]() -> Task<void> {
        auto r = co_await cond.wait(std::optional<double>(2.0));
        second_timed_out = (r == AsyncCondition::WaitResult::TimedOut);
        co_return;
    }();
    exec.schedule(second.handle());

    // A ready (non-timer) task that destroys `first` while it's still parked, before the
    // executor ever needs to fall back to firing a timer.
    Task<void> canceller = [&]() -> Task<void> {
        first.reset();  // destroys first's Task -> cancels its still-pending timer
        co_return;
    }();
    exec.schedule(canceller.handle());

    exec.run_until([&] { return second.handle().done(); });
    current_executor() = prev;

    EXPECT_TRUE(second_timed_out);
}

// --- pools/async_primitives.hpp: Task<void> move-assignment destroys the prior handle ---

TEST(CoverageGapTest, TaskVoidMoveAssignDestroysPriorHandle) {
    auto out = std::make_shared<int>(0);
    Task<void> a = [out]() -> Task<void> {
        *out = 1;
        co_return;
    }();
    Task<void> b = [out]() -> Task<void> {
        *out = 2;
        co_return;
    }();
    a = std::move(b);  // destroys a's original handle before taking b's
    sync_wait(std::move(a));
    EXPECT_EQ(*out, 2);
}

// --- pools/async_primitives.hpp: Task<void>::await_resume rethrows through co_await ---

namespace {
Task<void> void_throws() {
    co_await std::suspend_never{};
    throw std::runtime_error("void boom");
}

Task<void> awaits_void_throw() {
    co_await void_throws();
    co_return;
}
}  // namespace

TEST(CoverageGapTest, VoidTaskExceptionPropagatesThroughAwait) {
    EXPECT_THROW(sync_wait(awaits_void_throw()), std::runtime_error);
}

// --- pools/async_primitives.hpp: AsyncCondition::unlink erases a specific waiter from a
// multi-waiter list (not just the front) when its Task is destroyed before notify. ---

TEST(CoverageGapTest, UnlinkRemovesDestroyedWaiterAmongMultiple) {
    AsyncCondition cond;
    bool b_woken = false;

    Executor exec;
    Executor* prev = current_executor();
    current_executor() = &exec;

    Task<void> b = [&]() -> Task<void> {
        auto r = co_await cond.wait(std::nullopt);
        b_woken = (r == AsyncCondition::WaitResult::Notified);
        co_return;
    }();
    exec.schedule(b.handle());
    exec.run_until([&] { return b.handle().done(); });  // b parks, linked second

    {
        Task<void> a = [&]() -> Task<void> {
            co_await cond.wait(std::nullopt);
            co_return;
        }();
        exec.schedule(a.handle());
        exec.run_until([&] { return a.handle().done(); });  // a parks, linked first... but we
        // actually want a destroyed while b is still linked; destroy it now mid-wait.
    }
    // a destroyed above -> unlink(a) must search past the list (b was linked before a's
    // destruction reordered nothing) and erase a's entry specifically.

    cond.notify_one();
    exec.run_until([&] { return b.handle().done(); });
    current_executor() = prev;

    EXPECT_TRUE(b_woken);
}

// --- sync + async pools: a factory that throws a non-std::exception hits the generic catch(...)
// fallback ("unknown error") in create_with_retry and the events_.safe rethrow fallback. ---

TEST(CoverageGapTest, SyncCreateThrowsNonStdExceptionHitsUnknownErrorFallback) {
    Harness h;
    auto factory = std::make_shared<FnFactory<Conn>>([]() -> Conn { throw 42; });
    PoolConfig cfg = plain(2);
    cfg.retry.max_attempts = 1;
    ConnectionPool<Conn> pool(factory, cfg, PoolOptions<Conn>{});
    EXPECT_THROW(pool.acquire(Timeout::unset()), ConnectionCreateError);
}

TEST(CoverageGapTest, AsyncCreateThrowsNonStdExceptionHitsUnknownErrorFallback) {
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

TEST(CoverageGapTest, AsyncValidateThrowsNonStdExceptionTreatedUnhealthy) {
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

TEST(CoverageGapTest, AsyncCloseThrowsNonStdExceptionIsLoggedAndSwallowed) {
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

TEST(CoverageGapTest, AsyncRetryBackoffUnderRealClockUsesTimer) {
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

// --- sync pool: with_connection's void-return path propagates an exception thrown by the body
// (not by acquire), hitting the `catch (...) { release(...); throw; }` branch. ---

TEST(CoverageGapTest, WithConnectionVoidBodySucceedsAndReleases) {
    Harness h;
    auto pool = h.pool(plain(5));
    pool.with_connection(Timeout::unset(), [](const Conn&) -> void {});  // void success path
    EXPECT_EQ(pool.stats().released, 1u);
}

TEST(CoverageGapTest, WithConnectionVoidBodyThrowReleasesAndRethrows) {
    Harness h;
    auto pool = h.pool(plain(5));
    EXPECT_THROW(pool.with_connection(Timeout::unset(),
                                      [](const Conn&) -> void { throw std::runtime_error("boom"); }),
                 std::runtime_error);
    // the connection was released back, not leaked as still checked out
    EXPECT_EQ(pool.stats().released, 1u);
    Conn a = pool.acquire(Timeout::unset());
    pool.release(a);
}

// --- sync pool: with_connection's non-void-return path also propagates an exception thrown by
// the body, hitting its own `catch (...) { release(...); throw; }` branch (a distinct template
// instantiation from the void overload above). ---

TEST(CoverageGapTest, WithConnectionNonVoidBodyThrowReleasesAndRethrows) {
    Harness h;
    auto pool = h.pool(plain(5));
    EXPECT_THROW(pool.with_connection(Timeout::unset(),
                                      [](const Conn&) -> int { throw std::runtime_error("boom"); }),
                 std::runtime_error);
    EXPECT_EQ(pool.stats().released, 1u);
}

// --- async pool: the same duplicate-vs-idle collision as the sync test above, but driven on the
// single-threaded cooperative executor. A local factory's create() blocks on an AsyncCondition
// with no deadline (so no executor timer can preempt it, unlike AsyncTestFactory's gate) until
// the test calls notify: force both creates to return the same id, park the second acquire's
// create() on that condition, release the first connection to idle, then wake the condition so
// the second create's id collides with the now-idle connection. ---

TEST(CoverageGapTest, AsyncDuplicateAgainstIdleListRejected) {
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

// --- sync pool: a freshly created connection colliding with one sitting in the idle list (not
// just checked_out) hits the duplicate-vs-idle branch. A gated factory lets a second create run
// concurrently with a release that parks the same id into idle. ---

TEST(CoverageGapTest, DuplicateAgainstIdleListRejected) {
    auto gate_mu = std::make_shared<std::mutex>();
    auto gate_cv = std::make_shared<std::condition_variable>();
    auto release_parked = std::make_shared<bool>(false);
    auto allow_create = std::make_shared<bool>(false);

    // Both creates return the same fixed id, modelling a buggy factory that reuses identity.
    auto factory = std::make_shared<FnFactory<Conn>>(
        [gate_mu, gate_cv, release_parked, allow_create]() -> Conn {
            std::unique_lock<std::mutex> lock(*gate_mu);
            // The *second* create (the racer) waits until the first connection is parked idle.
            if (!*allow_create) {
                gate_cv->wait(lock, [&] { return *allow_create; });
            }
            return Conn(1);
        });

    PoolConfig cfg = plain(2);
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    ConnectionPool<Conn> pool(factory, cfg, PoolOptions<Conn>{});

    // First acquire: allow its create to proceed immediately (allow_create starts false, so set
    // it true, create #1, then flip back false to gate the second create).
    {
        std::lock_guard<std::mutex> lock(*gate_mu);
        *allow_create = true;
    }
    gate_cv->notify_all();
    Conn a = pool.acquire(Timeout::unset());
    {
        std::lock_guard<std::mutex> lock(*gate_mu);
        *allow_create = false;
    }

    // Start a second acquire on another thread: it reserves a slot and blocks inside create()
    // on the gate.
    std::thread racer([&] {
        try {
            pool.acquire(Timeout::unset());
        } catch (const ConnectionCreateError&) {
            // expected: duplicate vs. idle
        }
    });
    // Give the racer time to reserve its slot and block inside create().
    std::this_thread::sleep_for(std::chrono::milliseconds(30));

    // Release `a` (id=1) back to idle while the racer is still blocked in create().
    pool.release(a);

    // Now let the racer's create() return — also id=1 — colliding with the idle entry.
    {
        std::lock_guard<std::mutex> lock(*gate_mu);
        *allow_create = true;
    }
    gate_cv->notify_all();
    racer.join();

    // The idle connection (id=1) must still be there; the racer's duplicate was rejected and its
    // slot freed rather than corrupting the pool.
    EXPECT_EQ(pool.stats().idle, 1u);
}

// --- sync pool: close_conn()'s generic catch(...) fallback ("panic closing") fires when
// factory.close() throws something that is not a std::exception. ---

TEST(CoverageGapTest, SyncCloseThrowsNonStdExceptionHitsPanicClosingFallback) {
    Harness h;
    auto factory = std::make_shared<FnFactory<Conn>>([]() -> Conn { return Conn(1); });
    factory->with_close([](const Conn&) { throw 7; });
    PoolConfig cfg = plain(2);
    ConnectionPool<Conn> pool(factory, cfg, PoolOptions<Conn>{});
    Conn a = pool.acquire(Timeout::unset());
    pool.discard(a);  // close() throws non-std::exception -> caught + logged, not propagated
    EXPECT_EQ(pool.stats().closed, 1u);
}
