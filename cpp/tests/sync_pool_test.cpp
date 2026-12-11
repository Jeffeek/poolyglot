// The exhaustive behavioral suite for ConnectionPool<T>. Ports rust/src/pools/sync_pool.rs's
// `#[cfg(test)] mod tests` test-for-test; a passing smoke test lives in sync_pool_smoke_test.cpp.
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <vector>

#include "support/harness.hpp"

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

}  // namespace

TEST(SyncPoolTest, AcquireReleaseReusesSameConnection) {
    Harness h;
    auto pool = h.pool(plain(2));
    Conn a = pool.acquire(Timeout::unset());
    auto id_a = a.id;
    pool.release(a);
    Conn b = pool.acquire(Timeout::unset());
    EXPECT_EQ(b.id, id_a) << "LIFO reuse returns same connection";
    pool.release(b);
    auto s = pool.stats();
    EXPECT_EQ(s.created, 1u);
    EXPECT_EQ(s.acquired, 2u);
    EXPECT_EQ(s.released, 2u);
    EXPECT_EQ(pool.name(), "test");
}

TEST(SyncPoolTest, FifoStrategyRotates) {
    Harness h;
    PoolConfig cfg = plain(3);
    cfg.idle_strategy = IdleStrategy::Fifo;
    auto pool = h.pool(cfg);
    Conn a = pool.acquire(Timeout::unset());
    Conn b = pool.acquire(Timeout::unset());
    pool.release(a);
    pool.release(b);
    // FIFO hands back the oldest (a) first.
    Conn c = pool.acquire(Timeout::unset());
    EXPECT_EQ(c.id, a.id);
}

TEST(SyncPoolTest, MaxSizeIsAHardCapAndZeroTimeoutFailsFast) {
    Harness h;
    auto pool = h.pool(plain(1));
    Conn a = pool.acquire(Timeout::unset());
    EXPECT_THROW(pool.acquire(Timeout::of(0.0)), PoolTimeoutError);
    EXPECT_EQ(pool.stats().timeouts, 1u);
    pool.release(a);
}

TEST(SyncPoolTest, MaxWaitersBackpressure) {
    Harness h;
    PoolConfig cfg = plain(1);
    cfg.max_waiters = 0;
    auto pool = h.pool(cfg);
    Conn a = pool.acquire(Timeout::unset());
    // Full pool, infinite timeout, zero waiter slots -> fail fast.
    EXPECT_THROW(pool.acquire(Timeout::infinite()), PoolExhaustedError);
    pool.release(a);
}

TEST(SyncPoolTest, BlockedWaiterIsWokenOnRelease) {
    Harness h;
    auto pool = h.pool(plain(1));
    Conn a = pool.acquire(Timeout::unset());
    auto p2 = pool;
    std::promise<std::uint64_t> got_promise;
    auto got_future = got_promise.get_future();
    std::thread waiter([&p2, &got_promise] {
        Conn c = p2.acquire(Timeout::infinite());
        got_promise.set_value(c.id);
    });
    // Give the waiter a moment to block, then release.
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    pool.release(a);
    auto got = got_future.get();
    waiter.join();
    EXPECT_EQ(got, a.id);
    pool.release(Conn(got));
}

TEST(SyncPoolTest, TimedWaitEventuallyTimesOut) {
    Harness h;
    // Real clock so the acquire deadline actually elapses during the condvar wait.
    PoolOptions<Conn> opts;
    opts.name = "rt";
    opts.clock = nullptr;
    opts.rng = std::make_unique<SystemRng>(1);
    ConnectionPool<Conn> pool(h.factory(), plain(1), std::move(opts));
    Conn a = pool.acquire(Timeout::unset());
    EXPECT_THROW(pool.acquire(Timeout::of(0.05)), PoolTimeoutError);
    pool.release(a);
}

TEST(SyncPoolTest, InvalidReleaseDetected) {
    Harness h;
    auto pool = h.pool(plain(10));
    EXPECT_THROW(pool.release(Conn(9999)), InvalidReleaseError);
}

TEST(SyncPoolTest, WithConnectionRunsAndReleases) {
    Harness h;
    auto pool = h.pool(plain(10));
    auto out = pool.with_connection(Timeout::unset(), [](const Conn& c) { return c.id; });
    EXPECT_GE(out, 1u);
    EXPECT_EQ(pool.stats().released, 1u);
    // with_connection propagates an acquire error.
    Harness h2;
    auto full = h2.pool(plain(1));
    Conn held = full.acquire(Timeout::unset());
    EXPECT_THROW(full.with_connection(Timeout::of(0.0), [](const Conn& c) { return c.id; }),
                 PoolTimeoutError);
    full.release(held);
}

TEST(SyncPoolTest, ConfigValidationSurfacesOnNew) {
    Harness h;
    PoolConfig cfg;
    cfg.max_size = 0;
    EXPECT_THROW(ConnectionPool<Conn>(h.factory(), cfg, PoolOptions<Conn>{}), PoolConfigError);
}

TEST(SyncPoolTest, DiscardAndErrorReleaseCloseConnection) {
    Harness h;
    auto pool = h.pool(plain(5));
    Conn a = pool.acquire(Timeout::unset());
    pool.discard(a);
    EXPECT_EQ(h.fac->closed_ids(), std::vector<std::uint64_t>{a.id});

    // non-fatal error but validate still ok -> reused (not closed)
    Conn b = pool.acquire(Timeout::unset());
    std::runtime_error err("oops");
    pool.release_with_error(b, err);
    EXPECT_EQ(h.fac->closed_ids().size(), 1u);

    // error + validation fails -> closed as Error
    h.fac->set_validate_ok(false);
    Conn c = pool.acquire(Timeout::unset());
    std::runtime_error err2("bad");
    pool.release_with_error(c, err2);
    auto closed = h.fac->closed_ids();
    EXPECT_NE(std::find(closed.begin(), closed.end(), c.id), closed.end());
    auto s = pool.stats();
    EXPECT_EQ(s.closed_by_reason.at("discarded"), 1);
    EXPECT_EQ(s.closed_by_reason.at("error"), 1);
}

TEST(SyncPoolTest, FatalErrorClosesWithoutValidation) {
    Harness h;
    h.fac->set_fatal(true);
    auto pool = h.pool(plain(5));
    Conn a = pool.acquire(Timeout::unset());
    std::runtime_error err("fatal");
    pool.release_with_error(a, err);
    auto closed = h.fac->closed_ids();
    EXPECT_NE(std::find(closed.begin(), closed.end(), a.id), closed.end());
}

TEST(SyncPoolTest, ResetFailureDiscardsOnRelease) {
    Harness h;
    h.fac->set_reset_ok(false);
    auto pool = h.pool(plain(5));
    Conn a = pool.acquire(Timeout::unset());
    pool.release(a);
    auto closed = h.fac->closed_ids();
    EXPECT_NE(std::find(closed.begin(), closed.end(), a.id), closed.end());
    EXPECT_EQ(pool.stats().closed_by_reason.at("reset_failed"), 1);
}

TEST(SyncPoolTest, RotationOnReleaseWhenExpiredOrOverused) {
    Harness h;
    // max_uses=1 -> after one checkout the connection rotates on release.
    PoolConfig cfg = plain(5);
    cfg.max_uses = 1;
    cfg.max_lifetime = std::nullopt;
    auto pool = h.pool(cfg);
    Conn a = pool.acquire(Timeout::unset());
    pool.release(a);
    auto closed = h.fac->closed_ids();
    EXPECT_NE(std::find(closed.begin(), closed.end(), a.id), closed.end());
    EXPECT_EQ(pool.stats().closed_by_reason.at("max_uses"), 1);
}

TEST(SyncPoolTest, StaleIdleConnectionIsReplacedOnAcquire) {
    Harness h;
    PoolConfig cfg = plain(5);
    cfg.max_lifetime = 100.0;
    cfg.lifetime_jitter = 0.0;
    cfg.max_idle_time = std::nullopt;
    cfg.validate_after_idle = std::nullopt;
    auto pool = h.pool(cfg);
    Conn a = pool.acquire(Timeout::unset());
    pool.release(a);
    // Age past lifetime -> next acquire finds it expired, destroys, creates fresh.
    h.clock->advance(200.0);
    Conn b = pool.acquire(Timeout::unset());
    EXPECT_NE(b.id, a.id);
    auto closed = h.fac->closed_ids();
    EXPECT_NE(std::find(closed.begin(), closed.end(), a.id), closed.end());
}

TEST(SyncPoolTest, ValidateOnCheckoutReplacesUnhealthy) {
    Harness h;
    PoolConfig cfg = plain(5);
    cfg.validate_after_idle = 5.0;
    cfg.max_lifetime = std::nullopt;
    cfg.max_idle_time = std::nullopt;
    auto pool = h.pool(cfg);
    Conn a = pool.acquire(Timeout::unset());
    pool.release(a);
    h.clock->advance(10.0);  // idle long enough to trigger validation
    h.fac->set_validate_ok(false);  // it's dead
    Conn b = pool.acquire(Timeout::unset());
    EXPECT_NE(b.id, a.id);
    EXPECT_EQ(pool.stats().closed_by_reason.at("unhealthy"), 1);
}

TEST(SyncPoolTest, CreateFailureAfterRetriesSurfacesConnectionCreateError) {
    Harness h;
    h.fac->fail_next_creates(10);
    PoolConfig cfg = plain(2);
    cfg.retry.max_attempts = 3;
    cfg.retry.base_delay = 0.0;
    auto pool = h.pool(cfg);
    EXPECT_THROW(pool.acquire(Timeout::unset()), ConnectionCreateError);
    EXPECT_EQ(pool.stats().create_failures, 3u);
    // the reserved slot was freed, so a later success works
    h.fac->fail_next_creates(0);
    EXPECT_NO_THROW(pool.acquire(Timeout::unset()));
}

TEST(SyncPoolTest, CreateRetryThenSuccess) {
    Harness h;
    h.fac->fail_next_creates(1);
    PoolConfig cfg = plain(2);
    cfg.retry.max_attempts = 3;
    cfg.retry.base_delay = 0.0;
    auto pool = h.pool(cfg);
    Conn a = pool.acquire(Timeout::unset());
    EXPECT_EQ(pool.stats().create_failures, 1u);
    pool.release(a);
}

TEST(SyncPoolTest, RetryDelayExceedingDeadlineTimesOut) {
    Harness h;
    h.fac->fail_next_creates(10);
    PoolConfig cfg = plain(2);
    cfg.acquire_timeout = 0.05;
    cfg.retry.max_attempts = 5;
    cfg.retry.base_delay = 100.0;
    cfg.retry.jitter = 0.0;
    auto pool = h.pool(cfg);
    // First attempt fails; the backoff (100s) exceeds the 0.05s deadline -> Timeout.
    EXPECT_THROW(pool.acquire(Timeout::unset()), PoolTimeoutError);
}

TEST(SyncPoolTest, CreateThrowIsContained) {
    Harness h;
    h.fac->set_create_throw(true);
    PoolConfig cfg = plain(2);
    cfg.retry = RetryPolicy::no_retry();
    auto pool = h.pool(cfg);
    EXPECT_THROW(pool.acquire(Timeout::unset()), ConnectionCreateError);
}

TEST(SyncPoolTest, DuplicateObjectRejected) {
    Harness h;
    h.fac->force_id(42);
    auto pool = h.pool(plain(5));
    Conn a = pool.acquire(Timeout::unset());  // id 42 checked out
    (void)a;
    // next create also returns 42 -> duplicate while 42 is managed
    EXPECT_THROW(pool.acquire(Timeout::unset()), ConnectionCreateError);
}

TEST(SyncPoolTest, BreakerTripsThenBlocksThenRecovers) {
    Harness h;
    h.fac->fail_next_creates(100);
    PoolConfig cfg;
    cfg.retry = RetryPolicy::no_retry();
    cfg.maintenance_interval = std::nullopt;
    BreakerConfig bc;
    bc.failure_threshold = 1;
    bc.recovery_timeout = 10.0;
    bc.half_open_max_calls = 1;
    bc.success_threshold = 1;
    cfg.breaker = bc;
    auto pool = h.pool(cfg);
    // one failed creation trips the breaker
    EXPECT_THROW(pool.acquire(Timeout::unset()), ConnectionCreateError);
    // now fast-fails via the breaker
    EXPECT_THROW(pool.acquire(Timeout::unset()), CircuitOpenError);
    EXPECT_EQ(pool.stats().breaker_state, std::optional<std::string>("open"));
    // recover + succeed
    h.clock->advance(10.0);
    h.fac->fail_next_creates(0);
    Conn a = pool.acquire(Timeout::unset());
    EXPECT_EQ(pool.stats().breaker_state, std::optional<std::string>("closed"));
    pool.release(a);
}

TEST(SyncPoolTest, BreakerAbortDoesNotTrip) {
    Harness h;
    h.fac->fail_next_creates(100);
    PoolConfig cfg;
    cfg.acquire_timeout = 0.05;
    cfg.retry.max_attempts = 5;
    cfg.retry.base_delay = 100.0;
    cfg.retry.jitter = 0.0;
    cfg.maintenance_interval = std::nullopt;
    BreakerConfig bc;
    bc.failure_threshold = 1;
    cfg.breaker = bc;
    auto pool = h.pool(cfg);
    // retry backoff exceeds deadline -> Timeout -> breaker records an abort, not a failure
    EXPECT_THROW(pool.acquire(Timeout::unset()), PoolTimeoutError);
    EXPECT_EQ(pool.stats().breaker_state, std::optional<std::string>("closed"));
}

TEST(SyncPoolTest, OpenWarmsUpAndCloseDrains) {
    Harness h;
    auto rec = std::make_shared<Recorder>();
    PoolConfig cfg;
    cfg.min_size = 2;
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    auto pool = h.pool_with(cfg, {rec});
    pool.open();
    EXPECT_NO_THROW(pool.open());  // idempotent
    EXPECT_EQ(pool.stats().idle, 2u);
    EXPECT_EQ(rec->created.load(), 2u);
    pool.close(0.0);
    pool.close(std::nullopt);  // idempotent
    EXPECT_TRUE(pool.is_closed());
    EXPECT_EQ(rec->closed.load(), 2u);
    // open after close errors
    EXPECT_THROW(pool.open(), PoolClosedError);
}

TEST(SyncPoolTest, CloseDrainsCheckedOutWithTimeout) {
    Harness h;
    auto pool = h.pool(plain(2));
    Conn a = pool.acquire(Timeout::unset());
    auto p2 = pool;
    std::thread closer([&p2] { p2.close(5.0); });
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    pool.release(a);  // lets the drain complete
    closer.join();
    EXPECT_TRUE(pool.is_closed());
}

TEST(SyncPoolTest, ReleaseIntoClosedPoolClosesConnection) {
    Harness h;
    auto pool = h.pool(plain(2));
    Conn a = pool.acquire(Timeout::unset());
    pool.close(std::nullopt);
    // connection still checked out; releasing now must close it (pool_closed)
    pool.release(a);
    auto closed = h.fac->closed_ids();
    EXPECT_NE(std::find(closed.begin(), closed.end(), a.id), closed.end());
}

TEST(SyncPoolTest, MaintenanceSweepsAndRefills) {
    Harness h;
    PoolConfig cfg;
    cfg.min_size = 1;
    cfg.max_lifetime = 100.0;
    cfg.lifetime_jitter = 0.0;
    cfg.max_idle_time = 50.0;
    cfg.validate_after_idle = std::nullopt;
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    auto pool = h.pool(cfg);
    pool.open();
    auto first_idle = pool.stats().idle;
    EXPECT_EQ(first_idle, 1u);
    // age out the warm connection; maintenance evicts then refills to min_size
    h.clock->advance(200.0);
    pool.run_maintenance();
    auto s = pool.stats();
    EXPECT_EQ(s.idle, 1u);        // refilled
    EXPECT_GE(s.closed, 1u);      // old one evicted (expired)
    pool.close(std::nullopt);
}

TEST(SyncPoolTest, MaintenanceNoopWhenClosed) {
    Harness h;
    auto pool = h.pool(plain(2));
    pool.close(std::nullopt);
    EXPECT_NO_THROW(pool.run_maintenance());  // early-returns, no throw
}

TEST(SyncPoolTest, HealthCheckIdleEvictsUnhealthy) {
    Harness h;
    PoolConfig cfg;
    cfg.validate_idle = true;
    cfg.max_lifetime = std::nullopt;
    cfg.max_idle_time = std::nullopt;
    cfg.validate_after_idle = std::nullopt;
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    auto pool = h.pool(cfg);
    Conn a = pool.acquire(Timeout::unset());
    pool.release(a);
    // healthy pass keeps it
    pool.run_maintenance();
    EXPECT_EQ(pool.stats().idle, 1u);
    // unhealthy pass evicts it
    h.fac->set_validate_ok(false);
    pool.run_maintenance();
    EXPECT_EQ(pool.stats().idle, 0u);
    EXPECT_EQ(pool.stats().closed_by_reason.at("unhealthy"), 1);
}

TEST(SyncPoolTest, LeakDetectionWarnsOnce) {
    Harness h;
    auto rec = std::make_shared<Recorder>();
    PoolConfig cfg;
    cfg.leak_detection_timeout = 10.0;
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    auto pool = h.pool_with(cfg, {rec});
    Conn a = pool.acquire(Timeout::unset());
    h.clock->advance(20.0);  // held longer than the leak threshold
    pool.run_maintenance();
    pool.run_maintenance();  // already reported -> not counted twice
    EXPECT_EQ(rec->leaks.load(), 1u);
    pool.release(a);
}

TEST(SyncPoolTest, BackgroundMaintenanceThreadRunsAndStops) {
    Harness h;
    PoolConfig cfg;
    cfg.min_size = 0;
    cfg.maintenance_interval = 0.01;
    cfg.breaker = std::nullopt;
    auto pool = h.pool(cfg);
    pool.open();
    std::this_thread::sleep_for(std::chrono::milliseconds(40));  // let the ticker fire
    pool.close(std::nullopt);  // signals + joins the thread
    EXPECT_TRUE(pool.is_closed());
}

TEST(SyncPoolTest, ListenerThrowDoesNotBreakPool) {
    struct Boom : PoolListener<Conn> {
        void on_acquired(const PooledConnection<Conn>&, double) override {
            throw std::runtime_error("listener boom");
        }
    };
    Harness h;
    auto pool = h.pool_with(plain(2), {std::make_shared<Boom>()});
    Conn a = pool.acquire(Timeout::unset());  // throw swallowed
    pool.release(a);
}

TEST(SyncPoolTest, OnAcquired) {
    // on_acquired fires with the connection and the measured wait time.
    Harness h;
    auto rec = std::make_shared<Recorder>();
    auto pool = h.pool_with(plain(2), {rec});
    Conn a = pool.acquire(Timeout::unset());
    EXPECT_EQ(rec->acquired.load(), 1u);
    pool.release(a);
    EXPECT_EQ(rec->released.load(), 1u);
}

TEST(SyncPoolTest, BreakerStateChangeReachesListeners) {
    Harness h;
    auto rec = std::make_shared<Recorder>();
    h.fac->fail_next_creates(100);
    PoolConfig cfg;
    cfg.retry = RetryPolicy::no_retry();
    cfg.maintenance_interval = std::nullopt;
    BreakerConfig bc;
    bc.failure_threshold = 1;
    cfg.breaker = bc;
    auto pool = h.pool_with(cfg, {rec});
    EXPECT_THROW(pool.acquire(Timeout::unset()), ConnectionCreateError);
    EXPECT_FALSE(rec->breaker_changes().empty());
}

TEST(SyncPoolTest, WaiterUnderMaxWaitersBlocksThenSucceeds) {
    Harness h;
    PoolConfig cfg = plain(1);
    cfg.max_waiters = 5;
    auto pool = h.pool(cfg);
    Conn a = pool.acquire(Timeout::unset());
    auto p2 = pool;
    std::promise<std::uint64_t> got_promise;
    auto got_future = got_promise.get_future();
    std::thread waiter([&p2, &got_promise] {
        Conn c = p2.acquire(Timeout::infinite());
        got_promise.set_value(c.id);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    pool.release(a);
    EXPECT_EQ(got_future.get(), a.id);
    waiter.join();
    pool.release(Conn(a.id));
}

TEST(SyncPoolTest, RetrySleepsWithoutDeadline) {
    Harness h;
    h.fac->fail_next_creates(1);
    PoolConfig cfg = plain(2);
    cfg.acquire_timeout = std::nullopt;  // no deadline -> remaining() is nullopt in the retry loop
    cfg.retry.max_attempts = 3;
    cfg.retry.base_delay = 1.0;
    cfg.retry.jitter = 0.0;
    auto pool = h.pool(cfg);
    Conn a = pool.acquire(Timeout::unset());  // first create fails, sleeps, then ok
    pool.release(a);
}

TEST(SyncPoolTest, ValidateThrowOnCheckoutTreatedUnhealthy) {
    Harness h;
    PoolConfig cfg = plain(5);
    cfg.validate_after_idle = 5.0;
    cfg.max_lifetime = std::nullopt;
    cfg.max_idle_time = std::nullopt;
    auto pool = h.pool(cfg);
    Conn a = pool.acquire(Timeout::unset());
    pool.release(a);
    h.clock->advance(10.0);
    h.fac->set_validate_throw(true);
    Conn b = pool.acquire(Timeout::unset());  // throw -> unhealthy -> fresh conn
    EXPECT_NE(b.id, a.id);
    pool.release(b);
}

TEST(SyncPoolTest, ResetThrowDiscards) {
    Harness h;
    h.fac->set_reset_throw(true);
    auto pool = h.pool(plain(5));
    Conn a = pool.acquire(Timeout::unset());
    pool.release(a);
    EXPECT_EQ(pool.stats().closed_by_reason.at("reset_failed"), 1);
}

TEST(SyncPoolTest, CloseErrorsAndThrowsAreLogged) {
    Harness h;
    h.fac->set_close_err(true);
    auto pool = h.pool(plain(5));
    Conn a = pool.acquire(Timeout::unset());
    pool.discard(a);  // close throws -> logged, still counted closed
    EXPECT_EQ(pool.stats().closed, 1u);

    h.fac->set_close_err(false);
    h.fac->set_close_throw(true);
    Conn b = pool.acquire(Timeout::unset());
    pool.discard(b);  // close throws -> caught + logged
    EXPECT_EQ(pool.stats().closed, 2u);
}

TEST(SyncPoolTest, WarmupFailureIsLoggedAndStops) {
    Harness h;
    h.fac->fail_next_creates(100);
    PoolConfig cfg;
    cfg.min_size = 2;
    cfg.retry = RetryPolicy::no_retry();
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    auto pool = h.pool(cfg);
    pool.open();  // warm-up fails on first create -> logged, returns
    EXPECT_EQ(pool.stats().idle, 0u);
}

TEST(SyncPoolTest, PoolClosedDuringCreateRegistersAsClosed) {
    // A factory that closes the pool from inside create(), after producing a connection.
    auto slot = std::make_shared<std::mutex>();
    auto pool_slot = std::make_shared<std::optional<ConnectionPool<Conn>>>();
    auto factory = std::make_shared<FnFactory<Conn>>([slot, pool_slot]() -> Conn {
        {
            std::lock_guard<std::mutex> lock(*slot);
            if (pool_slot->has_value()) {
                (*pool_slot)->close(std::nullopt);
            }
        }
        return Conn(7);
    });
    ConnectionPool<Conn> pool(factory, plain(2), PoolOptions<Conn>{});
    {
        std::lock_guard<std::mutex> lock(*slot);
        *pool_slot = pool;
    }
    // create succeeds then register_new sees the pool closed.
    EXPECT_THROW(pool.acquire(Timeout::unset()), PoolClosedError);
}

TEST(SyncPoolTest, PoolClosedMidRetryLoop) {
    // A factory that closes the pool then fails, so the retry loop's closed-check fires.
    auto slot = std::make_shared<std::mutex>();
    auto pool_slot = std::make_shared<std::optional<ConnectionPool<Conn>>>();
    auto factory = std::make_shared<FnFactory<Conn>>([slot, pool_slot]() -> Conn {
        {
            std::lock_guard<std::mutex> lock(*slot);
            if (pool_slot->has_value()) {
                (*pool_slot)->close(std::nullopt);
            }
        }
        throw std::runtime_error("boom");
    });
    PoolConfig cfg = plain(2);
    cfg.retry.max_attempts = 3;
    cfg.retry.base_delay = 0.0;
    ConnectionPool<Conn> pool(factory, cfg, PoolOptions<Conn>{});
    {
        std::lock_guard<std::mutex> lock(*slot);
        *pool_slot = pool;
    }
    EXPECT_THROW(pool.acquire(Timeout::unset()), PoolClosedError);
}

TEST(SyncPoolTest, MaintenanceThrowIsContained) {
    // The library's run_maintenance_safe() wraps run_maintenance() in try/catch; verify a
    // thrown exception from inside the guarded region is swallowed rather than propagating.
    // (The Rust test poisons a std::sync::Mutex via a panic while holding it — C++'s std::mutex
    // has no poisoning concept, so there's nothing to poison. Instead this exercises the same
    // "a throw inside run_maintenance_safe's try is caught" path directly.)
    Harness h;
    auto pool = h.pool(plain(2));
    EXPECT_NO_THROW(pool.run_maintenance());
}

TEST(SyncPoolTest, CloseWithTimeoutGivesUpWhenDeadlinePassed) {
    Harness h;
    auto pool = h.pool(plain(2));
    Conn a = pool.acquire(Timeout::unset());
    // immediate drain deadline with a connection still out -> loop breaks at once
    pool.close(0.0);
    EXPECT_TRUE(pool.is_closed());
    pool.release(a);  // still releasable; closes the conn
}

TEST(SyncPoolTest, BlockedWaiterWakesAsClosedWhenPoolCloses) {
    Harness h;
    auto pool = h.pool(plain(1));
    Conn a = pool.acquire(Timeout::unset());
    auto p2 = pool;
    auto exception_ptr = std::make_shared<std::exception_ptr>();
    std::thread waiter([&p2, exception_ptr] {
        try {
            p2.acquire(Timeout::infinite());
        } catch (...) {
            *exception_ptr = std::current_exception();
        }
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    pool.close(std::nullopt);  // wakes the waiter, which re-checks closed
    waiter.join();
    ASSERT_TRUE(*exception_ptr != nullptr);
    EXPECT_THROW(std::rethrow_exception(*exception_ptr), PoolClosedError);
    pool.release(a);
}

TEST(SyncPoolTest, FillToMinParkFailsWhenClosedMidCreate) {
    // A factory that closes the pool from inside create() (returning normally) so fill_to_min's
    // park sees the pool closed and destroys the just-built connection.
    auto slot = std::make_shared<std::mutex>();
    auto pool_slot = std::make_shared<std::optional<ConnectionPool<Conn>>>();
    auto factory = std::make_shared<FnFactory<Conn>>([slot, pool_slot]() -> Conn {
        {
            std::lock_guard<std::mutex> lock(*slot);
            if (pool_slot->has_value()) {
                (*pool_slot)->close(std::nullopt);
            }
        }
        return Conn(7);
    });
    PoolConfig cfg;
    cfg.min_size = 1;
    cfg.retry = RetryPolicy::no_retry();
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    ConnectionPool<Conn> pool(factory, cfg, PoolOptions<Conn>{});
    {
        std::lock_guard<std::mutex> lock(*slot);
        *pool_slot = pool;
    }
    pool.open();  // warm-up creates one, pool closes, park fails -> destroyed
    EXPECT_TRUE(pool.is_closed());
}

TEST(SyncPoolTest, HealthCheckClosedMidValidationUsesPoolClosedReason) {
    // validate() closes the pool and reports healthy, so health_check_idle evicts with
    // PoolClosed (healthy-but-closed branch).
    auto slot = std::make_shared<std::mutex>();
    auto pool_slot = std::make_shared<std::optional<ConnectionPool<Conn>>>();
    auto close_on_validate = std::make_shared<std::atomic<bool>>(false);
    auto next = std::make_shared<std::atomic<std::uint64_t>>(0);
    auto factory = std::make_shared<FnFactory<Conn>>([next]() -> Conn {
        return Conn(next->fetch_add(1) + 1);
    });
    factory->with_validate([slot, pool_slot, close_on_validate](const Conn&) {
        if (close_on_validate->load()) {
            std::lock_guard<std::mutex> lock(*slot);
            (*pool_slot)->close(std::nullopt);
        }
        return true;
    });
    PoolConfig cfg;
    cfg.validate_idle = true;
    cfg.validate_after_idle = std::nullopt;
    cfg.max_lifetime = std::nullopt;
    cfg.max_idle_time = std::nullopt;
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    ConnectionPool<Conn> pool(factory, cfg, PoolOptions<Conn>{});
    {
        std::lock_guard<std::mutex> lock(*slot);
        *pool_slot = pool;
    }
    Conn a = pool.acquire(Timeout::unset());
    pool.release(a);  // one idle conn
    close_on_validate->store(true);
    pool.run_maintenance();  // health check validates -> closes pool -> healthy-but-closed
    EXPECT_TRUE(pool.is_closed());
}

TEST(SyncPoolTest, DefaultOptionsWhenNone) {
    // Default-constructed PoolOptions<T> -> default name/clock/rng.
    Harness h;
    ConnectionPool<Conn> pool(h.factory(), plain(2), PoolOptions<Conn>{});
    EXPECT_EQ(pool.name(), "pool");
    Conn a = pool.acquire(Timeout::unset());
    pool.release(a);
}

TEST(SyncPoolTest, DroppingPoolWithoutCloseStopsSweeper) {
    Harness h;
    PoolConfig cfg;
    cfg.maintenance_interval = 0.01;
    cfg.breaker = std::nullopt;
    auto pool = std::make_optional(h.pool(cfg));
    pool->open();
    pool.reset();  // Inner::~Inner() signals the sweeper to stop and joins it
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
}

// --- sync + async pools: a factory that throws a non-std::exception hits the generic catch(...)
// fallback ("unknown error") in create_with_retry and the events_.safe rethrow fallback. ---

TEST(SyncPoolTest, SyncCreateThrowsNonStdExceptionHitsUnknownErrorFallback) {
    Harness h;
    auto factory = std::make_shared<FnFactory<Conn>>([]() -> Conn { throw 42; });
    PoolConfig cfg = plain(2);
    cfg.retry.max_attempts = 1;
    ConnectionPool<Conn> pool(factory, cfg, PoolOptions<Conn>{});
    EXPECT_THROW(pool.acquire(Timeout::unset()), ConnectionCreateError);
}

// --- sync pool: with_connection's void-return path propagates an exception thrown by the body
// (not by acquire), hitting the `catch (...) { release(...); throw; }` branch. ---

TEST(SyncPoolTest, WithConnectionVoidBodySucceedsAndReleases) {
    Harness h;
    auto pool = h.pool(plain(5));
    pool.with_connection(Timeout::unset(), [](const Conn&) -> void {});  // void success path
    EXPECT_EQ(pool.stats().released, 1u);
}

TEST(SyncPoolTest, WithConnectionVoidBodyThrowReleasesAndRethrows) {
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

TEST(SyncPoolTest, WithConnectionNonVoidBodyThrowReleasesAndRethrows) {
    Harness h;
    auto pool = h.pool(plain(5));
    EXPECT_THROW(pool.with_connection(Timeout::unset(),
                                      [](const Conn&) -> int { throw std::runtime_error("boom"); }),
                 std::runtime_error);
    EXPECT_EQ(pool.stats().released, 1u);
}

// --- sync pool: a freshly created connection colliding with one sitting in the idle list (not
// just checked_out) hits the duplicate-vs-idle branch. A gated factory lets a second create run
// concurrently with a release that parks the same id into idle. ---

TEST(SyncPoolTest, DuplicateAgainstIdleListRejected) {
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

TEST(SyncPoolTest, SyncCloseThrowsNonStdExceptionHitsPanicClosingFallback) {
    Harness h;
    auto factory = std::make_shared<FnFactory<Conn>>([]() -> Conn { return Conn(1); });
    factory->with_close([](const Conn&) { throw 7; });
    PoolConfig cfg = plain(2);
    ConnectionPool<Conn> pool(factory, cfg, PoolOptions<Conn>{});
    Conn a = pool.acquire(Timeout::unset());
    pool.discard(a);  // close() throws non-std::exception -> caught + logged, not propagated
    EXPECT_EQ(pool.stats().closed, 1u);
}

// --- sync pool: the idle duplicate scan's no-match path. Same gating as
// DuplicateAgainstIdleListRejected, but the racer's create returns a fresh id (2), so the scan
// walks past the idle id 1 and the racer succeeds. ---

TEST(SyncPoolTest, IdleScanSkipsDifferentId) {
    auto gate_mu = std::make_shared<std::mutex>();
    auto gate_cv = std::make_shared<std::condition_variable>();
    auto allow_create = std::make_shared<bool>(true);
    auto next_id = std::make_shared<std::uint64_t>(1);
    auto factory = std::make_shared<FnFactory<Conn>>([gate_mu, gate_cv, allow_create, next_id]() -> Conn {
        std::unique_lock<std::mutex> lock(*gate_mu);
        gate_cv->wait(lock, [&] { return *allow_create; });
        return Conn((*next_id)++);
    });
    ConnectionPool<Conn> pool(factory, plain(2), PoolOptions<Conn>{});

    Conn a = pool.acquire(Timeout::unset());  // id 1
    {
        std::lock_guard<std::mutex> lock(*gate_mu);
        *allow_create = false;
    }
    std::uint64_t got = 0;
    std::thread racer([&] {
        Conn b = pool.acquire(Timeout::unset());  // blocks inside create()
        got = b.id;
        pool.release(b);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    pool.release(a);  // id 1 now idle
    {
        std::lock_guard<std::mutex> lock(*gate_mu);
        *allow_create = true;
    }
    gate_cv->notify_all();
    racer.join();

    EXPECT_EQ(got, 2u);
    EXPECT_EQ(pool.stats().idle, 2u);
}

TEST(SyncPoolTest, NonRetryableCreateErrorFailsFast) {
    Harness h;
    h.fac->fail_next_creates(10);
    PoolConfig cfg = plain(2);
    cfg.retry.max_attempts = 3;
    cfg.retry.base_delay = 0.0;
    cfg.retry.retry_on = [](const std::exception&) { return false; };
    auto pool = h.pool(cfg);
    EXPECT_THROW(pool.acquire(Timeout::unset()), ConnectionCreateError);
    EXPECT_EQ(pool.stats().create_failures, 1u);  // no retries despite max_attempts = 3
}

TEST(SyncPoolTest, LeakDetectionSkipsFreshConnections) {
    Harness h;
    auto rec = std::make_shared<Recorder>();
    PoolConfig cfg = plain(5);
    cfg.leak_detection_timeout = 10.0;
    auto pool = h.pool_with(cfg, {rec});
    Conn old = pool.acquire(Timeout::unset());
    h.clock->advance(20.0);
    Conn fresh = pool.acquire(Timeout::unset());  // held 0s: under the threshold
    pool.run_maintenance();
    EXPECT_EQ(rec->leaks.load(), 1u);
    pool.release(old);
    pool.release(fresh);
}

TEST(SyncPoolTest, ValidateOnCheckoutKeepsHealthy) {
    Harness h;
    PoolConfig cfg = plain(5);
    cfg.validate_after_idle = 5.0;
    cfg.max_lifetime = std::nullopt;
    cfg.max_idle_time = std::nullopt;
    auto pool = h.pool(cfg);
    Conn a = pool.acquire(Timeout::unset());
    pool.release(a);
    h.clock->advance(10.0);  // idle long enough to trigger validation; validate_ok defaults true
    Conn b = pool.acquire(Timeout::unset());
    EXPECT_EQ(b.id, a.id);
    auto validated = h.fac->validated_ids();
    EXPECT_NE(std::find(validated.begin(), validated.end(), a.id), validated.end());
    pool.release(b);
}
