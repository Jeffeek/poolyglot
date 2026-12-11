#include "connpool/resilience/breaker.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <stdexcept>

#include "connpool/core/clock.hpp"
#include "connpool/core/errors.hpp"

using namespace connpool;

TEST(BreakerTest, WireValuesAndConfig) {
    EXPECT_STREQ(breaker_state_value(BreakerState::Closed), "closed");
    EXPECT_STREQ(breaker_state_value(BreakerState::Open), "open");
    EXPECT_STREQ(breaker_state_value(BreakerState::HalfOpen), "half_open");
    EXPECT_STREQ(breaker_state_value(static_cast<BreakerState>(99)), "");  // out-of-range fallback

    BreakerConfig c;
    EXPECT_EQ(c.failure_threshold, 5u);
    EXPECT_DOUBLE_EQ(c.recovery_timeout, 30.0);
    EXPECT_EQ(c.half_open_max_calls, 1u);
    EXPECT_EQ(c.success_threshold, 1u);
    EXPECT_NO_THROW(c.validate());

    BreakerConfig bad_threshold = c;
    bad_threshold.failure_threshold = 0;
    EXPECT_THROW(bad_threshold.validate(), PoolConfigError);

    BreakerConfig bad_recovery = c;
    bad_recovery.recovery_timeout = -1.0;
    EXPECT_THROW(bad_recovery.validate(), PoolConfigError);
}

TEST(BreakerTest, ValidateEachThresholdBranch) {
    BreakerConfig base;
    BreakerConfig bad1 = base;
    bad1.failure_threshold = 0;
    EXPECT_THROW(bad1.validate(), PoolConfigError);

    BreakerConfig bad2 = base;
    bad2.half_open_max_calls = 0;
    EXPECT_THROW(bad2.validate(), PoolConfigError);

    BreakerConfig bad3 = base;
    bad3.success_threshold = 0;
    EXPECT_THROW(bad3.validate(), PoolConfigError);
}

TEST(BreakerTest, TripsAfterThresholdAndRecovers) {
    auto clock = std::make_shared<ManualClock>(1000.0);
    BreakerConfig cfg;
    cfg.failure_threshold = 2;
    cfg.recovery_timeout = 10.0;
    cfg.half_open_max_calls = 1;
    cfg.success_threshold = 1;
    CircuitBreaker b(cfg, clock);

    EXPECT_EQ(b.state(), BreakerState::Closed);
    EXPECT_NO_THROW(b.before_call());
    b.record_failure();
    EXPECT_EQ(b.state(), BreakerState::Closed);  // one failure, still closed

    EXPECT_NO_THROW(b.before_call());
    b.record_failure();  // second -> trips
    EXPECT_EQ(b.state(), BreakerState::Open);

    // Open rejects with retry_after.
    try {
        b.before_call();
        FAIL() << "expected CircuitOpenError";
    } catch (const CircuitOpenError& e) {
        EXPECT_GT(e.retry_after(), 0.0);
    }

    // After recovery -> half-open, probe allowed, success closes.
    clock->advance(10.0);
    EXPECT_EQ(b.state(), BreakerState::HalfOpen);
    EXPECT_NO_THROW(b.before_call());
    b.record_success();
    EXPECT_EQ(b.state(), BreakerState::Closed);
}

TEST(BreakerTest, HalfOpenLimitsProbesAndFailureReopens) {
    auto clock = std::make_shared<ManualClock>(0.0);
    auto changes = std::make_shared<std::atomic<int>>(0);
    BreakerConfig cfg;
    cfg.failure_threshold = 1;
    cfg.recovery_timeout = 5.0;
    cfg.half_open_max_calls = 1;
    cfg.success_threshold = 2;
    CircuitBreaker b(cfg, clock, [changes](BreakerState, BreakerState) { changes->fetch_add(1); });

    EXPECT_NO_THROW(b.before_call());
    b.record_failure();  // trip -> open (1 change)
    clock->advance(5.0);
    EXPECT_NO_THROW(b.before_call());  // half-open (2 changes), probe inflight

    // second concurrent probe rejected with retry_after 0
    try {
        b.before_call();
        FAIL() << "expected CircuitOpenError";
    } catch (const CircuitOpenError& e) {
        EXPECT_DOUBLE_EQ(e.retry_after(), 0.0);
    }

    b.record_failure();  // probe fails -> back to open (3 changes)
    EXPECT_EQ(b.state(), BreakerState::Open);

    // need 2 successes to close
    clock->advance(5.0);
    EXPECT_NO_THROW(b.before_call());
    b.record_success();  // 1/2, stays half-open
    EXPECT_EQ(b.state(), BreakerState::HalfOpen);
    EXPECT_NO_THROW(b.before_call());
    b.record_success();  // 2/2 -> closed
    EXPECT_EQ(b.state(), BreakerState::Closed);
    EXPECT_GE(changes->load(), 3);
}

TEST(BreakerTest, AbortReleasesProbeWithoutCounting) {
    auto clock = std::make_shared<ManualClock>(0.0);
    BreakerConfig cfg;
    cfg.failure_threshold = 1;
    cfg.recovery_timeout = 1.0;
    cfg.half_open_max_calls = 1;
    cfg.success_threshold = 1;
    CircuitBreaker b(cfg, clock);

    EXPECT_NO_THROW(b.before_call());
    b.record_failure();
    clock->advance(1.0);
    EXPECT_NO_THROW(b.before_call());  // half-open, probe inflight
    b.record_abort();                  // release slot, no count

    // a new probe is allowed again
    EXPECT_NO_THROW(b.before_call());
    b.record_success();
    EXPECT_EQ(b.state(), BreakerState::Closed);

    // abort in non-half-open is a no-op
    EXPECT_NO_THROW(b.record_abort());
}

TEST(BreakerTest, ResetAndLateEventsAndCallWrapper) {
    auto clock = std::make_shared<ManualClock>(0.0);
    CircuitBreaker b(BreakerConfig{}, clock);
    // success in closed resets failures
    b.record_success();

    // late failure/success in open are ignored
    BreakerConfig cfg;
    cfg.failure_threshold = 1;
    CircuitBreaker b2(cfg, clock);
    EXPECT_NO_THROW(b2.before_call());
    b2.record_failure();  // open
    b2.record_failure();  // ignored (still open)
    b2.record_success();  // ignored
    EXPECT_EQ(b2.state(), BreakerState::Open);
    b2.reset();
    EXPECT_EQ(b2.state(), BreakerState::Closed);
    b2.reset();  // no-op (same state)

    // call() wrapper success + failure
    int ok = b.call([]() { return 5; });
    EXPECT_EQ(ok, 5);
    EXPECT_THROW(b.call([]() -> int { throw std::runtime_error("t"); }), std::runtime_error);
}

TEST(BreakerTest, DefaultsToSystemClockWhenNull) {
    CircuitBreaker b(BreakerConfig{});
    EXPECT_EQ(b.state(), BreakerState::Closed);
    EXPECT_NO_THROW(b.before_call());
    b.record_success();
}

TEST(BreakerTest, CallShortCircuitsWhenOpen) {
    auto clock = std::make_shared<ManualClock>(0.0);
    BreakerConfig cfg;
    cfg.failure_threshold = 1;
    cfg.recovery_timeout = 100.0;
    CircuitBreaker b(cfg, clock);

    EXPECT_NO_THROW(b.before_call());
    b.record_failure();
    EXPECT_THROW(b.call([]() { return 1; }), CircuitOpenError);
}

TEST(BreakerTest, HalfOpenBookkeepingWithNoProbeInflight) {
    auto clock = std::make_shared<ManualClock>(0.0);
    BreakerConfig cfg;
    cfg.failure_threshold = 1;
    cfg.recovery_timeout = 1.0;
    cfg.success_threshold = 2;
    CircuitBreaker b(cfg, clock);

    b.record_failure();  // closed -> open
    clock->advance(1.0);
    ASSERT_EQ(b.state(), BreakerState::HalfOpen);
    b.record_abort();    // half-open, no probe inflight: nothing to release
    b.record_success();  // no probe inflight, counts 1/2
    EXPECT_EQ(b.state(), BreakerState::HalfOpen);
    b.record_success();  // 2/2 -> closed
    EXPECT_EQ(b.state(), BreakerState::Closed);
}
