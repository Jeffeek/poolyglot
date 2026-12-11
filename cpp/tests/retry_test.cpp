#include "connpool/resilience/retry.hpp"

#include <gtest/gtest.h>

#include <cmath>
#include <stdexcept>

#include "connpool/core/errors.hpp"
#include "connpool/core/rng.hpp"

using namespace connpool;

TEST(RetryTest, DefaultsAndNoRetry) {
    RetryPolicy p;
    EXPECT_EQ(p.max_attempts, 3u);
    EXPECT_DOUBLE_EQ(p.base_delay, 0.1);
    EXPECT_DOUBLE_EQ(p.max_delay, 5.0);
    EXPECT_DOUBLE_EQ(p.multiplier, 2.0);
    EXPECT_DOUBLE_EQ(p.jitter, 0.5);
    EXPECT_FALSE(static_cast<bool>(p.retry_on));

    EXPECT_EQ(RetryPolicy::no_retry().max_attempts, 1u);
}

TEST(RetryTest, ValidateRules) {
    EXPECT_NO_THROW(RetryPolicy{}.validate());

    RetryPolicy bad_attempts;
    bad_attempts.max_attempts = 0;
    EXPECT_THROW(bad_attempts.validate(), PoolConfigError);

    RetryPolicy bad_base;
    bad_base.base_delay = -1.0;
    EXPECT_THROW(bad_base.validate(), PoolConfigError);

    RetryPolicy bad_multiplier;
    bad_multiplier.multiplier = 0.5;
    EXPECT_THROW(bad_multiplier.validate(), PoolConfigError);

    RetryPolicy bad_jitter;
    bad_jitter.jitter = 1.5;
    EXPECT_THROW(bad_jitter.validate(), PoolConfigError);

    RetryPolicy bad_max_delay;
    bad_max_delay.max_delay = -1.0;
    EXPECT_THROW(bad_max_delay.validate(), PoolConfigError);

    RetryPolicy negative_jitter;
    negative_jitter.jitter = -0.1;
    EXPECT_THROW(negative_jitter.validate(), PoolConfigError);
}

TEST(RetryTest, ShouldRetryPredicate) {
    RetryPolicy p;
    std::runtime_error err("x");
    EXPECT_TRUE(p.should_retry(err));

    RetryPolicy p2;
    p2.retry_on = [](const std::exception& e) { return std::string(e.what()) == "retry"; };
    std::runtime_error yes("retry");
    std::runtime_error no("stop");
    EXPECT_TRUE(p2.should_retry(yes));
    EXPECT_FALSE(p2.should_retry(no));
}

TEST(RetryTest, DelayBackoffAndJitterBounds) {
    SystemRng rng(7);
    RetryPolicy p;
    // failed_attempts=1 -> ceiling 0.1; jitter 0.5 -> delay in [0.05, 0.1].
    for (int i = 0; i < 1000; ++i) {
        double d = p.delay_for(1, rng);
        EXPECT_GE(d, 0.05);
        EXPECT_LE(d, 0.1);
    }
    // failed_attempts=2 -> ceiling 0.2.
    double d2 = p.delay_for(2, rng);
    EXPECT_GE(d2, 0.1);
    EXPECT_LE(d2, 0.2);

    // Ceiling is capped at max_delay.
    RetryPolicy capped;
    capped.base_delay = 10.0;
    capped.max_delay = 1.0;
    capped.jitter = 0.0;
    EXPECT_DOUBLE_EQ(capped.delay_for(5, rng), 1.0);

    // jitter=0 -> deterministic == ceiling.
    RetryPolicy det;
    det.jitter = 0.0;
    EXPECT_DOUBLE_EQ(det.delay_for(1, rng), 0.1);
}

TEST(RetryTest, DelayZeroBaseNeverNanEvenOnPowerOverflow) {
    SystemRng rng(7);
    // base_delay == 0.0 && multiplier > 1 && failed_attempts large enough that
    // std::pow(..) overflows to +Inf: 0.0 * Inf used to yield NaN.
    RetryPolicy p;
    p.base_delay = 0.0;
    p.multiplier = 2.0;
    double d = p.delay_for(10000, rng);
    EXPECT_TRUE(std::isfinite(d));
    EXPECT_DOUBLE_EQ(d, 0.0);
}
