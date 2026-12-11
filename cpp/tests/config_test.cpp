#include "connpool/policy/config.hpp"

#include <gtest/gtest.h>

using namespace connpool;

TEST(ConfigTest, IdleStrategyWireValues) {
    EXPECT_STREQ(idle_strategy_value(IdleStrategy::Lifo), "lifo");
    EXPECT_STREQ(idle_strategy_value(IdleStrategy::Fifo), "fifo");
    EXPECT_STREQ(idle_strategy_value(static_cast<IdleStrategy>(99)), "");  // out-of-range fallback
}

TEST(ConfigTest, DefaultsMatchSpec) {
    PoolConfig c;
    EXPECT_EQ(c.min_size, 0u);
    EXPECT_EQ(c.max_size, 10u);
    EXPECT_EQ(c.acquire_timeout, std::optional<double>(30.0));
    EXPECT_EQ(c.create_timeout, std::optional<double>(10.0));
    EXPECT_EQ(c.max_waiters, std::nullopt);
    EXPECT_EQ(c.max_lifetime, std::optional<double>(1800.0));
    EXPECT_DOUBLE_EQ(c.lifetime_jitter, 0.1);
    EXPECT_EQ(c.max_idle_time, std::optional<double>(600.0));
    EXPECT_EQ(c.max_uses, std::nullopt);
    EXPECT_EQ(c.idle_strategy, IdleStrategy::Lifo);
    EXPECT_EQ(c.validate_after_idle, std::optional<double>(30.0));
    EXPECT_EQ(c.maintenance_interval, std::optional<double>(30.0));
    EXPECT_EQ(c.leak_detection_timeout, std::nullopt);
    EXPECT_FALSE(c.validate_idle);
    EXPECT_TRUE(c.breaker.has_value());
    EXPECT_NO_THROW(c.validate());
}

TEST(ConfigTest, RejectsMaxSizeZero) {
    PoolConfig c;
    c.max_size = 0;
    try {
        c.validate();
        FAIL() << "expected PoolConfigError";
    } catch (const PoolConfigError& e) {
        EXPECT_STREQ(e.what(), "max_size must be >= 1");
    }
}

TEST(ConfigTest, RejectsMinSizeAboveMaxSize) {
    PoolConfig c;
    c.min_size = 5;
    c.max_size = 4;
    try {
        c.validate();
        FAIL() << "expected PoolConfigError";
    } catch (const PoolConfigError& e) {
        EXPECT_STREQ(e.what(), "min_size must be within [0, max_size]");
    }
}

TEST(ConfigTest, RejectsNegativeAcquireTimeout) {
    PoolConfig c;
    c.acquire_timeout = -1.0;
    try {
        c.validate();
        FAIL() << "expected PoolConfigError";
    } catch (const PoolConfigError& e) {
        EXPECT_STREQ(e.what(), "acquire_timeout must be >= 0");
    }
}

TEST(ConfigTest, RejectsZeroCreateTimeout) {
    PoolConfig c;
    c.create_timeout = 0.0;
    try {
        c.validate();
        FAIL() << "expected PoolConfigError";
    } catch (const PoolConfigError& e) {
        EXPECT_STREQ(e.what(), "create_timeout must be > 0 or None");
    }
}

TEST(ConfigTest, RejectsNegativeMaxLifetime) {
    PoolConfig c;
    c.max_lifetime = -2.0;
    try {
        c.validate();
        FAIL() << "expected PoolConfigError";
    } catch (const PoolConfigError& e) {
        EXPECT_STREQ(e.what(), "max_lifetime must be > 0 or None");
    }
}

TEST(ConfigTest, RejectsZeroMaxIdleTime) {
    PoolConfig c;
    c.max_idle_time = 0.0;
    EXPECT_THROW(c.validate(), PoolConfigError);
}

TEST(ConfigTest, RejectsZeroMaintenanceInterval) {
    PoolConfig c;
    c.maintenance_interval = 0.0;
    EXPECT_THROW(c.validate(), PoolConfigError);
}

TEST(ConfigTest, RejectsZeroLeakDetectionTimeout) {
    PoolConfig c;
    c.leak_detection_timeout = 0.0;
    EXPECT_THROW(c.validate(), PoolConfigError);
}

TEST(ConfigTest, RejectsNegativeValidateAfterIdle) {
    PoolConfig c;
    c.validate_after_idle = -1.0;
    try {
        c.validate();
        FAIL() << "expected PoolConfigError";
    } catch (const PoolConfigError& e) {
        EXPECT_STREQ(e.what(), "validate_after_idle must be >= 0 or None");
    }
}

TEST(ConfigTest, RejectsOutOfRangeLifetimeJitter) {
    PoolConfig c;
    c.lifetime_jitter = 1.5;
    try {
        c.validate();
        FAIL() << "expected PoolConfigError";
    } catch (const PoolConfigError& e) {
        EXPECT_STREQ(e.what(), "lifetime_jitter must be within [0, 1]");
    }

    PoolConfig neg;
    neg.lifetime_jitter = -0.1;
    EXPECT_THROW(neg.validate(), PoolConfigError);
}

TEST(ConfigTest, RejectsZeroMaxUses) {
    PoolConfig c;
    c.max_uses = 0;
    try {
        c.validate();
        FAIL() << "expected PoolConfigError";
    } catch (const PoolConfigError& e) {
        EXPECT_STREQ(e.what(), "max_uses must be >= 1 or None");
    }
}

TEST(ConfigTest, PropagatesRetryValidation) {
    PoolConfig c;
    c.retry.max_attempts = 0;
    EXPECT_THROW(c.validate(), PoolConfigError);
}

TEST(ConfigTest, PropagatesBreakerValidation) {
    PoolConfig c;
    c.breaker = BreakerConfig{};
    c.breaker->failure_threshold = 0;
    EXPECT_THROW(c.validate(), PoolConfigError);
}

TEST(ConfigTest, NoneValuedOptionalsAreAccepted) {
    PoolConfig c;
    c.create_timeout = std::nullopt;
    c.max_lifetime = std::nullopt;
    c.max_idle_time = std::nullopt;
    c.maintenance_interval = std::nullopt;
    c.leak_detection_timeout = std::nullopt;
    c.validate_after_idle = std::nullopt;
    c.acquire_timeout = std::nullopt;
    c.breaker = std::nullopt;
    EXPECT_NO_THROW(c.validate());
}
