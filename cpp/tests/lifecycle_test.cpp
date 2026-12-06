#include "connpool/policy/lifecycle.hpp"

#include <gtest/gtest.h>

#include <optional>
#include <vector>

#include "connpool/core/connection.hpp"
#include "connpool/core/rng.hpp"
#include "connpool/policy/config.hpp"

using namespace connpool;

namespace {
PoolConfig default_cfg() { return PoolConfig{}; }
}  // namespace

TEST(LifecycleTest, NewConnectionAppliesLifetimeJitter) {
    SystemRng rng(1);
    PoolConfig c = default_cfg();
    c.max_lifetime = 100.0;
    c.lifetime_jitter = 0.1;
    for (int i = 0; i < 200; ++i) {
        PooledConnection<int> pc = new_connection(0, c, 1000.0, rng);
        ASSERT_TRUE(pc.expires_at_.has_value());
        double exp = *pc.expires_at_;
        // lifetime reduced by up to 10% -> expires in [1090, 1100].
        EXPECT_GE(exp, 1090.0);
        EXPECT_LE(exp, 1100.0);
    }

    PoolConfig c2 = default_cfg();
    c2.max_lifetime = std::nullopt;
    PooledConnection<int> pc2 = new_connection(0, c2, 0.0, rng);
    EXPECT_FALSE(pc2.expires_at_.has_value());
}

TEST(LifecycleTest, PopIdleLifoAndFifo) {
    std::vector<PooledConnection<int>> v;
    v.emplace_back(1, 0.0, std::nullopt);
    v.emplace_back(2, 0.0, std::nullopt);

    auto a = pop_idle(v, IdleStrategy::Lifo);
    ASSERT_TRUE(a.has_value());
    EXPECT_EQ(a->raw(), 2);

    auto b = pop_idle(v, IdleStrategy::Fifo);
    ASSERT_TRUE(b.has_value());
    EXPECT_EQ(b->raw(), 1);

    EXPECT_FALSE(pop_idle(v, IdleStrategy::Lifo).has_value());
}

TEST(LifecycleTest, RotationReasonChecksExpiryThenUses) {
    PoolConfig c = default_cfg();
    c.max_uses = 3;

    PooledConnection<int> pc(0, 0.0, std::optional<double>(50.0));
    EXPECT_FALSE(rotation_reason(pc, c, 40.0).has_value());
    EXPECT_EQ(rotation_reason(pc, c, 50.0), std::optional<CloseReason>(CloseReason::Expired));

    PooledConnection<int> pc2(0, 0.0, std::optional<double>(100.0));
    pc2.use_count_ = 3;
    EXPECT_EQ(rotation_reason(pc2, c, 40.0), std::optional<CloseReason>(CloseReason::MaxUses));

    pc.expires_at_ = std::nullopt;
    PoolConfig c2 = default_cfg();
    c2.max_uses = std::nullopt;
    EXPECT_FALSE(rotation_reason(pc, c2, 9999.0).has_value());
}

TEST(LifecycleTest, IdleAndValidationThresholds) {
    PoolConfig c = default_cfg();
    c.max_idle_time = 10.0;
    c.validate_after_idle = 5.0;

    PooledConnection<int> pc(0, 0.0, std::nullopt);  // last_returned = 0
    EXPECT_FALSE(idle_too_long(pc, c, 9.0));
    EXPECT_TRUE(idle_too_long(pc, c, 10.0));
    EXPECT_FALSE(needs_validation(pc, c, 4.0));
    EXPECT_TRUE(needs_validation(pc, c, 5.0));

    PoolConfig c2 = default_cfg();
    c2.max_idle_time = std::nullopt;
    c2.validate_after_idle = std::nullopt;
    EXPECT_FALSE(idle_too_long(pc, c2, 1e9));
    EXPECT_FALSE(needs_validation(pc, c2, 1e9));
}

TEST(LifecycleTest, BorrowReasonPrecedence) {
    PoolConfig c = default_cfg();
    c.max_idle_time = 10.0;
    c.max_uses = 1;

    // Rotation wins over idle.
    PooledConnection<int> pc(0, 0.0, std::nullopt);
    pc.use_count_ = 1;
    EXPECT_EQ(borrow_reason(pc, c, 100.0), std::optional<CloseReason>(CloseReason::MaxUses));

    // Idle only.
    PooledConnection<int> pc2(0, 0.0, std::nullopt);
    EXPECT_EQ(borrow_reason(pc2, c, 20.0), std::optional<CloseReason>(CloseReason::Idle));

    // Neither.
    EXPECT_FALSE(borrow_reason(pc2, c, 1.0).has_value());
}

TEST(LifecycleTest, SweepEvictsRotationAlwaysAndIdleAboveMin) {
    PoolConfig c = default_cfg();
    c.min_size = 1;
    c.max_idle_time = 10.0;
    c.max_lifetime = 100.0;

    // One expired, two idle-too-long; min_size=1 so only one idle victim allowed.
    std::vector<PooledConnection<int>> idle;
    idle.emplace_back(0, 0.0, std::optional<double>(1.0));
    idle.emplace_back(1, 0.0, std::optional<double>(1000.0));
    idle.emplace_back(2, 0.0, std::optional<double>(1000.0));

    auto [keep, doomed] = sweep(std::move(idle), 3, c, 50.0);

    bool has_expired = false;
    bool has_idle = false;
    for (const auto& [conn, reason] : doomed) {
        if (reason == CloseReason::Expired) has_expired = true;
        if (reason == CloseReason::Idle) has_idle = true;
    }
    EXPECT_TRUE(has_expired);
    EXPECT_TRUE(has_idle);
    // Started at 3, expired drops to 2, one idle drops to 1 == min_size, last idle kept.
    EXPECT_EQ(keep.size(), 1u);
    EXPECT_EQ(doomed.size(), 2u);
}
