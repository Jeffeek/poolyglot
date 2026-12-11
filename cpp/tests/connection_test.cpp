#include "connpool/core/connection.hpp"

#include <gtest/gtest.h>

#include <string>

using namespace connpool;

TEST(ConnectionTest, CloseReasonWireValues) {
    EXPECT_STREQ(close_reason_value(CloseReason::Expired), "expired");
    EXPECT_STREQ(close_reason_value(CloseReason::MaxUses), "max_uses");
    EXPECT_STREQ(close_reason_value(CloseReason::Idle), "idle");
    EXPECT_STREQ(close_reason_value(CloseReason::Unhealthy), "unhealthy");
    EXPECT_STREQ(close_reason_value(CloseReason::Error), "error");
    EXPECT_STREQ(close_reason_value(CloseReason::ResetFailed), "reset_failed");
    EXPECT_STREQ(close_reason_value(CloseReason::Discarded), "discarded");
    EXPECT_STREQ(close_reason_value(CloseReason::PoolClosed), "pool_closed");
    EXPECT_STREQ(close_reason_value(static_cast<CloseReason>(99)), "");  // out-of-range fallback
}

TEST(ConnectionTest, PooledConnectionLifecycle) {
    PooledConnection<std::string> c("conn", 100.0, std::optional<double>(150.0));
    EXPECT_EQ(c.raw(), "conn");
    EXPECT_GE(c.id(), 1u);
    EXPECT_EQ(c.use_count(), 0u);
    EXPECT_DOUBLE_EQ(c.created_at(), 100.0);
    EXPECT_DOUBLE_EQ(c.age(110.0), 10.0);
    EXPECT_DOUBLE_EQ(c.idle_time(105.0), 5.0);  // last_returned defaults to created_at
    EXPECT_DOUBLE_EQ(c.hold_time(105.0), 0.0);  // not checked out

    c.mark_checked_out(120.0);
    EXPECT_EQ(c.use_count(), 1u);
    EXPECT_DOUBLE_EQ(c.hold_time(130.0), 10.0);

    c.mark_returned(140.0);
    EXPECT_DOUBLE_EQ(c.hold_time(150.0), 0.0);
    EXPECT_DOUBLE_EQ(c.idle_time(145.0), 5.0);
}

TEST(ConnectionTest, IdsAreDistinctAndMonotonic) {
    PooledConnection<int> a(0, 0.0, std::nullopt);
    PooledConnection<int> b(0, 0.0, std::nullopt);
    EXPECT_GT(b.id(), a.id());
    // idle_time falls back to created_at when last_returned is cleared.
    PooledConnection<int> c(0, 10.0, std::nullopt);
    c.last_returned_at_ = std::nullopt;
    EXPECT_DOUBLE_EQ(c.idle_time(25.0), 15.0);
}
