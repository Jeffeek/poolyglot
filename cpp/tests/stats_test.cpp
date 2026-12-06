#include "connpool/observability/stats.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <stdexcept>

using namespace connpool;

namespace {

StatsGauges gauges() {
    StatsGauges g;
    g.name = "p";
    g.max_size = 10;
    g.size = 2;
    g.idle = 1;
    g.in_use = 1;
    g.waiting = 0;
    return g;
}

}  // namespace

TEST(StatsTest, PercentileAndAverageEdgeCases) {
    EXPECT_DOUBLE_EQ(detail::percentile({}, 0.5), 0.0);
    EXPECT_DOUBLE_EQ(detail::average({}), 0.0);
    std::vector<double> v{1.0, 2.0, 3.0, 4.0};
    EXPECT_DOUBLE_EQ(detail::percentile(v, 0.0), 1.0);
    EXPECT_DOUBLE_EQ(detail::percentile(v, 1.0), 4.0);
    EXPECT_DOUBLE_EQ(detail::percentile(v, 0.5), 2.5);  // interpolated
    EXPECT_DOUBLE_EQ(detail::average(v), 2.5);
}

TEST(StatsTest, CollectorCountsAndSnapshots) {
    StatsCollector<std::uint32_t> c;
    PooledConnection<std::uint32_t> pc(1u, 0.0, std::nullopt);
    c.on_connection_created(pc, 0.2);
    c.on_connection_created(pc, 0.4);
    c.on_acquired(pc, 0.1);
    c.on_released(pc, 1.0);
    c.on_acquire_timeout(2.0);
    c.on_connection_closed(pc, CloseReason::Idle);
    c.on_connection_closed(pc, CloseReason::Idle);
    c.on_connection_leak(pc, 5.0);
    std::runtime_error e("x");
    c.on_create_failed(e);
    c.on_breaker_state_change(BreakerState::Closed, BreakerState::Open);

    PoolStats s = c.snapshot(gauges());
    EXPECT_EQ(s.created, 2u);
    EXPECT_EQ(s.acquired, 1u);
    EXPECT_EQ(s.released, 1u);
    EXPECT_EQ(s.timeouts, 1u);
    EXPECT_EQ(s.closed, 2u);
    EXPECT_EQ(s.leaks, 1u);
    EXPECT_EQ(s.create_failures, 1u);
    EXPECT_EQ(s.closed_by_reason.at("idle"), 2);
    EXPECT_NEAR(s.avg_create_latency, 0.3, 1e-9);
    EXPECT_EQ(s.name, "p");
    EXPECT_EQ(s.max_size, 10u);
}

TEST(StatsTest, ToDictionaryHasSnakecaseKeys) {
    StatsCollector<std::uint32_t> c;
    StatsGauges g = gauges();
    g.breaker_state = "closed";
    auto d = c.snapshot(g).to_dictionary();
    for (const char* key :
         {"name", "max_size", "size", "idle", "in_use", "waiting", "created", "create_failures",
          "acquired", "released", "timeouts", "closed", "leaks", "closed_by_reason",
          "avg_acquire_wait", "p50_acquire_wait", "p95_acquire_wait", "p99_acquire_wait",
          "avg_create_latency", "p50_create_latency", "p95_create_latency", "p99_create_latency",
          "breaker_state"}) {
        EXPECT_TRUE(d.count(key) == 1) << "missing key " << key;
    }
    EXPECT_EQ(std::get<std::string>(d.at("breaker_state")), "closed");
    EXPECT_EQ(std::get<std::string>(d.at("name")), "p");
    EXPECT_EQ(std::get<std::int64_t>(d.at("max_size")), 10);
    // Null breaker when absent.
    auto d2 = c.snapshot(gauges()).to_dictionary();
    EXPECT_TRUE(std::holds_alternative<StatNull>(d2.at("breaker_state")));
}

TEST(StatsTest, WindowIsBounded) {
    StatsCollector<std::uint32_t> c;
    PooledConnection<std::uint32_t> pc(1u, 0.0, std::nullopt);
    for (std::size_t i = 0; i < kAcquireWaitWindow + 50; ++i) {
        c.on_acquired(pc, static_cast<double>(i));
    }
    EXPECT_EQ(c.waits_window_size(), kAcquireWaitWindow);
    // oldest 50 dropped -> first sample is 50.0
    EXPECT_DOUBLE_EQ(c.waits_window_front(), 50.0);
}

TEST(StatsTest, StatNullEquality) {
    StatNull a;
    StatNull b;
    EXPECT_TRUE(a == b);
}
