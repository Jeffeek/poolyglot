#include "connpool/core/clock.hpp"

#include <gtest/gtest.h>

using namespace connpool;

TEST(ClockTest, SystemClockAdvancesAndSleeps) {
    SystemClock c;
    double t0 = c.monotonic();
    EXPECT_GE(t0, 0.0);
    c.sleep(0.0);   // no-op branch
    c.sleep(-1.0);  // no-op branch
    c.sleep(0.01);
    EXPECT_GE(c.monotonic(), t0);
}

TEST(ClockTest, ManualClockIsControllable) {
    ManualClock c(1000.0);
    EXPECT_DOUBLE_EQ(c.monotonic(), 1000.0);
    c.advance(5.0);
    EXPECT_DOUBLE_EQ(c.monotonic(), 1005.0);
    c.sleep(2.5);
    EXPECT_DOUBLE_EQ(c.monotonic(), 1007.5);
}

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

TEST(ClockTest, ClockBaseDefaults) {
    MinimalClock c(5.0);
    EXPECT_FALSE(c.is_logical());
    c.advance_logical(10.0);  // no-op by default
    EXPECT_DOUBLE_EQ(c.monotonic(), 5.0);
}
