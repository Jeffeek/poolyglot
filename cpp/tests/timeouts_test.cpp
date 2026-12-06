#include "connpool/core/timeouts.hpp"

#include <gtest/gtest.h>

using namespace connpool;

TEST(TimeoutsTest, FromOptionalMapsNulloptToInfinite) {
    EXPECT_EQ(Timeout::from_optional(std::nullopt).kind(), Timeout::Kind::Infinite);
    Timeout t = Timeout::from_optional(3.0);
    EXPECT_EQ(t.kind(), Timeout::Kind::Of);
    EXPECT_DOUBLE_EQ(t.seconds(), 3.0);
}

TEST(TimeoutsTest, ComputeDeadlineCoversAllKinds) {
    // Unset with a default -> now + default; without -> nullopt.
    EXPECT_EQ(Timeout::unset().compute_deadline(30.0, 100.0), std::optional<double>(130.0));
    EXPECT_EQ(Timeout::unset().compute_deadline(std::nullopt, 100.0), std::nullopt);
    // Infinite -> nullopt regardless.
    EXPECT_EQ(Timeout::infinite().compute_deadline(30.0, 100.0), std::nullopt);
    // Of -> now + seconds (0 = immediate).
    EXPECT_EQ(Timeout::of(5.0).compute_deadline(std::nullopt, 100.0),
              std::optional<double>(105.0));
    EXPECT_EQ(Timeout::of(0.0).compute_deadline(30.0, 100.0), std::optional<double>(100.0));
}

TEST(TimeoutsTest, RemainingMath) {
    EXPECT_EQ(remaining(std::nullopt, 100.0), std::nullopt);
    EXPECT_EQ(remaining(130.0, 100.0), std::optional<double>(30.0));
    EXPECT_EQ(remaining(100.0, 130.0), std::optional<double>(-30.0));
}

TEST(TimeoutsTest, Equality) {
    EXPECT_EQ(Timeout::of(1.0), Timeout::of(1.0));
    EXPECT_FALSE(Timeout::of(1.0) == Timeout::of(2.0));
    EXPECT_EQ(Timeout::infinite(), Timeout::infinite());
    EXPECT_FALSE(Timeout::unset() == Timeout::infinite());
}
