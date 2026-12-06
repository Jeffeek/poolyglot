#include "connpool/core/rng.hpp"

#include <gtest/gtest.h>

using namespace connpool;

TEST(RngTest, ValuesAreInUnitInterval) {
    SystemRng rng(42);
    for (int i = 0; i < 10000; ++i) {
        double v = rng.next_double();
        EXPECT_GE(v, 0.0);
        EXPECT_LT(v, 1.0);
    }
}

TEST(RngTest, SeededIsDeterministicAndDefaultRuns) {
    SystemRng a(123);
    SystemRng b(123);
    for (int i = 0; i < 100; ++i) {
        EXPECT_DOUBLE_EQ(a.next_double(), b.next_double());
    }
    // A differently-seeded stream should diverge.
    SystemRng c(124);
    EXPECT_NE(a.next_double(), c.next_double());
    // Exercise the random-device constructor.
    SystemRng d;
    double v = d.next_double();
    EXPECT_GE(v, 0.0);
    EXPECT_LT(v, 1.0);
}
