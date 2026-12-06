#include "connpool/core/errors.hpp"

#include <gtest/gtest.h>

#include <stdexcept>
#include <string>

using namespace connpool;

TEST(ErrorsTest, MessagesMatchWireFormat) {
    EXPECT_EQ(std::string(PoolConfigError("bad").what()), "bad");
    EXPECT_EQ(std::string(PoolClosedError("x").what()), "x");
    EXPECT_EQ(std::string(PoolTimeoutError("t").what()), "t");
    EXPECT_EQ(std::string(PoolExhaustedError("e").what()), "e");
    EXPECT_EQ(std::string(InvalidReleaseError("i").what()), "i");
    EXPECT_EQ(std::string(CircuitOpenError(2.34).what()),
              "circuit breaker is open; retry in ~2.3s");
    EXPECT_EQ(std::string(ConnectionCreateError("nope").what()), "nope");
}

TEST(ErrorsTest, CircuitOpenExposesRetryAfter) {
    CircuitOpenError err(5.0);
    EXPECT_DOUBLE_EQ(err.retry_after(), 5.0);
}

TEST(ErrorsTest, ConnectionCreateExposesCause) {
    std::exception_ptr inner;
    try {
        throw std::runtime_error("boom");
    } catch (...) {
        inner = std::current_exception();
    }
    ConnectionCreateError err("could not create", inner);
    ASSERT_TRUE(err.cause() != nullptr);
    try {
        std::rethrow_exception(err.cause());
        FAIL() << "expected rethrow";
    } catch (const std::runtime_error& e) {
        EXPECT_EQ(std::string(e.what()), "boom");
    }
    // The single-arg ctor captures no cause.
    EXPECT_TRUE(ConnectionCreateError("x").cause() == nullptr);
}

TEST(ErrorsTest, HierarchyIsCatchableAsBase) {
    try {
        throw PoolTimeoutError("t");
    } catch (const PoolError& e) {
        EXPECT_EQ(std::string(e.what()), "t");
    }
    // And as std::exception.
    try {
        throw PoolClosedError("c");
    } catch (const std::exception& e) {
        EXPECT_EQ(std::string(e.what()), "c");
    }
}
