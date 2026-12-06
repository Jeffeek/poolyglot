#include "connpool/factories/factory.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <stdexcept>
#include <string>

#include "connpool/factories/async_factory.hpp"

using namespace connpool;

namespace {

struct Boom : std::runtime_error {
    explicit Boom(const std::string& m) : std::runtime_error(m) {}
};

struct AsyncBoom : std::runtime_error {
    explicit AsyncBoom(const std::string& m) : std::runtime_error(m) {}
};

class MinimalAsyncFactory : public AsyncConnectionFactory<std::uint32_t> {
public:
    Task<std::uint32_t> create() override { co_return 1u; }
};

}  // namespace

TEST(FactoryTest, DefaultsApplyWhenUnset) {
    FnFactory<std::uint32_t> f([] { return 7u; });
    EXPECT_EQ(f.create(), 7u);
    EXPECT_TRUE(f.validate(7u));
    EXPECT_NO_THROW(f.reset(7u));
    EXPECT_NO_THROW(f.close(7u));
    Boom e("x");
    EXPECT_FALSE(f.is_fatal_error(e));
}

TEST(FactoryTest, CustomHooksAreUsed) {
    FnFactory<std::uint32_t> f([] { return 1u; });
    f.with_validate([](const std::uint32_t& c) { return c == 1u; })
        .with_reset([](const std::uint32_t&) { throw Boom("reset boom"); })
        .with_close([](const std::uint32_t&) { throw Boom("close boom"); })
        .with_is_fatal_error([](const std::exception& e) {
            return std::string(e.what()) == "fatal";
        });
    EXPECT_TRUE(f.validate(1u));
    EXPECT_FALSE(f.validate(2u));
    EXPECT_THROW(f.reset(1u), Boom);
    EXPECT_THROW(f.close(1u), Boom);
    Boom fatal("fatal");
    Boom ok("meh");
    EXPECT_TRUE(f.is_fatal_error(fatal));
    EXPECT_FALSE(f.is_fatal_error(ok));
}

TEST(FactoryTest, CreateCanThrow) {
    FnFactory<std::uint32_t> f([]() -> std::uint32_t { throw Boom("down"); });
    EXPECT_THROW(f.create(), Boom);
}

TEST(FactoryTest, DefaultsApplyToMinimalImpl) {
    struct Minimal : ConnectionFactory<std::uint32_t> {
        std::uint32_t create() override { return 1u; }
    };
    Minimal m;
    EXPECT_EQ(m.create(), 1u);
    EXPECT_TRUE(m.validate(1u));
    EXPECT_NO_THROW(m.reset(1u));
    EXPECT_NO_THROW(m.close(1u));
    Boom e("x");
    EXPECT_FALSE(m.is_fatal_error(e));
}

TEST(FactoryTest, AsyncFactoryDefaultsApplyToMinimalImpl) {
    MinimalAsyncFactory f;
    EXPECT_EQ(sync_wait(f.create()), 1u);
    EXPECT_TRUE(sync_wait(f.validate(1u)));
    EXPECT_NO_THROW(sync_wait(f.reset(1u)));
    EXPECT_NO_THROW(sync_wait(f.close(1u)));
    AsyncBoom e("x");
    EXPECT_FALSE(f.is_fatal_error(e));
}

TEST(FactoryTest, AsyncFnFactoryDefaultsApplyWhenUnset) {
    AsyncFnFactory<std::uint32_t> f([]() -> Task<std::uint32_t> { co_return 7u; });
    EXPECT_EQ(sync_wait(f.create()), 7u);
    EXPECT_TRUE(sync_wait(f.validate(7u)));
    EXPECT_NO_THROW(sync_wait(f.reset(7u)));
    EXPECT_NO_THROW(sync_wait(f.close(7u)));
    AsyncBoom e("x");
    EXPECT_FALSE(f.is_fatal_error(e));
}

TEST(FactoryTest, AsyncFnFactoryCustomHooksAreUsed) {
    AsyncFnFactory<std::uint32_t> f([]() -> Task<std::uint32_t> { co_return 1u; });
    f.with_validate([](const std::uint32_t& c) -> Task<bool> { co_return c == 1u; })
        .with_reset([](const std::uint32_t&) -> Task<void> { throw AsyncBoom("reset boom"); })
        .with_close([](const std::uint32_t&) -> Task<void> { throw AsyncBoom("close boom"); })
        .with_is_fatal_error(
            [](const std::exception& e) { return std::string(e.what()) == "fatal"; });
    EXPECT_TRUE(sync_wait(f.validate(1u)));
    EXPECT_FALSE(sync_wait(f.validate(2u)));
    EXPECT_THROW(sync_wait(f.reset(1u)), AsyncBoom);
    EXPECT_THROW(sync_wait(f.close(1u)), AsyncBoom);
    AsyncBoom fatal("fatal");
    AsyncBoom ok("meh");
    EXPECT_TRUE(f.is_fatal_error(fatal));
    EXPECT_FALSE(f.is_fatal_error(ok));
}
