#include "connpool/pools/async_registry.hpp"

#include <gtest/gtest.h>

#include <memory>
#include <string>

#include "support/async_harness.hpp"

using namespace connpool;
using namespace connpool::testing;

namespace {

PoolConfig plain_cfg() {
    PoolConfig cfg;
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    return cfg;
}

std::unique_ptr<AsyncPoolRegistry<std::string, Conn>> make_registry(AsyncHarness& h) {
    auto fac = h.fac;
    auto gate = h.create_gate;
    auto rec = std::make_shared<Recorder>();
    auto reg = std::make_unique<AsyncPoolRegistry<std::string, Conn>>(
        [fac, gate](const std::string&) -> std::shared_ptr<AsyncConnectionFactory<Conn>> {
            auto f = std::make_shared<AsyncTestFactory>(fac);
            f->set_block_create(gate);
            return f;
        },
        plain_cfg(), [](const std::string& key) { return key; });
    reg->with_clock(h.clock).with_listeners({rec});
    return reg;
}

}  // namespace

TEST(AsyncRegistryTest, PoolPerKeyAndAcquire) {
    AsyncHarness h;
    auto reg = make_registry(h);
    sync_wait([&]() -> Task<void> {
        auto p1 = reg->pool("a");
        auto p2 = reg->pool("a");
        EXPECT_EQ(p1.name(), "a");
        EXPECT_EQ(p2.name(), "a");
        auto b = reg->pool("b");
        EXPECT_EQ(b.name(), "b");
        Conn c = co_await p1.acquire();
        EXPECT_GE(c.id, 1u);
        co_await p1.release(c);
        co_return;
    }());
}

TEST(AsyncRegistryTest, CloseRejectsFurtherUse) {
    AsyncHarness h;
    auto reg = make_registry(h);
    sync_wait([&]() -> Task<void> {
        auto p = reg->pool("a");
        co_await reg->close();
        EXPECT_TRUE(p.is_closed());
        bool threw = false;
        try {
            reg->pool("a");
        } catch (const PoolClosedError&) {
            threw = true;
        }
        EXPECT_TRUE(threw);
        co_return;
    }());
}
