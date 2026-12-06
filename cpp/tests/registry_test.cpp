#include "connpool/pools/registry.hpp"

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "support/harness.hpp"

using namespace connpool;
using namespace connpool::testing;

namespace {

using PoolRegistryPtr = std::unique_ptr<PoolRegistry<std::string, Conn>>;

PoolRegistryPtr make_registry(Harness& h) {
    auto fac = h.fac;
    PoolConfig cfg;
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    auto rec = std::make_shared<Recorder>();
    auto reg = std::make_unique<PoolRegistry<std::string, Conn>>(
        [fac](const std::string&) -> std::shared_ptr<ConnectionFactory<Conn>> {
            return std::make_shared<TestFactory>(fac);
        },
        cfg, [](const std::string& key) { return key; });
    reg->with_clock(h.clock).with_listeners({rec});
    return reg;
}

}  // namespace

TEST(RegistryTest, PoolIsCreatedOncePerKey) {
    Harness h;
    auto reg = make_registry(h);
    auto p1 = reg->pool("a");
    auto p2 = reg->pool("a");
    EXPECT_EQ(p1.name(), "a");
    EXPECT_EQ(p2.name(), "a");
    auto b = reg->pool("b");
    EXPECT_EQ(b.name(), "b");
    // with_connection routes through the per-key pool.
    auto id = reg->with_connection("a", Timeout::unset(), [](const Conn& c) { return c.id; });
    EXPECT_GE(id, 1u);
}

TEST(RegistryTest, CloseRejectsFurtherUse) {
    Harness h;
    auto reg = make_registry(h);
    auto p = reg->pool("a");
    reg->close();
    EXPECT_TRUE(p.is_closed());
    EXPECT_THROW(reg->pool("a"), PoolClosedError);
}
