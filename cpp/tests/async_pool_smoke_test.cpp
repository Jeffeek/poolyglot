// Smoke test for the async pool wiring. Full behavioral suite in async_pool_test.cpp.
#include "connpool/pools/async_pool.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>

#include "connpool/factories/async_factory.hpp"

using namespace connpool;

namespace {

struct AsyncConn {
    std::uint64_t id = 0;
    bool operator==(const AsyncConn& o) const { return id == o.id; }
};

}  // namespace

template <>
struct std::hash<AsyncConn> {
    std::size_t operator()(const AsyncConn& c) const noexcept {
        return std::hash<std::uint64_t>{}(c.id);
    }
};

namespace {

class CountingFactory : public AsyncConnectionFactory<AsyncConn> {
public:
    std::shared_ptr<std::atomic<std::uint64_t>> next = std::make_shared<std::atomic<std::uint64_t>>(1);
    Task<AsyncConn> create() override { co_return AsyncConn{next->fetch_add(1)}; }
};

PoolConfig plain(std::size_t max_size) {
    PoolConfig cfg;
    cfg.max_size = max_size;
    cfg.maintenance_interval = std::nullopt;
    cfg.breaker = std::nullopt;
    return cfg;
}

}  // namespace

TEST(AsyncPoolSmoke, AcquireReleaseReuse) {
    sync_wait([]() -> Task<void> {
        AsyncPoolOptions<AsyncConn> opts;
        opts.clock = std::make_shared<ManualClock>(1000.0);
        opts.rng = std::make_unique<SystemRng>(1);
        AsyncConnectionPool<AsyncConn> pool(std::make_shared<CountingFactory>(), plain(2),
                                            std::move(opts));
        AsyncConn a = co_await pool.acquire();
        EXPECT_GE(a.id, 1u);
        co_await pool.release(a);
        AsyncConn b = co_await pool.acquire();
        EXPECT_EQ(a.id, b.id);  // reused
        co_await pool.release(b);
        auto s = pool.stats();
        EXPECT_EQ(s.created, 1u);
        EXPECT_EQ(s.acquired, 2u);
        co_await pool.close();
        co_return;
    }());
}
