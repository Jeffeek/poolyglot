#include "connpool/observability/events.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <stdexcept>
#include <vector>

using namespace connpool;

namespace {

struct Counting : PoolListener<std::uint32_t> {
    std::shared_ptr<std::atomic<int>> count;
    explicit Counting(std::shared_ptr<std::atomic<int>> c) : count(std::move(c)) {}
    void on_acquire_timeout(double) override { count->fetch_add(1); }
};

struct Panicky : PoolListener<std::uint32_t> {
    void on_acquire_timeout(double) override { throw std::runtime_error("listener boom"); }
};

}  // namespace

TEST(EventsTest, DefaultHooksAreNoops) {
    struct Noop : PoolListener<std::uint32_t> {};
    Noop n;
    PooledConnection<std::uint32_t> pc(1u, 0.0, std::nullopt);
    // None of these should throw or do anything observable.
    n.on_connection_created(pc, 0.1);
    n.on_connection_closed(pc, CloseReason::Idle);
    std::runtime_error e("x");
    n.on_create_failed(e);
    n.on_acquired(pc, 0.1);
    n.on_released(pc, 0.1);
    n.on_acquire_timeout(0.1);
    n.on_connection_leak(pc, 0.1);
    n.on_breaker_state_change(BreakerState::Closed, BreakerState::Open);
    SUCCEED();
}

TEST(EventsTest, DispatchIsolatesThrowsAndReachesAll) {
    auto count = std::make_shared<std::atomic<int>>(0);
    std::vector<std::shared_ptr<PoolListener<std::uint32_t>>> vec;
    vec.push_back(std::make_shared<Counting>(count));
    vec.push_back(std::make_shared<Panicky>());
    vec.push_back(std::make_shared<Counting>(count));
    Listeners<std::uint32_t> listeners(std::move(vec));

    // The panicky listener in the middle must not stop the two counting ones.
    listeners.safe([](PoolListener<std::uint32_t>& l) { l.on_acquire_timeout(1.0); });
    EXPECT_EQ(count->load(), 2);
}

TEST(EventsTest, BreakerChangeDispatches) {
    auto count = std::make_shared<std::atomic<int>>(0);
    struct Watch : PoolListener<std::uint32_t> {
        std::shared_ptr<std::atomic<int>> count;
        BreakerState last_old = BreakerState::Closed;
        BreakerState last_new = BreakerState::Closed;
        explicit Watch(std::shared_ptr<std::atomic<int>> c) : count(std::move(c)) {}
        void on_breaker_state_change(BreakerState o, BreakerState n) override {
            last_old = o;
            last_new = n;
            count->fetch_add(1);
        }
    };
    auto watch = std::make_shared<Watch>(count);
    std::vector<std::shared_ptr<PoolListener<std::uint32_t>>> vec{watch};
    Listeners<std::uint32_t> listeners(std::move(vec));
    listeners.breaker_change(BreakerState::Closed, BreakerState::Open);
    EXPECT_EQ(count->load(), 1);
    EXPECT_EQ(watch->last_old, BreakerState::Closed);
    EXPECT_EQ(watch->last_new, BreakerState::Open);
}
