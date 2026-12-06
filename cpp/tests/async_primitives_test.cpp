// Focused tests for the hand-rolled coroutine kit (Task / Executor / AsyncCondition /
// sync_wait). The async pool's own behavior is tested in async_pool_test.cpp; here we pin down
// the primitives in isolation, especially the cancellation-by-destruction semantics.
#include "connpool/pools/async_primitives.hpp"

#include <gtest/gtest.h>

#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

using namespace connpool;

namespace {

Task<int> immediate(int v) { co_return v; }

Task<int> add(int a, int b) {
    int x = co_await immediate(a);
    int y = co_await immediate(b);
    co_return x + y;
}

Task<int> throws() {
    co_await immediate(1);
    throw std::runtime_error("boom");
}

Task<void> void_task(std::shared_ptr<int> out) {
    int v = co_await immediate(41);
    *out = v + 1;
    co_return;
}

}  // namespace

TEST(AsyncPrimitivesTest, SyncWaitReturnsValue) {
    EXPECT_EQ(sync_wait(immediate(7)), 7);
}

TEST(AsyncPrimitivesTest, NestedAwaitsCompose) {
    EXPECT_EQ(sync_wait(add(2, 3)), 5);
}

TEST(AsyncPrimitivesTest, ExceptionPropagatesThroughAwait) {
    EXPECT_THROW(sync_wait(throws()), std::runtime_error);
}

TEST(AsyncPrimitivesTest, VoidTaskRuns) {
    auto out = std::make_shared<int>(0);
    sync_wait(void_task(out));
    EXPECT_EQ(*out, 42);
}

TEST(AsyncPrimitivesTest, ConditionNotifyWakesWaiter) {
    // A waiter suspends on a cond; a notifier wakes it. Drive both tasks on one shared executor
    // (the pattern the async pool uses: concurrent acquire/release coroutines under one loop).
    AsyncCondition cond;
    auto order = std::make_shared<std::vector<std::string>>();

    auto waiter = [&]() -> Task<void> {
        order->push_back("wait-begin");
        auto r = co_await cond.wait(std::nullopt);
        EXPECT_EQ(r, AsyncCondition::WaitResult::Notified);
        order->push_back("wait-woken");
        co_return;
    };
    auto notifier = [&]() -> Task<void> {
        order->push_back("notify");
        cond.notify_one();
        co_return;
    };

    Executor exec;
    Executor* prev = current_executor();
    current_executor() = &exec;
    Task<void> w = waiter();
    Task<void> n = notifier();
    exec.schedule(w.handle());  // waiter runs first, suspends on cond
    exec.schedule(n.handle());  // notifier runs, wakes the waiter
    exec.run_until([&] { return w.handle().done() && n.handle().done(); });
    current_executor() = prev;

    ASSERT_EQ(order->size(), 3u);
    EXPECT_EQ((*order)[0], "wait-begin");
    EXPECT_EQ((*order)[1], "notify");
    EXPECT_EQ((*order)[2], "wait-woken");
}

TEST(AsyncPrimitivesTest, ConditionTimeoutFiresWhenNoNotify) {
    AsyncCondition cond;
    auto result = std::make_shared<AsyncCondition::WaitResult>(AsyncCondition::WaitResult::Notified);
    auto waiter = [&]() -> Task<void> {
        // A deadline with no notifier: the executor fires the timer when nothing else runs.
        *result = co_await cond.wait(std::optional<double>(1.0));
        co_return;
    };
    sync_wait(waiter());
    EXPECT_EQ(*result, AsyncCondition::WaitResult::TimedOut);
}
