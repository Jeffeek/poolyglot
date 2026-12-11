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

// --- pools/async_primitives.hpp: timer cancellation is skipped by fire_next_timer's loop ---

TEST(AsyncPrimitivesTest, CancelledTimerIsSkippedAndNextTimerFires) {
    // Two waiters, both parked with pending timers, with the first's deadline earlier so it
    // sits at the top of the timer min-heap. The first task is then destroyed WHILE STILL
    // PARKED (never resumed) by a third, always-ready task that runs before either timer could
    // fire — its ~WaitAwaiter cancels the still-pending timer. fire_next_timer must then pop
    // that cancelled entry, find it via `is_cancelled`, `continue`, and fire the second
    // waiter's timer instead.
    AsyncCondition cond;
    bool second_timed_out = false;

    Executor exec;
    Executor* prev = current_executor();
    current_executor() = &exec;

    auto first = std::make_unique<Task<void>>([&]() -> Task<void> {
        co_await cond.wait(std::optional<double>(1.0));
        co_return;
    }());
    exec.schedule(first->handle());

    Task<void> second = [&]() -> Task<void> {
        auto r = co_await cond.wait(std::optional<double>(2.0));
        second_timed_out = (r == AsyncCondition::WaitResult::TimedOut);
        co_return;
    }();
    exec.schedule(second.handle());

    // A ready (non-timer) task that destroys `first` while it's still parked, before the
    // executor ever needs to fall back to firing a timer.
    Task<void> canceller = [&]() -> Task<void> {
        first.reset();  // destroys first's Task -> cancels its still-pending timer
        co_return;
    }();
    exec.schedule(canceller.handle());

    exec.run_until([&] { return second.handle().done(); });
    current_executor() = prev;

    EXPECT_TRUE(second_timed_out);
}

// --- pools/async_primitives.hpp: Task<void> move-assignment destroys the prior handle ---

TEST(AsyncPrimitivesTest, TaskVoidMoveAssignDestroysPriorHandle) {
    auto out = std::make_shared<int>(0);
    Task<void> a = [out]() -> Task<void> {
        *out = 1;
        co_return;
    }();
    Task<void> b = [out]() -> Task<void> {
        *out = 2;
        co_return;
    }();
    a = std::move(b);  // destroys a's original handle before taking b's
    sync_wait(std::move(a));
    EXPECT_EQ(*out, 2);
}

// --- pools/async_primitives.hpp: Task<void>::await_resume rethrows through co_await ---

namespace {
Task<void> void_throws() {
    co_await std::suspend_never{};
    throw std::runtime_error("void boom");
}

Task<void> awaits_void_throw() {
    co_await void_throws();
    co_return;
}
}  // namespace

TEST(AsyncPrimitivesTest, VoidTaskExceptionPropagatesThroughAwait) {
    EXPECT_THROW(sync_wait(awaits_void_throw()), std::runtime_error);
}

// --- pools/async_primitives.hpp: AsyncCondition::unlink erases a specific waiter from a
// multi-waiter list (not just the front) when its Task is destroyed before notify. ---

TEST(AsyncPrimitivesTest, UnlinkRemovesDestroyedWaiterAmongMultiple) {
    AsyncCondition cond;
    bool b_woken = false;

    Executor exec;
    Executor* prev = current_executor();
    current_executor() = &exec;

    Task<void> b = [&]() -> Task<void> {
        auto r = co_await cond.wait(std::nullopt);
        b_woken = (r == AsyncCondition::WaitResult::Notified);
        co_return;
    }();
    exec.schedule(b.handle());
    exec.run_until([&] { return b.handle().done(); });  // b parks, linked second

    {
        Task<void> a = [&]() -> Task<void> {
            co_await cond.wait(std::nullopt);
            co_return;
        }();
        exec.schedule(a.handle());
        exec.run_until([&] { return a.handle().done(); });  // a parks, linked first... but we
        // actually want a destroyed while b is still linked; destroy it now mid-wait.
    }
    // a destroyed above -> unlink(a) must search past the list (b was linked before a's
    // destruction reordered nothing) and erase a's entry specifically.

    cond.notify_one();
    exec.run_until([&] { return b.handle().done(); });
    current_executor() = prev;

    EXPECT_TRUE(b_woken);
}

// --- pools/async_primitives.hpp: Task moves with null handles and self-move ---

TEST(AsyncPrimitivesTest, TaskMovesNullHandleAndSelfMove) {
    Task<int> a = immediate(3);
    Task<int> b = std::move(a);  // a is now null; its destructor skips destroy()
    Task<int> c;                 // default-constructed: null handle
    c = std::move(b);            // move-assign into a null handle
    Task<int>& alias = c;
    c = std::move(alias);        // self-move is a no-op
    Task<int> d = immediate(9);
    d = std::move(c);            // destroys d's own handle before taking c's
    EXPECT_EQ(sync_wait(std::move(d)), 3);
}

TEST(AsyncPrimitivesTest, TaskVoidMoveIntoEmptyAndSelfMove) {
    auto out = std::make_shared<int>(0);
    Task<void> a = void_task(out);
    Task<void> b;
    b = std::move(a);
    Task<void>& alias = b;
    b = std::move(alias);
    sync_wait(std::move(b));
    EXPECT_EQ(*out, 42);
}

// --- pools/async_primitives.hpp: the executor skips null and finished handles ---

TEST(AsyncPrimitivesTest, ExecutorSkipsNullAndFinishedHandles) {
    Task<int> t = immediate(1);
    auto h = t.handle();
    Executor exec;
    exec.schedule(h);
    exec.run_until([&] { return h.done(); });
    ASSERT_TRUE(h.done());

    exec.schedule(std::coroutine_handle<>{});
    exec.schedule(h);
    exec.schedule_timer(1.0, std::coroutine_handle<>{});
    exec.schedule_timer(2.0, h);
    EXPECT_FALSE(exec.run_until([] { return false; }));  // drains everything, resumes nothing
}

// --- pools/async_primitives.hpp: waiters suspended or woken with no executor running ---

namespace {
Task<void> wait_on(AsyncCondition& cond, std::optional<double> deadline) {
    co_await cond.wait(deadline);
}
}  // namespace

TEST(AsyncPrimitivesTest, TimedWaitWithoutExecutorRegistersNoTimer) {
    ASSERT_EQ(current_executor(), nullptr);
    AsyncCondition cond;
    Task<void> t = wait_on(cond, 1.0);
    t.handle().resume();  // parks on cond; no executor, so no timer
    EXPECT_FALSE(t.handle().done());
    cond.notify_one();    // nothing to schedule onto
    EXPECT_FALSE(t.handle().done());
}

TEST(AsyncPrimitivesTest, TimedWaiterOutlivesItsExecutor) {
    AsyncCondition cond;
    Task<void> notified = wait_on(cond, 1.0);
    Task<void> dropped = wait_on(cond, 2.0);
    Executor* prev = current_executor();
    {
        Executor exec;
        current_executor() = &exec;
        notified.handle().resume();  // parks with a timer on exec
        dropped.handle().resume();   // parks with a timer on exec
        current_executor() = prev;
    }
    ASSERT_EQ(current_executor(), nullptr);
    cond.notify_one();  // wakes `notified`: has a timer but no executor to cancel or schedule on
    EXPECT_FALSE(notified.handle().done());
    // `dropped` is destroyed at scope end with a pending timer and no executor to cancel it on.
}

TEST(AsyncPrimitivesTest, NotifyOneWithNoWaitersIsNoop) {
    AsyncCondition cond;
    EXPECT_NO_THROW(cond.notify_one());
}
