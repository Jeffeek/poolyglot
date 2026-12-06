// The hand-rolled, zero-dependency coroutine kit the async pool is built on — the C++ analog
// of the sibling ports' `AsyncCondition`/`Notify` primitives (TypeScript's async-primitives,
// Rust's tokio `Notify`). Everything here is minimal and purpose-built for the pool: there is
// no generic executor, work-stealing, or I/O reactor — just a lazy `Task<T>`, a cooperative
// single-thread `Executor` that drives tasks and fires timers, an `AsyncCondition` for waiter
// wakeups, and `sync_wait` to run a task to completion.
//
// Concurrency model (deliberately single-threaded, like the TypeScript port's event loop):
// one `Executor` owns a ready-queue of coroutine handles and a timer min-heap. Tasks run
// cooperatively — `co_await` suspends, the executor resumes. Because only one thread ever
// touches coroutine handles, there is no handle data race (the hazard a multi-threaded design
// would face); cancellation is "destroy the Task", which runs coroutine-frame-local RAII
// guards exactly like Rust dropping a future.
#ifndef CONNPOOL_POOLS_ASYNC_PRIMITIVES_HPP
#define CONNPOOL_POOLS_ASYNC_PRIMITIVES_HPP

#include <coroutine>
#include <cstdint>
#include <deque>
#include <exception>
#include <optional>
#include <queue>
#include <type_traits>
#include <utility>
#include <vector>

namespace connpool {

// The cooperative executor: a ready-queue of coroutine handles plus a timer min-heap keyed by
// logical tick order. `sync_wait` owns one on the stack and pumps it. Single-threaded: all
// resumes happen on the thread that calls `run_until`.
class Executor {
public:
    // Schedules `h` to be resumed on the next pump.
    void schedule(std::coroutine_handle<> h) { ready_.push_back(h); }

    // Schedules `h` to be resumed after `delay_ticks` logical timer firings. Real time is not
    // used here: the async pool maps every real-time wait onto either an immediate schedule
    // (logical clock) or a timer slot that the executor fires in deadline order. `seq` breaks
    // ties so equal deadlines fire in registration order (FIFO), matching a real timer wheel.
    // Returns a token the caller can use to cancel the timer if its waiter is destroyed.
    std::uint64_t schedule_timer(double deadline, std::coroutine_handle<> h) {
        std::uint64_t token = next_token_++;
        timers_.push(Timer{deadline, token, h});
        return token;
    }

    // Cancels a pending timer (the waiter was destroyed before it fired).
    void cancel_timer(std::uint64_t token) { cancelled_.push_back(token); }

    // Runs until `done` returns true or no work remains. Returns true if it stopped because
    // `done` became true.
    template <class DoneFn>
    bool run_until(DoneFn done) {
        while (!done()) {
            if (!ready_.empty()) {
                auto h = ready_.front();
                ready_.pop_front();
                if (h && !h.done()) {
                    h.resume();
                }
                continue;
            }
            if (fire_next_timer()) {
                continue;
            }
            return false;  // deadlocked / no more work and not done
        }
        return true;
    }

private:
    struct Timer {
        double deadline;
        std::uint64_t token;
        std::coroutine_handle<> h;
        bool operator>(const Timer& other) const {
            if (deadline != other.deadline) {
                return deadline > other.deadline;
            }
            return token > other.token;
        }
    };

    bool is_cancelled(std::uint64_t token) {
        for (auto it = cancelled_.begin(); it != cancelled_.end(); ++it) {
            if (*it == token) {
                cancelled_.erase(it);
                return true;
            }
        }
        return false;
    }

    bool fire_next_timer() {
        while (!timers_.empty()) {
            Timer t = timers_.top();
            timers_.pop();
            if (is_cancelled(t.token)) {
                continue;
            }
            if (t.h && !t.h.done()) {
                t.h.resume();
            }
            return true;
        }
        return false;
    }

    std::deque<std::coroutine_handle<>> ready_;
    std::priority_queue<Timer, std::vector<Timer>, std::greater<>> timers_;
    std::vector<std::uint64_t> cancelled_;
    std::uint64_t next_token_ = 1;
};

// Thread-local pointer to the executor currently pumping, so awaiters can reach it. Single-
// threaded cooperative model: exactly one executor is active per thread while `sync_wait` runs.
inline Executor*& current_executor() {
    thread_local Executor* exec = nullptr;
    return exec;
}

// A lazy, single-owner, single-await coroutine. `co_await`ing it runs it to completion and
// yields its value (or rethrows). Destroying an incomplete Task destroys its frame, running
// coroutine-local destructors at the current suspend point — this is the cancellation hook.
template <class T>
class Task {
public:
    struct promise_type {
        std::optional<T> value_;
        std::exception_ptr error_;
        std::coroutine_handle<> continuation_;

        Task get_return_object() {
            return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }

        struct FinalAwaiter {
            bool await_ready() noexcept { return false; }
            std::coroutine_handle<> await_suspend(
                std::coroutine_handle<promise_type> h) noexcept {
                auto cont = h.promise().continuation_;
                if (cont) {
                    return cont;  // symmetric transfer to the awaiting coroutine
                }
                return std::noop_coroutine();
            }
            void await_resume() noexcept {}  // coverage-ignore: FinalAwaiter epilogue; no instrumented region on the empty body
        };
        FinalAwaiter final_suspend() noexcept { return {}; }

        void return_value(T v) { value_ = std::move(v); }
        void unhandled_exception() { error_ = std::current_exception(); }
    };

    Task() = default;
    explicit Task(std::coroutine_handle<promise_type> h) : handle_(h) {}
    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;
    Task(Task&& other) noexcept : handle_(other.handle_) { other.handle_ = nullptr; }
    Task& operator=(Task&& other) noexcept {
        if (this != &other) {
            if (handle_) {
                handle_.destroy();
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }
    ~Task() {
        if (handle_) {
            handle_.destroy();
        }
    }

    // Awaiter: suspend the caller, resume the sub-task via symmetric transfer.
    bool await_ready() const noexcept { return false; }
    std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
        handle_.promise().continuation_ = caller;
        return handle_;  // symmetric transfer into the sub-task
    }
    T await_resume() {
        if (handle_.promise().error_) {
            std::rethrow_exception(handle_.promise().error_);
        }
        return std::move(*handle_.promise().value_);
    }

    [[nodiscard]] std::coroutine_handle<promise_type> handle() const { return handle_; }

private:
    std::coroutine_handle<promise_type> handle_ = nullptr;
};

// void specialization.
template <>
class Task<void> {
public:
    struct promise_type {
        std::exception_ptr error_;
        std::coroutine_handle<> continuation_;

        Task get_return_object() {
            return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }

        struct FinalAwaiter {
            bool await_ready() noexcept { return false; }
            std::coroutine_handle<> await_suspend(
                std::coroutine_handle<promise_type> h) noexcept {
                auto cont = h.promise().continuation_;
                if (cont) {
                    return cont;
                }
                return std::noop_coroutine();
            }
            void await_resume() noexcept {}  // coverage-ignore: FinalAwaiter epilogue; no instrumented region on the empty body
        };
        FinalAwaiter final_suspend() noexcept { return {}; }

        void return_void() {}
        void unhandled_exception() { error_ = std::current_exception(); }
    };

    Task() = default;
    explicit Task(std::coroutine_handle<promise_type> h) : handle_(h) {}
    Task(const Task&) = delete;
    Task& operator=(const Task&) = delete;
    Task(Task&& other) noexcept : handle_(other.handle_) { other.handle_ = nullptr; }
    Task& operator=(Task&& other) noexcept {
        if (this != &other) {
            if (handle_) {
                handle_.destroy();
            }
            handle_ = other.handle_;
            other.handle_ = nullptr;
        }
        return *this;
    }
    ~Task() {
        if (handle_) {
            handle_.destroy();
        }
    }

    bool await_ready() const noexcept { return false; }
    std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
        handle_.promise().continuation_ = caller;
        return handle_;
    }
    void await_resume() {
        if (handle_.promise().error_) {
            std::rethrow_exception(handle_.promise().error_);
        }
    }

    [[nodiscard]] std::coroutine_handle<promise_type> handle() const { return handle_; }

private:
    std::coroutine_handle<promise_type> handle_ = nullptr;
};

// Drives `task` to completion on a fresh Executor and returns its result. This is the only
// "driver" exposed — tests and examples call it; there is no background runtime. Equivalent to
// the sibling ports running their async pool under a single-threaded event loop.
template <class T>
T sync_wait(Task<T> task) {
    Executor exec;
    Executor* prev = current_executor();
    current_executor() = &exec;
    auto h = task.handle();
    exec.schedule(h);
    exec.run_until([&] { return h.done(); });
    current_executor() = prev;
    if constexpr (std::is_void_v<T>) {
        if (h.promise().error_) {
            std::rethrow_exception(h.promise().error_);
        }
    } else {
        if (h.promise().error_) {
            std::rethrow_exception(h.promise().error_);
        }
        return std::move(*h.promise().value_);
    }
}

// An await-able condition variable — the twin of Python's `asyncio.Condition` / Rust's tokio
// `Notify` / the TS port's `AsyncCondition`. A coroutine `co_await`s `wait(timeout)` to suspend
// until another coroutine calls `notify_one`/`notify_all`, or until the timeout fires. On the
// single-threaded executor, `notify_*` just schedules the woken handles onto the ready queue
// (so it is safe to call while holding the pool's state lock — the handles run later, after the
// lock is released and the executor pumps). The timeout is a logical ordering against other
// timers, not a real-time wait: a timeout only fires when the executor has nothing else
// runnable, which is exactly "genuinely blocked".
//
// The `wait` awaiter unlinks itself on destruction (the C++ analog of tokio `Notified`'s Drop /
// the TS waiter cleanup), so a cancelled waiter — one whose coroutine frame is destroyed before
// it resumes — never leaves a dangling handle in the waiter list.
class AsyncCondition {
public:
    // Outcome of a wait: woken by notify, or the timeout fired.
    enum class WaitResult { Notified, TimedOut };

    class WaitAwaiter {
    public:
        WaitAwaiter(AsyncCondition* cond, std::optional<double> timeout_deadline)
            : cond_(cond), deadline_(timeout_deadline) {}

        WaitAwaiter(const WaitAwaiter&) = delete;
        WaitAwaiter& operator=(const WaitAwaiter&) = delete;

        ~WaitAwaiter() {
            // Cancellation / normal teardown: ensure we are not left linked anywhere.
            if (linked_) {
                cond_->unlink(this);
                linked_ = false;
            }
            if (has_timer_ && !fired_) {
                if (auto* e = current_executor()) {
                    e->cancel_timer(timer_token_);
                }
            }
        }

        bool await_ready() const noexcept { return false; }

        void await_suspend(std::coroutine_handle<> h) {
            handle_ = h;
            linked_ = true;
            cond_->link(this);
            if (deadline_.has_value()) {
                if (auto* e = current_executor()) {
                    has_timer_ = true;
                    timer_token_ = e->schedule_timer(*deadline_, h);
                }
            }
        }

        WaitResult await_resume() {
            return notified_ ? WaitResult::Notified : WaitResult::TimedOut;
        }

        // Called by the condition when notifying this waiter.
        void wake_notified() {
            if (fired_) {
                return;  // coverage-ignore: single-resume guard; a notified waiter is unlinked and its timer cancelled, so no path wakes it twice
            }  // coverage-ignore: brace of the unreachable guard above
            fired_ = true;
            notified_ = true;
            linked_ = false;
            if (has_timer_) {
                if (auto* e = current_executor()) {
                    e->cancel_timer(timer_token_);
                }
            }
            if (auto* e = current_executor()) {
                e->schedule(handle_);
            }
        }

    private:
        friend class AsyncCondition;
        AsyncCondition* cond_;
        std::optional<double> deadline_;
        std::coroutine_handle<> handle_;
        std::uint64_t timer_token_ = 0;
        bool has_timer_ = false;
        bool linked_ = false;
        bool notified_ = false;
        bool fired_ = false;  // woken by notify OR timer — resume happens exactly once
    };

    // Suspends until notified or (optionally) the timeout deadline. `timeout_deadline` is an
    // executor ordering key (nullopt = wait forever).
    WaitAwaiter wait(std::optional<double> timeout_deadline) {
        return WaitAwaiter(this, timeout_deadline);
    }

    // Wakes one waiter (FIFO). Schedules it onto the ready queue.
    void notify_one() {
        if (!waiters_.empty()) {
            WaitAwaiter* w = waiters_.front();
            waiters_.pop_front();
            w->wake_notified();
        }
    }

    // Wakes every current waiter.
    void notify_all() {
        std::deque<WaitAwaiter*> batch;
        batch.swap(waiters_);
        for (auto* w : batch) {
            w->wake_notified();
        }
    }

private:
    void link(WaitAwaiter* w) { waiters_.push_back(w); }

    void unlink(WaitAwaiter* w) {
        for (auto it = waiters_.begin(); it != waiters_.end(); ++it) {
            if (*it == w) {
                waiters_.erase(it);
                return;
            }
        }
    }

    std::deque<WaitAwaiter*> waiters_;
};

}  // namespace connpool

#endif  // CONNPOOL_POOLS_ASYNC_PRIMITIVES_HPP
