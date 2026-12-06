// `AsyncConnectionPool`: the async twin of `ConnectionPool`, built on the hand-rolled
// coroutine kit in `async_primitives.hpp` (zero runtime dependencies).
//
// Same model and rules as the blocking pool; the differences are the async idioms:
//
// - **Cancellation is "destroy the Task".** There is no cancellation token. A caller that
//   destroys an in-flight acquire Task never leaks a slot: coroutine-frame-local RAII guards
//   unwind a reserved slot (SlotGuard), return a briefly-borrowed connection (BorrowGuard), or
//   decrement the waiter count (WaiterGuard) when the frame is destroyed at its suspend point —
//   exactly like Rust's Drop guards firing when a future is dropped.
// - The injected Clock drives only logical time (lifetime, idle, breaker recovery, backoff);
//   waiter wakeups and timeouts are driven by the executor (AsyncCondition), not the clock.
// - `create_timeout` is enforced here; disposal (`close`) is awaited to completion.
//
// INVARIANT: the state mutex is never held across a `co_await` (it lives on the coroutine
// frame; a peer coroutine resuming on the same cooperative thread would otherwise deadlock).
// Every critical section is a short, suspension-free scope, mirroring the Rust port.
//
// `T` is pooled by value identity — copyable, equality-comparable, and `std::hash`-able.
#ifndef CONNPOOL_POOLS_ASYNC_POOL_HPP
#define CONNPOOL_POOLS_ASYNC_POOL_HPP

#include <cstdint>
#include <cstdio>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "connpool/core/clock.hpp"
#include "connpool/core/connection.hpp"
#include "connpool/core/errors.hpp"
#include "connpool/core/rng.hpp"
#include "connpool/core/timeouts.hpp"
#include "connpool/factories/async_factory.hpp"
#include "connpool/observability/events.hpp"
#include "connpool/observability/stats.hpp"
#include "connpool/policy/config.hpp"
#include "connpool/policy/lifecycle.hpp"
#include "connpool/pools/async_primitives.hpp"
#include "connpool/resilience/breaker.hpp"

namespace connpool {

// Options for constructing an async pool. All fields are optional. Move-only (holds a Rng).
template <class T>
struct AsyncPoolOptions {
    std::optional<std::string> name;
    std::shared_ptr<Clock> clock;
    std::unique_ptr<Rng> rng;
    std::vector<std::shared_ptr<PoolListener<T>>> listeners;
};

template <class T>
class AsyncConnectionPool {
public:
    AsyncConnectionPool(std::shared_ptr<AsyncConnectionFactory<T>> factory, PoolConfig config,
                        AsyncPoolOptions<T> options = {}) {
        config.validate();
        inner_ = std::make_shared<Inner>(std::move(factory), std::move(config),
                                         std::move(options));
        inner_->install_breaker(inner_);
    }

    [[nodiscard]] const std::string& name() const { return inner_->name_; }

    // Warms up `min_size` connections. Idempotent. (There is no background maintenance task:
    // the library ships no runtime — call run_maintenance() from your own scheduler. Recorded
    // as a deliberate limit in the README.)
    Task<void> open() { return inner_->open(inner_); }

    // Closes idle connections now; checked-out ones close on release. Idempotent. `timeout`
    // (nullopt = don't wait) drains gracefully up to that many seconds.
    Task<void> close(std::optional<double> timeout = std::nullopt) {
        return inner_->close(timeout);
    }

    [[nodiscard]] bool is_closed() const { return inner_->is_closed(); }

    // Gets a connection, honoring cancellation (destroy the Task) and the acquire timeout.
    Task<T> acquire(Timeout timeout = Timeout::unset()) { return inner_->acquire(inner_, timeout); }

    Task<void> release(T conn) { return inner_->release(std::move(conn), false, nullptr); }
    Task<void> discard(T conn) { return inner_->release(std::move(conn), true, nullptr); }
    Task<void> release_with_error(T conn, const std::exception& error) {
        // The error reference must outlive the awaited Task; callers keep it alive across await.
        return inner_->release(std::move(conn), false, &error);
    }

    [[nodiscard]] PoolStats stats() { return inner_->stats_snapshot(); }

    Task<void> run_maintenance() { return inner_->run_maintenance(); }

private:
    struct State {
        std::vector<PooledConnection<T>> idle;
        std::unordered_map<T, PooledConnection<T>> checked_out;
        std::size_t size = 0;
        std::size_t waiters = 0;
        bool closed = false;
        bool opened = false;
    };

    struct Inner {
        std::string name_;
        std::shared_ptr<AsyncConnectionFactory<T>> factory_;
        PoolConfig cfg_;
        std::shared_ptr<Clock> clock_;
        std::mutex rng_mu_;
        std::unique_ptr<Rng> rng_;

        mutable std::mutex state_mu_;
        AsyncCondition notify_;
        State state_;

        std::shared_ptr<StatsCollector<T>> stats_;
        Listeners<T> events_;
        std::optional<CircuitBreaker> breaker_;

        Inner(std::shared_ptr<AsyncConnectionFactory<T>> factory, PoolConfig config,
              AsyncPoolOptions<T> options)
            : name_(options.name.has_value() ? *options.name : "pool"),
              factory_(std::move(factory)),
              cfg_(std::move(config)),
              clock_(options.clock ? options.clock : std::make_shared<SystemClock>()),
              rng_(options.rng ? std::move(options.rng) : std::make_unique<SystemRng>()),
              stats_(std::make_shared<StatsCollector<T>>()),
              events_(build_listeners(stats_, options.listeners)) {}

        static Listeners<T> build_listeners(
            std::shared_ptr<StatsCollector<T>> stats,
            const std::vector<std::shared_ptr<PoolListener<T>>>& extra) {
            std::vector<std::shared_ptr<PoolListener<T>>> all;
            all.push_back(std::move(stats));
            for (const auto& l : extra) {
                all.push_back(l);
            }
            return Listeners<T>(std::move(all));
        }

        void install_breaker(const std::shared_ptr<Inner>& self) {
            if (!cfg_.breaker.has_value()) {
                return;
            }
            std::weak_ptr<Inner> weak = self;
            auto cb = [weak](BreakerState old_state, BreakerState new_state) {
                if (auto p = weak.lock()) {
                    p->events_.breaker_change(old_state, new_state);
                }
            };
            breaker_.emplace(*cfg_.breaker, clock_, std::move(cb));
        }

        [[nodiscard]] bool is_closed() const {
            std::lock_guard<std::mutex> lock(state_mu_);
            return state_.closed;
        }

        PooledConnection<T> new_conn(T raw, double now) {
            std::lock_guard<std::mutex> lock(rng_mu_);
            return new_connection(std::move(raw), cfg_, now, *rng_);
        }

        double retry_delay(std::uint32_t attempt) {
            std::lock_guard<std::mutex> lock(rng_mu_);
            return cfg_.retry.delay_for(attempt, *rng_);
        }

        void free_slot() {
            std::lock_guard<std::mutex> lock(state_mu_);
            state_.size -= 1;
            notify_.notify_all();
        }

        Task<void> open(std::shared_ptr<Inner> self) {
            // `self` is held on the coroutine frame so Inner outlives this awaited Task.
            (void)self;
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                if (state_.closed) {
                    throw PoolClosedError("pool \"" + name_ + "\" is closed");
                }
                if (state_.opened) {
                    co_return;
                }
                state_.opened = true;
            }
            co_await fill_to_min();  // coverage-ignore: llvm-cov attributes this co_await region to line 193
            co_return;
        }

        Task<void> close(std::optional<double> timeout) {
            std::vector<PooledConnection<T>> idle_taken;
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                if (state_.closed) {
                    co_return;
                }
                state_.closed = true;
                idle_taken = std::move(state_.idle);
                state_.idle.clear();
                notify_.notify_all();
            }
            if (timeout.has_value()) {
                double deadline = clock_->monotonic() + *timeout;
                while (true) {
                    {
                        std::lock_guard<std::mutex> lock(state_mu_);
                        if (state_.checked_out.empty()) {
                            break;
                        }
                    }
                    double left = deadline - clock_->monotonic();
                    if (left <= 0.0) {
                        break;
                    }
                    co_await notify_.wait(std::optional<double>(clock_->monotonic() + left));
                }
            }
            for (auto& pooled : idle_taken) {
                co_await destroy_detached(std::move(pooled), CloseReason::PoolClosed);
            }
            co_return;
        }

        // Frees a reserved-but-unfilled slot if the acquire Task is destroyed before commit().
        struct SlotGuard {
            Inner* inner;
            bool armed = true;
            explicit SlotGuard(Inner* i) : inner(i) {}
            SlotGuard(const SlotGuard&) = delete;
            SlotGuard& operator=(const SlotGuard&) = delete;
            void commit() { armed = false; }
            ~SlotGuard() {
                if (armed) {
                    std::lock_guard<std::mutex> lock(inner->state_mu_);
                    inner->state_.size -= 1;
                    inner->notify_.notify_all();
                }
            }
        };

        // Returns a briefly-borrowed connection to idle (or frees the slot if the pool closed)
        // if the acquire Task is destroyed during borrow validation.
        struct BorrowGuard {
            Inner* inner;
            T key;
            bool armed = true;
            BorrowGuard(Inner* i, T k) : inner(i), key(std::move(k)) {}
            BorrowGuard(const BorrowGuard&) = delete;
            BorrowGuard& operator=(const BorrowGuard&) = delete;
            void commit() { armed = false; }
            ~BorrowGuard() {
                if (!armed) {
                    return;
                }
                std::lock_guard<std::mutex> lock(inner->state_mu_);
                auto it = inner->state_.checked_out.find(key);
                if (it == inner->state_.checked_out.end()) {
                    return;  // coverage-ignore: a borrowed conn stays in checked_out until its guard commits, so an armed guard always finds it (the Rust twin asserts via .expect)
                }  // coverage-ignore: brace of the unreachable guard above
                PooledConnection<T> p = std::move(it->second);
                inner->state_.checked_out.erase(it);
                if (inner->state_.closed) {
                    inner->state_.size -= 1;
                } else {
                    p.mark_returned(inner->clock_->monotonic());
                    inner->state_.idle.push_back(std::move(p));
                }
                inner->notify_.notify_all();
            }
        };

        // Decrements the waiter count when the acquire Task resumes or is destroyed while blocked.
        struct WaiterGuard {
            Inner* inner;
            bool armed = true;
            explicit WaiterGuard(Inner* i) : inner(i) {}
            WaiterGuard(const WaiterGuard&) = delete;
            WaiterGuard& operator=(const WaiterGuard&) = delete;
            ~WaiterGuard() {
                if (armed) {
                    std::lock_guard<std::mutex> lock(inner->state_mu_);
                    inner->state_.waiters -= 1;
                }
            }
        };

        Task<T> acquire(std::shared_ptr<Inner> self, Timeout timeout) {
            // `self` is held on the coroutine frame so Inner outlives this awaited Task.
            double started = clock_->monotonic();
            std::optional<double> deadline = timeout.compute_deadline(cfg_.acquire_timeout, started);
            T key;
            try {
                key = co_await acquire_loop(self, deadline);
            } catch (const PoolTimeoutError&) {
                double waited = clock_->monotonic() - started;
                events_.safe([&](PoolListener<T>& l) { l.on_acquire_timeout(waited); });
                throw;
            }
            double now = clock_->monotonic();
            T raw;
            std::optional<PooledConnection<T>> ev;
            double wait = 0.0;
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                auto it = state_.checked_out.find(key);
                it->second.mark_checked_out(now);
                raw = it->second.raw();
                ev = it->second;
                wait = now - started;
            }
            events_.safe([&](PoolListener<T>& l) { l.on_acquired(*ev, wait); });
            co_return raw;
        }

        // reserved + key: a reused idle conn, or a freshly reserved slot.
        struct Taken {
            bool reserved;
            T key;
        };

        Task<T> acquire_loop(std::shared_ptr<Inner> self, std::optional<double> deadline) {
            (void)self;  // held on the frame to keep Inner alive across awaits
            while (true) {
                Taken taken = co_await take_idle_or_reserve(deadline);
                if (taken.reserved) {
                    SlotGuard slot(this);
                    auto created = co_await create(deadline);
                    // No co_await between here and register_new — the slot's only cancellation
                    // window is while reserved-but-empty, so commit() closes it safely.
                    slot.commit();
                    co_return co_await register_new(std::move(created.first), created.second);
                }
                BorrowGuard guard(this, taken.key);
                auto reason = co_await check_borrow(taken.key);
                guard.commit();
                if (!reason.has_value()) {
                    co_return taken.key;
                }
                co_await destroy_by_key(taken.key, *reason);
            }
        }

        Task<Taken> take_idle_or_reserve(std::optional<double> deadline) {
            while (true) {
                std::optional<double> left;
                {
                    std::lock_guard<std::mutex> lock(state_mu_);
                    if (state_.closed) {
                        throw PoolClosedError("pool \"" + name_ + "\" is closed");
                    }
                    if (auto conn = pop_idle(state_.idle, cfg_.idle_strategy)) {
                        T key = conn->raw();
                        state_.checked_out.emplace(key, std::move(*conn));
                        co_return Taken{false, key};
                    }
                    if (state_.size < cfg_.max_size) {
                        state_.size += 1;
                        co_return Taken{true, T{}};
                    }
                    left = remaining(deadline, clock_->monotonic());
                    if (left.has_value() && *left <= 0.0) {
                        throw PoolTimeoutError("pool \"" + name_ +
                                               "\": no connection available (max_size=" +
                                               std::to_string(cfg_.max_size) + ")");
                    }
                    if (cfg_.max_waiters.has_value() && state_.waiters >= *cfg_.max_waiters) {
                        throw PoolExhaustedError("pool \"" + name_ +
                                                 "\": waiter queue full (max_waiters=" +
                                                 std::to_string(*cfg_.max_waiters) + ")");
                    }
                    state_.waiters += 1;
                }
                WaiterGuard wg(this);  // coverage-ignore: llvm-cov attributes this declaration's region to line 380
                std::optional<double> wake_deadline;
                if (left.has_value()) {
                    wake_deadline = clock_->monotonic() + (*left > 0.0 ? *left : 0.0);
                }
                co_await notify_.wait(wake_deadline);
                // wg decrements waiters on scope exit (normal resume or Task destruction).
            }
        }

        Task<std::optional<CloseReason>> check_borrow(T key) {
            double now = clock_->monotonic();
            std::optional<CloseReason> reason;
            bool need_validate = false;
            T raw;
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                auto it = state_.checked_out.find(key);
                reason = borrow_reason(it->second, cfg_, now);
                need_validate = needs_validation(it->second, cfg_, now);
                raw = it->second.raw();
            }
            if (reason.has_value()) {
                co_return reason;
            }
            if (need_validate) {
                bool healthy = co_await is_healthy(raw);
                if (!healthy) {
                    co_return std::optional<CloseReason>(CloseReason::Unhealthy);
                }
            }
            co_return std::nullopt;
        }

        Task<void> release(T conn, bool discard, const std::exception* error) {
            std::optional<PooledConnection<T>> pooled;
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                auto it = state_.checked_out.find(conn);
                if (it == state_.checked_out.end()) {
                    throw InvalidReleaseError(
                        "object is not checked out from this pool (double release?)");
                }
                pooled = std::move(it->second);
                state_.checked_out.erase(it);
            }
            double now = clock_->monotonic();  // coverage-ignore: llvm-cov attributes this to line 426
            double hold = pooled->hold_time(now);
            auto reason = co_await check_release(*pooled, conn, discard, error, now);
            events_.safe([&](PoolListener<T>& l) { l.on_released(*pooled, hold); });
            if (reason.has_value()) {
                co_await destroy_detached(std::move(*pooled), *reason);
            } else {
                auto back = park(std::move(*pooled), now);
                if (back.has_value()) {
                    co_await destroy_detached(std::move(*back), CloseReason::PoolClosed);
                }
            }
            co_return;
        }

        Task<std::optional<CloseReason>> check_release(const PooledConnection<T>& pooled,
                                                       const T& conn, bool discard,
                                                       const std::exception* error, double now) {
            if (discard) {
                co_return std::optional<CloseReason>(CloseReason::Discarded);
            }
            bool error_suspect = false;
            if (error != nullptr) {
                error_suspect = factory_->is_fatal_error(*error);
                if (!error_suspect) {
                    bool healthy = co_await is_healthy(conn);
                    error_suspect = !healthy;
                }
            }
            if (error_suspect) {
                co_return std::optional<CloseReason>(CloseReason::Error);
            }
            if (auto r = rotation_reason(pooled, cfg_, now)) {
                co_return r;
            }
            bool reset_ok = co_await reset_conn(conn);
            if (!reset_ok) {
                std::fprintf(stderr, "connpool: pool \"%s\": reset failed; discarding #%llu\n",
                             name_.c_str(), static_cast<unsigned long long>(pooled.id()));
                co_return std::optional<CloseReason>(CloseReason::ResetFailed);
            }
            co_return std::nullopt;
        }

        std::optional<PooledConnection<T>> park(PooledConnection<T> pooled, double now) {
            std::lock_guard<std::mutex> lock(state_mu_);
            if (state_.closed) {
                return pooled;
            }
            pooled.mark_returned(now);
            state_.idle.push_back(std::move(pooled));
            notify_.notify_all();
            return std::nullopt;
        }

        Task<std::pair<PooledConnection<T>, double>> create(std::optional<double> deadline) {
            double started = clock_->monotonic();
            T raw = co_await create_raw(deadline);
            double now = clock_->monotonic();
            co_return std::pair<PooledConnection<T>, double>(new_conn(std::move(raw), now),
                                                             now - started);
        }

        Task<T> register_new(PooledConnection<T> pooled, double created_in) {
            T key = pooled.raw();
            enum class Outcome { Closed, Duplicate, Ok };
            Outcome outcome;
            std::optional<PooledConnection<T>> ev;
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                if (state_.closed) {
                    outcome = Outcome::Closed;
                } else {
                    bool duplicate = state_.checked_out.count(key) > 0;
                    if (!duplicate) {
                        for (const auto& c : state_.idle) {
                            if (c.raw() == key) {
                                duplicate = true;
                                break;
                            }
                        }
                    }
                    if (duplicate) {
                        outcome = Outcome::Duplicate;
                    } else {
                        ev = pooled;
                        state_.checked_out.emplace(key, pooled);
                        outcome = Outcome::Ok;
                    }
                }
            }
            if (outcome == Outcome::Closed) {
                events_.safe(
                    [&](PoolListener<T>& l) { l.on_connection_created(pooled, created_in); });
                co_await destroy_detached(std::move(pooled), CloseReason::PoolClosed);
                throw PoolClosedError("pool \"" + name_ + "\" is closed");
            }
            if (outcome == Outcome::Duplicate) {
                free_slot();
                throw ConnectionCreateError(
                    "pool \"" + name_ +
                    "\": factory.create() returned an object the pool already manages; each "
                    "create must return a distinct connection");
            }
            events_.safe([&](PoolListener<T>& l) { l.on_connection_created(*ev, created_in); });
            co_return key;
        }

        // The tightest of create_timeout and the remaining acquire deadline (nullopt = no limit).
        std::optional<double> create_limit(std::optional<double> deadline) {
            std::optional<double> limit = cfg_.create_timeout;
            auto r = remaining(deadline, clock_->monotonic());
            if (r.has_value()) {
                limit = limit.has_value() ? std::min(*limit, *r) : *r;
            }
            if (limit.has_value()) {
                return std::max(0.0, *limit);
            }
            return std::nullopt;
        }

        // Create outcome discriminator (timeout vs factory error).
        enum class CreateErrKind { None, Timeout, Factory };

        Task<T> create_raw(std::optional<double> deadline) {
            if (breaker_.has_value()) {
                breaker_->before_call();
            }
            try {
                T raw = co_await create_with_retry(deadline);
                if (breaker_.has_value()) {
                    breaker_->record_success();
                }
                co_return raw;
            } catch (const ConnectionCreateError&) {
                if (breaker_.has_value()) {
                    breaker_->record_failure();
                }
                throw;
            } catch (...) {
                if (breaker_.has_value()) {
                    breaker_->record_abort();
                }
                throw;
            }
        }

        Task<T> create_with_retry(std::optional<double> deadline) {
            std::uint32_t attempt = 0;
            while (true) {
                if (is_closed()) {
                    throw PoolClosedError("pool \"" + name_ + "\" is closed");
                }
                attempt += 1;
                std::optional<double> limit = create_limit(deadline);

                CreateErrKind kind = CreateErrKind::None;
                std::exception_ptr cause;
                std::string what;
                bool retryable = false;
                T raw;
                try {
                    raw = co_await create_one(limit, &kind);
                } catch (const std::exception& e) {
                    cause = std::current_exception();
                    what = e.what();
                    retryable = cfg_.retry.should_retry(e);
                    kind = CreateErrKind::Factory;
                } catch (...) {
                    cause = std::current_exception();
                    what = "unknown error";
                    retryable = true;
                    kind = CreateErrKind::Factory;
                }
                if (kind == CreateErrKind::None) {
                    co_return raw;
                }

                if (kind == CreateErrKind::Timeout) {
                    auto left = remaining(deadline, clock_->monotonic());
                    if (left.has_value() && *left <= 0.0) {
                        throw PoolTimeoutError(
                            "pool \"" + name_ +
                            "\": acquire deadline reached while creating connection");
                    }
                    std::runtime_error timeout_err("create timed out");
                    events_.safe([&](PoolListener<T>& l) { l.on_create_failed(timeout_err); });
                    if (attempt >= cfg_.retry.max_attempts) {
                        throw ConnectionCreateError(
                            "pool \"" + name_ + "\": could not create connection after " +
                            std::to_string(attempt) + " attempt(s): create timed out");
                    }
                    auto stop = co_await backoff(attempt, deadline);
                    if (stop.has_value()) {
                        throw PoolTimeoutError(*stop);
                    }
                    continue;
                }

                // Factory error.
                events_.safe([&](PoolListener<T>& l) {
                    try {
                        std::rethrow_exception(cause);
                    } catch (const std::exception& e) {
                        l.on_create_failed(e);
                    } catch (...) {
                        std::runtime_error fallback("unknown error");
                        l.on_create_failed(fallback);
                    }
                });
                if (attempt >= cfg_.retry.max_attempts || !retryable) {
                    throw ConnectionCreateError(
                        "pool \"" + name_ + "\": could not create connection after " +
                            std::to_string(attempt) + " attempt(s): " + what,
                        cause);
                }
                auto stop = co_await backoff(attempt, deadline);
                if (stop.has_value()) {
                    throw PoolTimeoutError(*stop);
                }
            }
        }

        // Sleeps the retry backoff; returns a message if the deadline is reached first.
        Task<std::optional<std::string>> backoff(std::uint32_t attempt,
                                                  std::optional<double> deadline) {
            double delay = retry_delay(attempt);
            auto left = remaining(deadline, clock_->monotonic());
            if (left.has_value() && delay >= *left) {
                co_return std::optional<std::string>(
                    "pool \"" + name_ + "\": acquire deadline reached while retrying creation");
            }
            co_await sleep_logical(delay);
            co_return std::nullopt;
        }

        // Advances logical time (manual clock) and resumes immediately — the twin of Python's
        // `asyncio.sleep(0)` after advancing. For a real clock, schedules an executor timer.
        Task<void> sleep_logical(double seconds) {
            if (seconds <= 0.0) {
                co_return;
            }
            if (clock_->is_logical()) {
                clock_->advance_logical(seconds);
                co_return;
            }
            // Real clock: schedule a one-shot timer against the executor.
            double deadline = clock_->monotonic() + seconds;
            AsyncCondition one_shot;
            co_await one_shot.wait(std::optional<double>(deadline));
            co_return;
        }

        Task<T> create_one(std::optional<double> limit, CreateErrKind* kind) {
            // A create that completes synchronously (the common fake-factory case) never times
            // out. With a limit, we race the create against a deadline using an AsyncCondition:
            // a driver coroutine notifies it on completion, and the executor fires the deadline
            // timer only when nothing else is runnable (i.e. create is genuinely blocked). The
            // condition's single-resume guard settles the race; the `done` flag disambiguates a
            // notify that arrived before the wait (synchronous create) from a real timeout.
            if (!limit.has_value()) {
                T raw = co_await factory_->create();
                co_return raw;
            }
            double deadline = clock_->monotonic() + *limit;
            auto race = std::make_shared<Race>();
            AsyncCondition done;
            Task<void> driver = drive_create(race, &done);
            current_executor()->schedule(driver.handle());
            auto result = co_await done.wait(std::optional<double>(deadline));
            if (!race->done) {
                // Timer fired while the create was still blocked. Destroying `driver` on scope
                // exit tears down the in-flight create frame (its own cleanup runs).
                (void)result;
                *kind = CreateErrKind::Timeout;
                co_return T{};
            }
            if (race->error) {
                std::rethrow_exception(race->error);
            }
            co_return std::move(*race->value);
        }

        struct Race {
            bool done = false;
            std::optional<T> value;
            std::exception_ptr error;
        };

        // Runs the factory's create, stashing the outcome into `race`, then notifies `done`.
        Task<void> drive_create(std::shared_ptr<Race> race, AsyncCondition* done) {
            try {
                race->value = co_await factory_->create();
            } catch (...) {
                race->error = std::current_exception();
            }
            race->done = true;
            done->notify_one();
            co_return;
        }

        Task<bool> is_healthy(T raw) {
            try {
                bool ok = co_await factory_->validate(raw);
                co_return ok;
            } catch (...) {
                co_return false;
            }
        }

        Task<bool> reset_conn(T conn) {
            try {
                co_await factory_->reset(conn);
                co_return true;
            } catch (...) {
                co_return false;
            }
        }

        Task<void> destroy_by_key(T key, CloseReason reason) {
            std::optional<PooledConnection<T>> pooled;
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                auto it = state_.checked_out.find(key);
                if (it != state_.checked_out.end()) {
                    pooled = std::move(it->second);
                    state_.checked_out.erase(it);
                }
            }
            if (pooled.has_value()) {
                co_await destroy_detached(std::move(*pooled), reason);
            }
            co_return;
        }

        Task<void> destroy_detached(PooledConnection<T> pooled, CloseReason reason) {
            co_await close_conn(pooled);
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                state_.size -= 1;
                notify_.notify_all();
            }
            events_.safe([&](PoolListener<T>& l) { l.on_connection_closed(pooled, reason); });
            co_return;
        }

        Task<void> close_conn(const PooledConnection<T>& pooled) {
            try {
                co_await factory_->close(pooled.raw());
            } catch (const std::exception& e) {
                std::fprintf(stderr, "connpool: pool \"%s\": error closing #%llu: %s\n",
                             name_.c_str(), static_cast<unsigned long long>(pooled.id()),
                             e.what());
            } catch (...) {
                std::fprintf(stderr, "connpool: pool \"%s\": error closing #%llu\n", name_.c_str(),
                             static_cast<unsigned long long>(pooled.id()));
            }
            co_return;
        }

        Task<void> fill_to_min() {
            while (true) {
                {
                    std::lock_guard<std::mutex> lock(state_mu_);
                    if (state_.closed || state_.size >= cfg_.min_size) {
                        co_return;
                    }
                    state_.size += 1;
                }
                bool failed = false;  // coverage-ignore: llvm-cov attributes this declaration to line 795
                std::optional<std::pair<PooledConnection<T>, double>> created;
                try {
                    created = co_await create(std::nullopt);
                } catch (const std::exception& e) {
                    failed = true;
                    std::fprintf(stderr, "connpool: pool \"%s\": warm-up failed: %s\n",
                                 name_.c_str(), e.what());
                }
                if (failed) {
                    free_slot();
                    co_return;
                }
                events_.safe([&](PoolListener<T>& l) {
                    l.on_connection_created(created->first, created->second);
                });
                auto back = park(std::move(created->first), clock_->monotonic());
                if (back.has_value()) {
                    co_await destroy_detached(std::move(*back), CloseReason::PoolClosed);
                }
            }
        }

        Task<void> run_maintenance() {
            std::vector<std::pair<PooledConnection<T>, CloseReason>> doomed;
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                if (state_.closed) {
                    co_return;
                }
                auto result = sweep(std::move(state_.idle), state_.size, cfg_, clock_->monotonic());
                state_.idle = std::move(result.first);
                doomed = std::move(result.second);
            }
            for (auto& entry : doomed) {
                co_await destroy_detached(std::move(entry.first), entry.second);
            }
            co_await health_check_idle();
            co_await fill_to_min();
            check_leaks();
            co_return;
        }

        Task<void> health_check_idle() {
            if (!cfg_.validate_idle) {
                co_return;
            }
            std::vector<T> keys;
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                std::vector<PooledConnection<T>> batch = std::move(state_.idle);
                state_.idle.clear();
                keys.reserve(batch.size());
                for (auto& conn : batch) {
                    T key = conn.raw();
                    state_.checked_out.emplace(key, std::move(conn));
                    keys.push_back(key);
                }
            }
            for (const auto& key : keys) {
                T raw;
                {
                    std::lock_guard<std::mutex> lock(state_mu_);
                    raw = state_.checked_out.find(key)->second.raw();
                }
                bool healthy = co_await is_healthy(raw);
                std::optional<PooledConnection<T>> doomed;
                {
                    std::lock_guard<std::mutex> lock(state_mu_);
                    auto it = state_.checked_out.find(key);
                    PooledConnection<T> pooled = std::move(it->second);
                    state_.checked_out.erase(it);
                    if (healthy && !state_.closed) {
                        state_.idle.push_back(std::move(pooled));
                        notify_.notify_all();
                    } else {
                        doomed = std::move(pooled);
                    }
                }
                if (doomed.has_value()) {
                    CloseReason reason =
                        healthy ? CloseReason::PoolClosed : CloseReason::Unhealthy;
                    co_await destroy_detached(std::move(*doomed), reason);
                }
            }
            co_return;
        }

        void check_leaks() {
            if (!cfg_.leak_detection_timeout.has_value()) {
                return;
            }
            double timeout = *cfg_.leak_detection_timeout;
            double now = clock_->monotonic();
            std::vector<std::pair<PooledConnection<T>, double>> leaked;
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                for (auto& entry : state_.checked_out) {
                    auto& pooled = entry.second;
                    if (!pooled.leak_reported_ && pooled.hold_time(now) >= timeout) {
                        pooled.leak_reported_ = true;
                        leaked.emplace_back(pooled, pooled.hold_time(now));
                    }
                }
            }
            for (auto& entry : leaked) {
                std::fprintf(stderr,
                             "connpool: pool \"%s\": possible connection leak: #%llu held for "
                             "%.1fs\n",
                             name_.c_str(),
                             static_cast<unsigned long long>(entry.first.id()), entry.second);
                events_.safe([&](PoolListener<T>& l) {
                    l.on_connection_leak(entry.first, entry.second);
                });
            }
        }

        PoolStats stats_snapshot() {
            StatsGauges g;
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                g.name = name_;
                g.max_size = cfg_.max_size;
                g.size = state_.size;
                g.idle = state_.idle.size();
                g.in_use = state_.checked_out.size();
                g.waiting = state_.waiters;
            }
            if (breaker_.has_value()) {
                g.breaker_state = breaker_state_value(breaker_->state());
            }
            return stats_->snapshot(g);
        }
    };

    std::shared_ptr<Inner> inner_;
};

}  // namespace connpool

#endif  // CONNPOOL_POOLS_ASYNC_POOL_HPP