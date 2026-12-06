// `ConnectionPool`: a thread-safe, blocking connection pool.
//
// A single mutex guards a tiny amount of state (an idle vector, a checked-out map, a slot
// counter). All I/O — create, validate, reset, close — happens outside that lock, so a slow
// backend never blocks unrelated callers. A slot is reserved under the lock before creating,
// which makes `max_size` a hard cap. The retirement rules live in `policy/lifecycle.hpp`; this
// file is plumbing.
//
// `T` is pooled by **value identity** — it must be copyable, equality-comparable, and hashable
// (`std::hash<T>`); use a cheap handle type such as `std::shared_ptr<Conn>` or an id. This is
// the C++ analog of the Go port's `comparable` constraint.
#ifndef CONNPOOL_POOLS_SYNC_POOL_HPP
#define CONNPOOL_POOLS_SYNC_POOL_HPP

#include <condition_variable>
#include <cstdio>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "connpool/core/clock.hpp"
#include "connpool/core/connection.hpp"
#include "connpool/core/errors.hpp"
#include "connpool/core/rng.hpp"
#include "connpool/core/timeouts.hpp"
#include "connpool/factories/factory.hpp"
#include "connpool/observability/events.hpp"
#include "connpool/observability/stats.hpp"
#include "connpool/policy/config.hpp"
#include "connpool/policy/lifecycle.hpp"
#include "connpool/resilience/breaker.hpp"

namespace connpool {

// Options for constructing a pool. All fields are optional. Move-only (holds a unique Rng).
template <class T>
struct PoolOptions {
    std::optional<std::string> name;                          // defaults to "pool"
    std::shared_ptr<Clock> clock;                             // defaults to SystemClock
    std::unique_ptr<Rng> rng;                                 // defaults to SystemRng
    std::vector<std::shared_ptr<PoolListener<T>>> listeners;  // added after the stats collector
};

// A thread-safe, blocking connection pool. Cheaply copyable (copies share one pool).
template <class T>
class ConnectionPool {
public:
    // Builds a pool, validating `config` (throws PoolConfigError on invalid config).
    ConnectionPool(std::shared_ptr<ConnectionFactory<T>> factory, PoolConfig config,
                   PoolOptions<T> options = {}) {
        config.validate();
        inner_ = std::make_shared<Inner>(std::move(factory), std::move(config),
                                         std::move(options));
        inner_->install_breaker(inner_);
    }

    // The pool's name.
    [[nodiscard]] const std::string& name() const { return inner_->name_; }

    // Warms up `min_size` connections and starts the background maintenance thread. Optional:
    // without it the pool is purely lazy. Idempotent.
    void open() { inner_->open(inner_); }

    // Closes idle connections now; checked-out ones close when released. Blocked `acquire`
    // callers get a PoolClosedError. Idempotent.
    //
    // `timeout` (nullopt = don't wait) drains gracefully: wait up to that many seconds for
    // in-use connections to return before giving up (they still close on release). 0 returns at
    // once.
    void close(std::optional<double> timeout = std::nullopt) { inner_->close(timeout); }

    // Whether close() has been called.
    [[nodiscard]] bool is_closed() const { return inner_->is_closed(); }

    // Gets a connection. Timeout::unset() uses config.acquire_timeout; Timeout::infinite() waits
    // forever; Timeout::of(0.0) never waits.
    T acquire(Timeout timeout = Timeout::unset()) { return inner_->acquire(timeout); }

    // Returns a connection to the pool for reuse.
    void release(T conn) { inner_->release(std::move(conn), false, nullptr); }

    // Returns a connection but forces it to be closed instead of reused.
    void discard(T conn) { inner_->release(std::move(conn), true, nullptr); }

    // Returns a connection, signalling that the caller's work raised `error`; the pool discards
    // the connection if the factory deems the error fatal or validation fails.
    void release_with_error(T conn, const std::exception& error) {
        inner_->release(std::move(conn), false, &error);
    }

    // Borrows a connection for the duration of `f`, releasing it afterwards.
    template <class F>
    auto with_connection(Timeout timeout, F&& f) -> decltype(f(std::declval<const T&>())) {
        using R = decltype(f(std::declval<const T&>()));
        T conn = acquire(timeout);
        if constexpr (std::is_void_v<R>) {
            try {
                f(const_cast<const T&>(conn));
            } catch (...) {
                release(std::move(conn));
                throw;
            }
            release(std::move(conn));
        } else {
            try {
                R out = f(const_cast<const T&>(conn));
                release(std::move(conn));
                return out;
            } catch (...) {
                release(std::move(conn));
                throw;
            }
        }
    }

    // An immutable snapshot of pool counters and gauges. Non-const because reading the breaker
    // state may lazily advance it from Open to HalfOpen once recovery has elapsed.
    [[nodiscard]] PoolStats stats() { return inner_->stats_snapshot(); }
    // Performs one maintenance sweep (evict expired/over-idle, optionally validate idle, refill
    // to `min_size`, flag leaks). Runs periodically after open(); public for tests and
    // cron-style use.
    void run_maintenance() { inner_->run_maintenance(); }

private:
    struct State {
        std::vector<PooledConnection<T>> idle;
        std::unordered_map<T, PooledConnection<T>> checked_out;
        std::size_t size = 0;
        std::size_t waiters = 0;
        bool closed = false;
        bool opened = false;
    };

    struct MaintStop {
        std::mutex mu;
        std::condition_variable cv;
        bool flag = false;
    };

    // The shared pool guts. Held behind a shared_ptr so copies of ConnectionPool share one pool
    // and the maintenance thread can hold a weak reference without keeping the pool alive.
    struct Inner {
        std::string name_;
        std::shared_ptr<ConnectionFactory<T>> factory_;
        PoolConfig cfg_;
        std::shared_ptr<Clock> clock_;
        std::mutex rng_mu_;
        std::unique_ptr<Rng> rng_;

        mutable std::mutex state_mu_;
        std::condition_variable cond_;
        State state_;

        std::shared_ptr<StatsCollector<T>> stats_;
        Listeners<T> events_;
        std::optional<CircuitBreaker> breaker_;

        std::shared_ptr<MaintStop> stop_;
        std::mutex thread_mu_;
        std::thread maint_thread_;

        Inner(std::shared_ptr<ConnectionFactory<T>> factory, PoolConfig config,
              PoolOptions<T> options)
            : name_(options.name.has_value() ? *options.name : "pool"),
              factory_(std::move(factory)),
              cfg_(std::move(config)),
              clock_(options.clock ? options.clock : std::make_shared<SystemClock>()),
              rng_(options.rng ? std::move(options.rng) : std::make_unique<SystemRng>()),
              stats_(std::make_shared<StatsCollector<T>>()),
              events_(build_listeners(stats_, options.listeners)),
              stop_(std::make_shared<MaintStop>()) {}

        ~Inner() { stop_maintenance(); }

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

        // Wires up the breaker's state-change callback with a weak reference to self, so the
        // callback never keeps the pool alive (mirrors Rust's `Arc::downgrade`).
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

        void signal() { cond_.notify_all(); }

        PooledConnection<T> new_conn(T raw, double now) {
            std::lock_guard<std::mutex> lock(rng_mu_);
            return new_connection(std::move(raw), cfg_, now, *rng_);
        }

        double retry_delay(std::uint32_t attempt) {
            std::lock_guard<std::mutex> lock(rng_mu_);
            return cfg_.retry.delay_for(attempt, *rng_);
        }

        void open(const std::shared_ptr<Inner>& self) {
            std::optional<double> start_thread;
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                if (state_.closed) {
                    throw PoolClosedError("pool \"" + name_ + "\" is closed");
                }
                if (state_.opened) {
                    return;
                }
                state_.opened = true;
                start_thread = cfg_.maintenance_interval;
            }
            fill_to_min();  // coverage-ignore: llvm-cov attributes this call's region to line 239
            if (start_thread.has_value()) {
                start_maintenance(self, *start_thread);
            }
        }

        void start_maintenance(const std::shared_ptr<Inner>& self, double interval) {
            std::weak_ptr<Inner> weak = self;
            auto stop = stop_;
            std::thread t([weak, stop, interval] {
                while (true) {
                    {
                        std::unique_lock<std::mutex> lock(stop->mu);
                        stop->cv.wait_for(lock,
                                          std::chrono::duration<double>(interval),
                                          [&] { return stop->flag; });
                        if (stop->flag) {
                            return;
                        }
                    }
                    auto inner = weak.lock();
                    if (!inner) {
                        return;  // coverage-ignore: pool dropped between ticks; under test the thread is deterministically joined before the weak ref expires
                    }  // coverage-ignore: brace of the unreachable guard above
                    inner->run_maintenance_safe();
                }
            });
            std::lock_guard<std::mutex> lock(thread_mu_);
            maint_thread_ = std::move(t);
        }

        void stop_maintenance() {
            {
                std::lock_guard<std::mutex> lock(stop_->mu);
                stop_->flag = true;
            }
            stop_->cv.notify_all();
            std::lock_guard<std::mutex> lock(thread_mu_);
            if (maint_thread_.joinable()) {
                // Guard against a self-join: if ~Inner runs on the maintenance thread itself
                // (the thread held the last shared_ptr<Inner> via weak.lock() and dropped it at
                // the end of its loop iteration), joining would deadlock. In that case the
                // thread is already unwinding to exit, so detach instead. Deterministic
                // teardown via close()/open-side still joins normally from another thread.
                if (maint_thread_.get_id() == std::this_thread::get_id()) {
                    maint_thread_.detach();  // coverage-ignore: self-join guard, hit only in a nondeterministic drop-on-maintenance-thread race
                } else {
                    maint_thread_.join();
                }
            }
        }

        void close(std::optional<double> timeout) {
            std::vector<PooledConnection<T>> idle_taken;
            {
                std::unique_lock<std::mutex> lock(state_mu_);
                if (state_.closed) {
                    return;
                }
                state_.closed = true;
                idle_taken = std::move(state_.idle);
                state_.idle.clear();
                cond_.notify_all();
                if (timeout.has_value()) {
                    double deadline = clock_->monotonic() + *timeout;
                    while (!state_.checked_out.empty()) {
                        double left = deadline - clock_->monotonic();
                        if (left <= 0.0) {
                            break;
                        }
                        cond_.wait_for(lock, std::chrono::duration<double>(left));
                    }
                }
            }
            stop_maintenance();  // coverage-ignore: llvm-cov attributes this call's region to line 313
            for (auto& pooled : idle_taken) {
                destroy_detached(std::move(pooled), CloseReason::PoolClosed);
            }
        }

        T acquire(Timeout timeout) {
            double started = clock_->monotonic();
            std::optional<double> deadline = timeout.compute_deadline(cfg_.acquire_timeout, started);
            T key;
            try {
                key = acquire_loop(deadline);
            } catch (const PoolTimeoutError&) {
                double waited = clock_->monotonic() - started;
                events_.safe([&](PoolListener<T>& l) { l.on_acquire_timeout(waited); });
                throw;
            }
            double now = clock_->monotonic();
            T raw;
            PooledConnection<T>* ev_ptr = nullptr;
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
            (void)ev_ptr;
            events_.safe([&](PoolListener<T>& l) { l.on_acquired(*ev, wait); });
            return raw;
        }

        // A connection either reused from idle (holds its key) or a freshly reserved slot.
        struct Taken {
            bool reserved;
            T key;
        };

        T acquire_loop(std::optional<double> deadline) {
            while (true) {
                Taken taken = take_idle_or_reserve(deadline);
                if (taken.reserved) {
                    auto created = create(deadline);
                    return register_new(std::move(created.first), created.second);
                }
                auto reason = check_borrow(taken.key);
                if (!reason.has_value()) {
                    return taken.key;
                }
                destroy_by_key(taken.key, *reason);
            }
        }

        Taken take_idle_or_reserve(std::optional<double> deadline) {
            std::unique_lock<std::mutex> lock(state_mu_);
            while (true) {
                if (state_.closed) {
                    throw PoolClosedError("pool \"" + name_ + "\" is closed");
                }
                if (auto conn = pop_idle(state_.idle, cfg_.idle_strategy)) {
                    T key = conn->raw();
                    state_.checked_out.emplace(key, std::move(*conn));
                    return Taken{false, key};
                }
                if (state_.size < cfg_.max_size) {
                    state_.size += 1;
                    return Taken{true, T{}};
                }
                std::optional<double> left = remaining(deadline, clock_->monotonic());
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
                if (!left.has_value()) {
                    cond_.wait(lock);
                } else {
                    double secs = *left > 0.0 ? *left : 0.0;
                    cond_.wait_for(lock, std::chrono::duration<double>(secs));
                }
                state_.waiters -= 1;
            }
        }

        std::optional<CloseReason> check_borrow(const T& key) {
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
                return reason;
            }
            if (need_validate && !is_healthy(raw)) {
                return CloseReason::Unhealthy;
            }
            return std::nullopt;
        }

        void release(T conn, bool discard, const std::exception* error) {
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
            double now = clock_->monotonic();  // coverage-ignore: llvm-cov attributes this to line 439
            double hold = pooled->hold_time(now);
            auto reason = check_release(*pooled, conn, discard, error, now);
            events_.safe([&](PoolListener<T>& l) { l.on_released(*pooled, hold); });
            if (reason.has_value()) {
                destroy_detached(std::move(*pooled), *reason);
            } else {
                auto back = park(std::move(*pooled), now);
                if (back.has_value()) {
                    destroy_detached(std::move(*back), CloseReason::PoolClosed);
                }
            }
        }

        std::optional<CloseReason> check_release(const PooledConnection<T>& pooled, const T& conn,
                                                 bool discard, const std::exception* error,
                                                 double now) {
            if (discard) {
                return CloseReason::Discarded;
            }
            if (error != nullptr) {
                if (factory_->is_fatal_error(*error) || !is_healthy(conn)) {
                    return CloseReason::Error;
                }
            }
            if (auto r = rotation_reason(pooled, cfg_, now)) {
                return r;
            }
            if (!reset_conn(conn)) {
                std::fprintf(stderr, "connpool: pool \"%s\": reset failed; discarding #%llu\n",
                             name_.c_str(), static_cast<unsigned long long>(pooled.id()));
                return CloseReason::ResetFailed;
            }
            return std::nullopt;
        }

        // Returns the connection back (nullopt on success) when the pool closed mid-release.
        std::optional<PooledConnection<T>> park(PooledConnection<T> pooled, double now) {
            std::lock_guard<std::mutex> lock(state_mu_);
            if (state_.closed) {
                return pooled;
            }
            pooled.mark_returned(now);
            state_.idle.push_back(std::move(pooled));
            signal();
            return std::nullopt;
        }

        std::pair<PooledConnection<T>, double> create(std::optional<double> deadline) {
            double started = clock_->monotonic();
            T raw;
            try {
                raw = create_raw(deadline);
            } catch (...) {
                free_slot();
                throw;
            }
            double now = clock_->monotonic();
            return {new_conn(std::move(raw), now), now - started};
        }

        T register_new(PooledConnection<T> pooled, double created_in) {
            T key = pooled.raw();
            std::optional<PooledConnection<T>> ev;
            {
                std::unique_lock<std::mutex> lock(state_mu_);
                if (state_.closed) {
                    lock.unlock();
                    events_.safe(
                        [&](PoolListener<T>& l) { l.on_connection_created(pooled, created_in); });
                    destroy_detached(std::move(pooled), CloseReason::PoolClosed);
                    throw PoolClosedError("pool \"" + name_ + "\" is closed");
                }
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
                    lock.unlock();
                    free_slot();
                    throw ConnectionCreateError(
                        "pool \"" + name_ +
                        "\": factory.create() returned an object the pool already manages; each "
                        "create must return a distinct connection");
                }
                ev = pooled;
                state_.checked_out.emplace(key, std::move(pooled));
            }
            events_.safe([&](PoolListener<T>& l) { l.on_connection_created(*ev, created_in); });
            return key;
        }

        T create_raw(std::optional<double> deadline) {
            if (breaker_.has_value()) {
                breaker_->before_call();
            }
            try {
                T raw = create_with_retry(deadline);
                if (breaker_.has_value()) {
                    breaker_->record_success();
                }
                return raw;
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

        T create_with_retry(std::optional<double> deadline) {
            std::uint32_t attempt = 0;
            while (true) {
                if (is_closed()) {
                    throw PoolClosedError("pool \"" + name_ + "\" is closed");
                }
                attempt += 1;
                std::exception_ptr cause;
                std::string what;
                bool retryable = false;
                try {
                    return factory_->create();
                } catch (const std::exception& e) {
                    cause = std::current_exception();
                    what = e.what();
                    retryable = cfg_.retry.should_retry(e);
                } catch (...) {
                    cause = std::current_exception();
                    what = "unknown error";
                    retryable = true;
                }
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
                double delay = retry_delay(attempt);
                std::optional<double> left = remaining(deadline, clock_->monotonic());
                if (left.has_value() && delay >= *left) {
                    throw PoolTimeoutError("pool \"" + name_ +
                                           "\": acquire deadline reached while retrying creation");
                }
                clock_->sleep(delay);
            }
        }

        bool is_healthy(const T& raw) {
            try {
                return factory_->validate(raw);
            } catch (...) {
                return false;
            }
        }

        bool reset_conn(const T& conn) {
            try {
                factory_->reset(conn);
                return true;
            } catch (...) {
                return false;
            }
        }

        void free_slot() {
            std::lock_guard<std::mutex> lock(state_mu_);
            state_.size -= 1;
            signal();
        }

        void destroy_by_key(const T& key, CloseReason reason) {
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
                destroy_detached(std::move(*pooled), reason);
            }
        }

        void destroy_detached(PooledConnection<T> pooled, CloseReason reason) {
            close_conn(pooled);
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                state_.size -= 1;
                signal();
            }
            events_.safe([&](PoolListener<T>& l) { l.on_connection_closed(pooled, reason); });
        }

        void close_conn(const PooledConnection<T>& pooled) {
            try {
                factory_->close(pooled.raw());
            } catch (const std::exception& e) {
                std::fprintf(stderr, "connpool: pool \"%s\": error closing #%llu: %s\n",
                             name_.c_str(), static_cast<unsigned long long>(pooled.id()),
                             e.what());
            } catch (...) {
                std::fprintf(stderr, "connpool: pool \"%s\": panic closing #%llu\n", name_.c_str(),
                             static_cast<unsigned long long>(pooled.id()));
            }
        }

        void fill_to_min() {
            while (true) {
                {
                    std::lock_guard<std::mutex> lock(state_mu_);
                    if (state_.closed || state_.size >= cfg_.min_size) {
                        return;
                    }
                    state_.size += 1;
                }
                try {
                    auto created = create(std::nullopt);
                    events_.safe([&](PoolListener<T>& l) {
                        l.on_connection_created(created.first, created.second);
                    });
                    auto back = park(std::move(created.first), clock_->monotonic());
                    if (back.has_value()) {
                        destroy_detached(std::move(*back), CloseReason::PoolClosed);
                    }
                } catch (const std::exception& e) {
                    std::fprintf(stderr, "connpool: pool \"%s\": warm-up failed: %s\n",
                                 name_.c_str(), e.what());
                    return;
                }
            }
        }

        void run_maintenance() {
            std::vector<std::pair<PooledConnection<T>, CloseReason>> doomed;
            {
                std::lock_guard<std::mutex> lock(state_mu_);
                if (state_.closed) {
                    return;
                }
                auto result = sweep(std::move(state_.idle), state_.size, cfg_, clock_->monotonic());
                state_.idle = std::move(result.first);
                doomed = std::move(result.second);
            }
            for (auto& entry : doomed) {
                destroy_detached(std::move(entry.first), entry.second);
            }
            health_check_idle();
            fill_to_min();
            check_leaks();
        }

        void run_maintenance_safe() {
            try {
                run_maintenance();
            } catch (...) {
                // coverage-ignore: defense-in-depth — every operation run_maintenance() performs
                // (create, validate, close, listener dispatch) already has its own exception
                // barrier, so nothing propagates here. Mirrors the Rust port's layered guards.
                std::fprintf(stderr, "connpool: pool \"%s\": maintenance pass failed\n",  // coverage-ignore
                             name_.c_str());  // coverage-ignore
            }  // coverage-ignore
        }

        void health_check_idle() {
            if (!cfg_.validate_idle) {
                return;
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
                bool healthy = is_healthy(raw);
                std::optional<PooledConnection<T>> doomed;
                {
                    std::lock_guard<std::mutex> lock(state_mu_);
                    auto it = state_.checked_out.find(key);
                    PooledConnection<T> pooled = std::move(it->second);
                    state_.checked_out.erase(it);
                    if (healthy && !state_.closed) {
                        state_.idle.push_back(std::move(pooled));
                        signal();
                    } else {
                        doomed = std::move(pooled);
                    }
                }
                if (doomed.has_value()) {
                    CloseReason reason =
                        healthy ? CloseReason::PoolClosed : CloseReason::Unhealthy;
                    destroy_detached(std::move(*doomed), reason);
                }
            }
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

#endif  // CONNPOOL_POOLS_SYNC_POOL_HPP
