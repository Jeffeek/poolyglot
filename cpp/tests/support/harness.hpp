// Shared test fakes: a deterministic connection type, a configurable factory, a recording
// listener, and a harness that wires a pool to a ManualClock + seeded RNG. Mirrors the Rust
// port's `test_support.rs`.
#ifndef CONNPOOL_TESTS_SUPPORT_HARNESS_HPP
#define CONNPOOL_TESTS_SUPPORT_HARNESS_HPP

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "connpool/core/clock.hpp"
#include "connpool/core/rng.hpp"
#include "connpool/factories/factory.hpp"
#include "connpool/observability/events.hpp"
#include "connpool/policy/config.hpp"
#include "connpool/pools/sync_pool.hpp"
#include "connpool/resilience/breaker.hpp"

namespace connpool::testing {

// A factory failure that is retryable/create-level.
struct CreateFailed : std::runtime_error {
    CreateFailed() : std::runtime_error("create failed") {}
};
struct ResetFailed : std::runtime_error {
    ResetFailed() : std::runtime_error("reset failed") {}
};

// A cheap connection handle: identity is its `id`. Copies with the same id are "the same
// connection" (the pool tracks by value identity).
struct Conn {
    std::uint64_t id = 0;
    Conn() = default;
    explicit Conn(std::uint64_t i) : id(i) {}
    bool operator==(const Conn& other) const { return id == other.id; }
};

}  // namespace connpool::testing

// Hash so Conn can key the pool's checked_out map (the identity requirement on T).
template <>
struct std::hash<connpool::testing::Conn> {
    std::size_t operator()(const connpool::testing::Conn& c) const noexcept {
        return std::hash<std::uint64_t>{}(c.id);
    }
};

namespace connpool::testing {

// Shared, mutable factory behavior so tests can steer create/validate/reset/close outcomes.
class FactoryState {
public:
    void set_validate_ok(bool ok) { validate_ok_.store(ok); }
    void set_reset_ok(bool ok) { reset_ok_.store(ok); }
    void set_fatal(bool f) { fatal_.store(f); }
    void fail_next_creates(std::uint64_t n) { fail_creates_.store(n); }
    void force_id(std::optional<std::uint64_t> id) {
        std::lock_guard<std::mutex> lock(mu_);
        force_id_ = id;
    }
    void set_create_throw(bool t) { create_throw_.store(t); }
    void set_validate_throw(bool t) { validate_throw_.store(t); }
    void set_reset_throw(bool t) { reset_throw_.store(t); }
    void set_close_err(bool e) { close_err_.store(e); }
    void set_close_throw(bool t) { close_throw_.store(t); }

    std::uint64_t created() const { return created_.load(); }
    std::vector<std::uint64_t> closed_ids() const {
        std::lock_guard<std::mutex> lock(mu_);
        return closed_;
    }
    std::vector<std::uint64_t> validated_ids() const {
        std::lock_guard<std::mutex> lock(mu_);
        return validated_;
    }
    std::vector<std::uint64_t> reset_ids() const {
        std::lock_guard<std::mutex> lock(mu_);
        return reset_;
    }

    // Factory operations (called by TestFactory).
    Conn do_create() {
        if (create_throw_.load()) {
            throw CreateFailed();
        }
        std::uint64_t remaining = fail_creates_.load();
        if (remaining > 0) {
            fail_creates_.store(remaining - 1);
            throw CreateFailed();
        }
        created_.fetch_add(1);
        std::lock_guard<std::mutex> lock(mu_);
        std::uint64_t id = force_id_.has_value() ? *force_id_ : next_id_++;
        return Conn(id);
    }

    bool do_validate(const Conn& c) {
        if (validate_throw_.load()) {
            throw std::runtime_error("validate boom");
        }
        {
            std::lock_guard<std::mutex> lock(mu_);
            validated_.push_back(c.id);
        }
        return validate_ok_.load();
    }

    void do_reset(const Conn& c) {
        if (reset_throw_.load()) {
            throw std::runtime_error("reset boom");
        }
        {
            std::lock_guard<std::mutex> lock(mu_);
            reset_.push_back(c.id);
        }
        if (!reset_ok_.load()) {
            throw ResetFailed();
        }
    }

    void do_close(const Conn& c) {
        {
            std::lock_guard<std::mutex> lock(mu_);
            closed_.push_back(c.id);
        }
        if (close_throw_.load()) {
            throw std::runtime_error("close boom");
        }
        if (close_err_.load()) {
            throw std::runtime_error("close failed");
        }
    }

    bool fatal() const { return fatal_.load(); }

private:
    mutable std::mutex mu_;
    std::uint64_t next_id_ = 1;
    std::atomic<std::uint64_t> created_{0};
    std::vector<std::uint64_t> closed_;
    std::vector<std::uint64_t> reset_;
    std::vector<std::uint64_t> validated_;
    std::atomic<bool> validate_ok_{true};
    std::atomic<bool> reset_ok_{true};
    std::atomic<bool> fatal_{false};
    std::atomic<std::uint64_t> fail_creates_{0};
    std::optional<std::uint64_t> force_id_;
    std::atomic<bool> create_throw_{false};
    std::atomic<bool> validate_throw_{false};
    std::atomic<bool> reset_throw_{false};
    std::atomic<bool> close_err_{false};
    std::atomic<bool> close_throw_{false};
};

// A ConnectionFactory over a shared FactoryState.
class TestFactory : public ConnectionFactory<Conn> {
public:
    explicit TestFactory(std::shared_ptr<FactoryState> state) : state_(std::move(state)) {}
    Conn create() override { return state_->do_create(); }
    bool validate(const Conn& c) override { return state_->do_validate(c); }
    void reset(const Conn& c) override { state_->do_reset(c); }
    void close(const Conn& c) override { state_->do_close(c); }
    bool is_fatal_error(const std::exception&) override { return state_->fatal(); }

private:
    std::shared_ptr<FactoryState> state_;
};

// A listener that records every event for assertions.
class Recorder : public PoolListener<Conn> {
public:
    std::atomic<std::uint64_t> created{0};
    std::atomic<std::uint64_t> closed{0};
    std::atomic<std::uint64_t> create_failed{0};
    std::atomic<std::uint64_t> acquired{0};
    std::atomic<std::uint64_t> released{0};
    std::atomic<std::uint64_t> timeouts{0};
    std::atomic<std::uint64_t> leaks{0};

    std::vector<std::pair<BreakerState, BreakerState>> breaker_changes() const {
        std::lock_guard<std::mutex> lock(mu_);
        return breaker_changes_;
    }

    void on_connection_created(const PooledConnection<Conn>&, double) override {
        created.fetch_add(1);
    }
    void on_connection_closed(const PooledConnection<Conn>&, CloseReason) override {
        closed.fetch_add(1);
    }
    void on_create_failed(const std::exception&) override { create_failed.fetch_add(1); }
    void on_acquired(const PooledConnection<Conn>&, double) override { acquired.fetch_add(1); }
    void on_released(const PooledConnection<Conn>&, double) override { released.fetch_add(1); }
    void on_acquire_timeout(double) override { timeouts.fetch_add(1); }
    void on_connection_leak(const PooledConnection<Conn>&, double) override { leaks.fetch_add(1); }
    void on_breaker_state_change(BreakerState old_state, BreakerState new_state) override {
        std::lock_guard<std::mutex> lock(mu_);
        breaker_changes_.emplace_back(old_state, new_state);
    }

private:
    mutable std::mutex mu_;
    std::vector<std::pair<BreakerState, BreakerState>> breaker_changes_;
};

// Wires a pool to a controllable clock, seeded RNG and shared factory state.
class Harness {
public:
    std::shared_ptr<ManualClock> clock = std::make_shared<ManualClock>(1000.0);
    std::shared_ptr<FactoryState> fac = std::make_shared<FactoryState>();

    std::shared_ptr<TestFactory> factory() { return std::make_shared<TestFactory>(fac); }

    ConnectionPool<Conn> pool(PoolConfig cfg) {
        return ConnectionPool<Conn>(factory(), std::move(cfg), options({}));
    }

    ConnectionPool<Conn> pool_with(PoolConfig cfg,
                                   std::vector<std::shared_ptr<PoolListener<Conn>>> listeners) {
        return ConnectionPool<Conn>(factory(), std::move(cfg), options(std::move(listeners)));
    }

private:
    PoolOptions<Conn> options(std::vector<std::shared_ptr<PoolListener<Conn>>> listeners) {
        PoolOptions<Conn> o;
        o.name = "test";
        o.clock = clock;
        o.rng = std::make_unique<SystemRng>(1);
        o.listeners = std::move(listeners);
        return o;
    }
};

}  // namespace connpool::testing

#endif  // CONNPOOL_TESTS_SUPPORT_HARNESS_HPP
