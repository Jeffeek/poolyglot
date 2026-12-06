// Circuit breaker: `closed -> open -> half-open`, counting one failure per logical creation.
#ifndef CONNPOOL_RESILIENCE_BREAKER_HPP
#define CONNPOOL_RESILIENCE_BREAKER_HPP

#include <algorithm>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>

#include "connpool/core/clock.hpp"
#include "connpool/core/errors.hpp"

namespace connpool {

// The circuit breaker's state-machine position.
//
//   CLOSED --(N consecutive failures)--> OPEN --(recovery_timeout)--> HALF_OPEN
//      ^                                   ^                              |
//      |                                   +------ any probe fails -------+
//      +------------ enough probes succeed ---------------------------------+
enum class BreakerState {
    Closed,    // Calls flow normally.
    Open,      // Calls are rejected to protect a failing backend.
    HalfOpen,  // A limited number of probe calls are allowed to test recovery.
};

// The snake_case wire string for a breaker state.
inline const char* breaker_state_value(BreakerState state) {
    switch (state) {
        case BreakerState::Closed:
            return "closed";
        case BreakerState::Open:
            return "open";
        case BreakerState::HalfOpen:
            return "half_open";
    }
    return "";  // unreachable
}

// Configuration for a CircuitBreaker.
struct BreakerConfig {
    // Consecutive failures that trip the breaker.
    std::uint32_t failure_threshold = 5;
    // Seconds to stay Open before probing.
    double recovery_timeout = 30.0;
    // Concurrent probe calls allowed while HalfOpen.
    std::uint32_t half_open_max_calls = 1;
    // Probe successes needed to close again.
    std::uint32_t success_threshold = 1;

    // Checks the configuration is well-formed; throws PoolConfigError on the first violation.
    void validate() const {
        if (failure_threshold < 1 || half_open_max_calls < 1 || success_threshold < 1) {
            throw PoolConfigError("breaker thresholds must be >= 1");
        }
        if (recovery_timeout < 0.0) {
            throw PoolConfigError("breaker.recovery_timeout must be >= 0");
        }
    }
};

// A callback invoked (outside the lock) whenever the breaker changes state.
using OnBreakerStateChange = std::function<void(BreakerState old_state, BreakerState new_state)>;

// A thread-safe circuit breaker. Usage: before_call() -> do work -> record_success() /
// record_failure() / record_abort().
class CircuitBreaker {
public:
    // Builds a breaker. `clock` defaults to a fresh SystemClock when null.
    explicit CircuitBreaker(BreakerConfig config, std::shared_ptr<Clock> clock = nullptr,
                             OnBreakerStateChange on_state_change = nullptr)
        : cfg_(config),
          clock_(clock ? std::move(clock) : std::make_shared<SystemClock>()),
          on_change_(std::move(on_state_change)) {}

    // The current state, refreshing Open -> HalfOpen if the recovery timeout elapsed.
    [[nodiscard]] BreakerState state() {
        std::unique_lock<std::mutex> lock(mu_);
        auto transition = refresh();
        BreakerState current = state_;
        lock.unlock();
        emit(transition);
        return current;
    }

    // Throws CircuitOpenError if the call must not be attempted.
    void before_call() {
        std::optional<CircuitOpenError> call_err;
        std::unique_lock<std::mutex> lock(mu_);
        auto transition = refresh();
        switch (state_) {
            case BreakerState::Open: {
                // refresh() already moved us out of Open once recovery elapsed, so wait > 0.
                double wait = std::max(0.0, cfg_.recovery_timeout - (clock_->monotonic() - opened_at_));
                call_err.emplace(wait);
                break;
            }  // coverage-ignore: llvm-cov phantom region on the case-block closing brace
            case BreakerState::HalfOpen:
                if (probes_inflight_ >= cfg_.half_open_max_calls) {
                    call_err.emplace(0.0);
                } else {
                    probes_inflight_ += 1;
                }
                break;
            case BreakerState::Closed:
                break;
        }
        lock.unlock();
        emit(transition);
        if (call_err.has_value()) {
            throw *call_err;
        }
    }

    // Records a successful call.
    void record_success() {
        std::optional<std::pair<BreakerState, BreakerState>> transition;
        std::unique_lock<std::mutex> lock(mu_);
        switch (state_) {
            case BreakerState::Closed:
                failures_ = 0;
                break;
            case BreakerState::HalfOpen:
                if (probes_inflight_ > 0) {
                    probes_inflight_ -= 1;
                }
                probe_successes_ += 1;
                if (probe_successes_ >= cfg_.success_threshold) {
                    transition = set_state(BreakerState::Closed);
                }
                break;
            case BreakerState::Open:
                break;
        }
        lock.unlock();
        emit(transition);
    }

    // Records a failed call.
    void record_failure() {
        std::optional<std::pair<BreakerState, BreakerState>> transition;
        std::unique_lock<std::mutex> lock(mu_);
        switch (state_) {
            case BreakerState::Closed:
                failures_ += 1;
                if (failures_ >= cfg_.failure_threshold) {
                    transition = set_state(BreakerState::Open);
                }
                break;
            case BreakerState::HalfOpen:
                transition = set_state(BreakerState::Open);
                break;
            case BreakerState::Open:
                // A late failure from a call started before tripping; ignore.
                break;
        }
        lock.unlock();
        emit(transition);
    }

    // Releases a half-open probe slot without counting it either way (the call was cancelled
    // or timed out before the backend answered).
    void record_abort() {
        std::lock_guard<std::mutex> lock(mu_);
        if (state_ == BreakerState::HalfOpen && probes_inflight_ > 0) {
            probes_inflight_ -= 1;
        }
    }

    // Convenience wrapper for an arbitrary fallible callable. Calls before_call(), invokes `f`,
    // and records success/failure accordingly, rethrowing on failure.
    template <class F>
    auto call(F&& f) -> decltype(f()) {
        before_call();
        try {
            auto result = f();
            record_success();
            return result;
        } catch (...) {
            record_failure();
            throw;
        }
    }

    // Forces the breaker back to Closed.
    void reset() {
        std::unique_lock<std::mutex> lock(mu_);
        auto transition = set_state(BreakerState::Closed);
        lock.unlock();
        emit(transition);
    }

private:
    // -- internals (call with the lock held) --------------------------------

    // Moves Open -> HalfOpen once the recovery timeout has elapsed.
    std::optional<std::pair<BreakerState, BreakerState>> refresh() {
        if (state_ == BreakerState::Open &&
            clock_->monotonic() - opened_at_ >= cfg_.recovery_timeout) {
            return set_state(BreakerState::HalfOpen);
        }
        return std::nullopt;
    }

    std::optional<std::pair<BreakerState, BreakerState>> set_state(BreakerState new_state) {
        BreakerState old = state_;
        if (old == new_state) {
            return std::nullopt;
        }
        state_ = new_state;
        failures_ = 0;
        probes_inflight_ = 0;
        probe_successes_ = 0;
        if (new_state == BreakerState::Open) {
            opened_at_ = clock_->monotonic();
        }
        return std::make_pair(old, new_state);
    }

    // Fired after the lock is released so callbacks may safely re-enter the breaker.
    void emit(const std::optional<std::pair<BreakerState, BreakerState>>& transition) {
        if (transition.has_value() && on_change_) {
            on_change_(transition->first, transition->second);
        }
    }

    BreakerConfig cfg_;
    std::shared_ptr<Clock> clock_;
    OnBreakerStateChange on_change_;

    std::mutex mu_;
    BreakerState state_ = BreakerState::Closed;
    std::uint32_t failures_ = 0;
    double opened_at_ = 0.0;
    std::uint32_t probes_inflight_ = 0;
    std::uint32_t probe_successes_ = 0;
};

}  // namespace connpool

#endif  // CONNPOOL_RESILIENCE_BREAKER_HPP
