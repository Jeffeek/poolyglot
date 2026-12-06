// `PoolListener`: observability hooks, and `Listeners`: a throw-isolating dispatcher.
#ifndef CONNPOOL_OBSERVABILITY_EVENTS_HPP
#define CONNPOOL_OBSERVABILITY_EVENTS_HPP

#include <exception>
#include <memory>
#include <vector>

#include "connpool/core/connection.hpp"
#include "connpool/resilience/breaker.hpp"

namespace connpool {

// Hooks the pool fires on connection lifecycle and resilience events. Every hook defaults to a
// no-op — override only the ones you care about. Hooks are called OUTSIDE the pool lock; one
// throwing listener must not break the pool or sibling listeners (see `Listeners::safe`).
template <class T>
class PoolListener {
public:
    virtual ~PoolListener() = default;

    virtual void on_connection_created(const PooledConnection<T>& /*conn*/, double /*duration*/) {}
    virtual void on_connection_closed(const PooledConnection<T>& /*conn*/, CloseReason /*reason*/) {
    }
    virtual void on_create_failed(const std::exception& /*error*/) {}
    virtual void on_acquired(const PooledConnection<T>& /*conn*/, double /*wait_time*/) {}
    virtual void on_released(const PooledConnection<T>& /*conn*/, double /*hold_time*/) {}
    virtual void on_acquire_timeout(double /*waited*/) {}
    virtual void on_connection_leak(const PooledConnection<T>& /*conn*/, double /*held_for*/) {}
    virtual void on_breaker_state_change(BreakerState /*old_state*/, BreakerState /*new_state*/) {}
};

// A fan-out dispatcher that isolates each listener: a listener that throws is swallowed (the
// C++ analog of Rust's `catch_unwind`) so one broken exporter never breaks the pool or blocks
// sibling listeners.
template <class T>
class Listeners {
public:
    explicit Listeners(std::vector<std::shared_ptr<PoolListener<T>>> listeners)
        : listeners_(std::move(listeners)) {}

    // Invokes `f(listener)` for every listener, swallowing any exception each one throws.
    template <class F>
    void safe(F&& f) const {
        for (const auto& listener : listeners_) {
            try {
                f(*listener);
            } catch (...) {
                // Isolate a misbehaving listener; never let it escape into the pool.
            }
        }
    }

    // Dispatches a breaker state change to every listener.
    void breaker_change(BreakerState old_state, BreakerState new_state) const {
        safe([&](PoolListener<T>& l) { l.on_breaker_state_change(old_state, new_state); });
    }

private:
    std::vector<std::shared_ptr<PoolListener<T>>> listeners_;
};

}  // namespace connpool

#endif  // CONNPOOL_OBSERVABILITY_EVENTS_HPP
