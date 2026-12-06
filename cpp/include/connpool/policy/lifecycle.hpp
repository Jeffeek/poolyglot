// The pure "functional core": every rule about *when a connection must go away*.
//
// No locks, no I/O, no clocks of its own — just functions of (connection, config, now). Both
// the sync and async pools call these, so the rules live in exactly one place and can be
// unit-tested without threads.
#ifndef CONNPOOL_POLICY_LIFECYCLE_HPP
#define CONNPOOL_POLICY_LIFECYCLE_HPP

#include <optional>
#include <utility>
#include <vector>

#include "connpool/core/connection.hpp"
#include "connpool/core/rng.hpp"
#include "connpool/policy/config.hpp"

namespace connpool {

// Builds a connection wrapper, setting `expires_at` from `max_lifetime` with per-connection
// jitter so a whole pool never expires at the same instant.
template <class T>
PooledConnection<T> new_connection(T raw, const PoolConfig& cfg, double now, Rng& rng) {
    std::optional<double> expires_at;
    if (cfg.max_lifetime.has_value()) {
        expires_at = now + *cfg.max_lifetime * (1.0 - cfg.lifetime_jitter * rng.next_double());
    }
    return PooledConnection<T>(std::move(raw), now, expires_at);
}

// Pops one idle connection per the strategy (LIFO = hottest/last, FIFO = oldest/first),
// mutating `idle` in place. Returns std::nullopt when empty.
template <class T>
std::optional<PooledConnection<T>> pop_idle(std::vector<PooledConnection<T>>& idle,
                                             IdleStrategy strategy) {
    if (idle.empty()) {
        return std::nullopt;
    }
    if (strategy == IdleStrategy::Lifo) {
        PooledConnection<T> back = std::move(idle.back());
        idle.pop_back();
        return back;
    }
    PooledConnection<T> front = std::move(idle.front());
    idle.erase(idle.begin());
    return front;
}

// Connections that must be retired no matter what (lifetime / use-count rotation).
template <class T>
std::optional<CloseReason> rotation_reason(const PooledConnection<T>& c, const PoolConfig& cfg,
                                            double now) {
    if (c.expires_at_.has_value() && now >= *c.expires_at_) {
        return CloseReason::Expired;
    }
    if (cfg.max_uses.has_value() && c.use_count() >= *cfg.max_uses) {
        return CloseReason::MaxUses;
    }
    return std::nullopt;
}

// Whether the connection has sat idle at least `max_idle_time`.
template <class T>
bool idle_too_long(const PooledConnection<T>& c, const PoolConfig& cfg, double now) {
    return cfg.max_idle_time.has_value() && c.idle_time(now) >= *cfg.max_idle_time;
}

// Whether the connection should be validated before handing it out.
template <class T>
bool needs_validation(const PooledConnection<T>& c, const PoolConfig& cfg, double now) {
    return cfg.validate_after_idle.has_value() && c.idle_time(now) >= *cfg.validate_after_idle;
}

// The static checks applied to an idle connection about to be handed out (validation, which
// needs I/O, is done by the pool afterwards).
template <class T>
std::optional<CloseReason> borrow_reason(const PooledConnection<T>& c, const PoolConfig& cfg,
                                          double now) {
    auto reason = rotation_reason(c, cfg, now);
    if (reason.has_value()) {
        return reason;
    }
    if (idle_too_long(c, cfg, now)) {
        return CloseReason::Idle;
    }
    return std::nullopt;
}

// `(keep, doomed)` — the two partitions a sweep() produces.
template <class T>
using SweepResult =
    std::pair<std::vector<PooledConnection<T>>, std::vector<std::pair<PooledConnection<T>, CloseReason>>>;

// Splits idle connections into (keep, doomed). Rotation victims always go; idle-timeout
// victims go only while the pool stays at or above `cfg.min_size`.
template <class T>
SweepResult<T> sweep(std::vector<PooledConnection<T>> idle, std::size_t total_size,
                      const PoolConfig& cfg, double now) {
    std::vector<PooledConnection<T>> keep;
    keep.reserve(idle.size());
    std::vector<std::pair<PooledConnection<T>, CloseReason>> doomed;
    std::size_t remaining = total_size;
    for (auto& c : idle) {
        auto reason = rotation_reason(c, cfg, now);
        if (!reason.has_value() && idle_too_long(c, cfg, now) && remaining > cfg.min_size) {
            reason = CloseReason::Idle;
        }
        if (reason.has_value()) {
            doomed.emplace_back(std::move(c), *reason);
            remaining -= 1;
        } else {
            keep.push_back(std::move(c));
        }
    }
    return {std::move(keep), std::move(doomed)};
}

}  // namespace connpool

#endif  // CONNPOOL_POLICY_LIFECYCLE_HPP
