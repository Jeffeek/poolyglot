// `PoolConfig`: the immutable, validated pool configuration, and `IdleStrategy`.
#ifndef CONNPOOL_POLICY_CONFIG_HPP
#define CONNPOOL_POLICY_CONFIG_HPP

#include <cstddef>
#include <cstdint>
#include <optional>

#include "connpool/core/errors.hpp"
#include "connpool/resilience/breaker.hpp"
#include "connpool/resilience/retry.hpp"

namespace connpool {

// Which idle connection is reused first.
enum class IdleStrategy {
    Lifo,  // Reuse the hottest connection; cold ones age out and get evicted.
    Fifo,  // Reuse the oldest idle connection; spreads load / rotates evenly.
};

// The snake_case wire string for an idle strategy.
inline const char* idle_strategy_value(IdleStrategy strategy) {
    switch (strategy) {
        case IdleStrategy::Lifo:
            return "lifo";
        case IdleStrategy::Fifo:
            return "fifo";
    }
    return "";  // unreachable
}

// An immutable, validated pool configuration. Build one with the default constructor, tweak
// fields, then hand it to a pool — which re-validates it.
struct PoolConfig {
    // --- sizing ---
    // Minimum connections kept warm by `open()` and the maintenance pass.
    std::size_t min_size = 0;
    // Hard cap on total connections (idle + in use + being created).
    std::size_t max_size = 10;

    // --- timeouts (seconds; nullopt = no limit) ---
    // Default wait in `acquire()`.
    std::optional<double> acquire_timeout = 30.0;
    // Enforced by the async pool only; blocking factories must enforce their own connect
    // timeout.
    std::optional<double> create_timeout = 10.0;
    // Backpressure: cap callers blocked in `acquire()` (nullopt = unlimited; 0 = never wait
    // when full).
    std::optional<std::size_t> max_waiters = std::nullopt;

    // --- rotation / recycling ---
    // Retire connections after this age.
    std::optional<double> max_lifetime = 1800.0;
    // Shave up to this fraction off each lifetime so a whole pool never expires at once.
    double lifetime_jitter = 0.1;
    // Evict idle connections (down to `min_size`).
    std::optional<double> max_idle_time = 600.0;
    // Retire after N checkouts.
    std::optional<std::uint64_t> max_uses = std::nullopt;
    // LIFO or FIFO idle reuse.
    IdleStrategy idle_strategy = IdleStrategy::Lifo;

    // --- health ---
    // Validate on checkout if idle >= this (0 = always, nullopt = never).
    std::optional<double> validate_after_idle = 30.0;
    // Background sweep period (nullopt = off).
    std::optional<double> maintenance_interval = 30.0;
    // Warn when a borrowed connection is held longer than this (nullopt = off); needs `open()`.
    std::optional<double> leak_detection_timeout = std::nullopt;
    // Validate idle connections during the maintenance sweep and evict dead ones (needs
    // `open()`; adds I/O).
    bool validate_idle = false;

    // --- resilience ---
    // Retry policy for `factory.create()`.
    RetryPolicy retry;
    // Circuit breaker config (nullopt = off).
    std::optional<BreakerConfig> breaker = BreakerConfig{};

    // Checks the config's invariants; throws PoolConfigError on the first violation.
    void validate() const {
        if (max_size < 1) {
            throw PoolConfigError("max_size must be >= 1");
        }
        if (min_size > max_size) {
            throw PoolConfigError("min_size must be within [0, max_size]");
        }
        if (acquire_timeout.has_value() && *acquire_timeout < 0.0) {
            throw PoolConfigError("acquire_timeout must be >= 0");
        }
        if (create_timeout.has_value() && *create_timeout <= 0.0) {
            throw PoolConfigError("create_timeout must be > 0 or None");
        }
        if (max_lifetime.has_value() && *max_lifetime <= 0.0) {
            throw PoolConfigError("max_lifetime must be > 0 or None");
        }
        if (max_idle_time.has_value() && *max_idle_time <= 0.0) {
            throw PoolConfigError("max_idle_time must be > 0 or None");
        }
        if (maintenance_interval.has_value() && *maintenance_interval <= 0.0) {
            throw PoolConfigError("maintenance_interval must be > 0 or None");
        }
        if (leak_detection_timeout.has_value() && *leak_detection_timeout <= 0.0) {
            throw PoolConfigError("leak_detection_timeout must be > 0 or None");
        }
        if (validate_after_idle.has_value() && *validate_after_idle < 0.0) {
            throw PoolConfigError("validate_after_idle must be >= 0 or None");
        }
        if (lifetime_jitter < 0.0 || lifetime_jitter > 1.0) {
            throw PoolConfigError("lifetime_jitter must be within [0, 1]");
        }
        if (max_uses.has_value() && *max_uses < 1) {
            throw PoolConfigError("max_uses must be >= 1 or None");
        }
        // max_waiters is unsigned so it is always >= 0; kept for parity of intent.

        retry.validate();
        if (breaker.has_value()) {
            breaker->validate();
        }
    }
};

}  // namespace connpool

#endif  // CONNPOOL_POLICY_CONFIG_HPP
