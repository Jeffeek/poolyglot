// `PooledConnection<T>`: a raw connection plus the metadata the pool needs to manage it, and
// `CloseReason`: why a connection left the pool.
#ifndef CONNPOOL_CORE_CONNECTION_HPP
#define CONNPOOL_CORE_CONNECTION_HPP

#include <atomic>
#include <cstdint>
#include <optional>
#include <string>

namespace connpool {

// Why a connection left the pool. The string values (`CloseReason::value`) are **wire values**
// kept identical across every poolyglot language — do not localize them.
enum class CloseReason {
    Expired,      // `max_lifetime` reached (rotation).
    MaxUses,      // `max_uses` reached (rotation).
    Idle,         // Sat idle longer than `max_idle_time`.
    Unhealthy,    // Failed validation.
    Error,        // The caller's work raised and the connection is suspect.
    ResetFailed,  // `reset()` failed on release.
    Discarded,    // The caller asked for it to be discarded.
    PoolClosed,   // The pool was closed.
};

// The snake_case wire string for a close reason.
inline const char* close_reason_value(CloseReason reason) {
    switch (reason) {
        case CloseReason::Expired:
            return "expired";
        case CloseReason::MaxUses:
            return "max_uses";
        case CloseReason::Idle:
            return "idle";
        case CloseReason::Unhealthy:
            return "unhealthy";
        case CloseReason::Error:
            return "error";
        case CloseReason::ResetFailed:
            return "reset_failed";
        case CloseReason::Discarded:
            return "discarded";
        case CloseReason::PoolClosed:
            return "pool_closed";
    }
    return "";  // unreachable
}

namespace detail {
inline std::atomic<std::uint64_t> conn_ids{0};
}  // namespace detail

// A raw connection plus pool bookkeeping. Instances are tracked by the pool; listeners receive
// `const PooledConnection<T>&`. The raw connection is reachable via `raw()`.
//
// The fields prefixed below the public accessors are pool-internal bookkeeping (the analog of
// Rust's `pub(crate)` fields); only the pool implementation mutates them.
template <class T>
class PooledConnection {
public:
    // Builds a wrapper; `last_returned_at` defaults to `created_at`.
    PooledConnection(T raw, double created_at, std::optional<double> expires_at)
        : raw_(std::move(raw)),
          created_at_(created_at),
          expires_at_(expires_at),
          last_returned_at_(created_at),
          use_count_(0),
          leak_reported_(false),
          id_(detail::conn_ids.fetch_add(1, std::memory_order_relaxed) + 1) {}

    // The wrapped connection.
    [[nodiscard]] const T& raw() const { return raw_; }
    [[nodiscard]] T& raw() { return raw_; }

    // This connection's unique id (monotonic across the process).
    [[nodiscard]] std::uint64_t id() const { return id_; }

    // How many times this connection has been checked out.
    [[nodiscard]] std::uint64_t use_count() const { return use_count_; }

    // When the connection was created (clock seconds).
    [[nodiscard]] double created_at() const { return created_at_; }

    // Age in seconds at `now`.
    [[nodiscard]] double age(double now) const { return now - created_at_; }

    // Seconds spent idle since last returned (or created), at `now`.
    [[nodiscard]] double idle_time(double now) const {
        return now - last_returned_at_.value_or(created_at_);
    }

    // Seconds held since checkout at `now`, or `0.0` if not checked out.
    [[nodiscard]] double hold_time(double now) const {
        if (checked_out_at_.has_value()) {
            return now - *checked_out_at_;
        }
        return 0.0;
    }

    void mark_checked_out(double now) {
        checked_out_at_ = now;
        use_count_ += 1;
        leak_reported_ = false;
    }

    void mark_returned(double now) {
        checked_out_at_ = std::nullopt;
        last_returned_at_ = now;
    }

    // Pool-internal bookkeeping (mutated only by the pool).
    T raw_;
    double created_at_;
    std::optional<double> expires_at_;
    std::optional<double> last_returned_at_;
    std::optional<double> checked_out_at_;
    std::uint64_t use_count_;
    bool leak_reported_;
    std::uint64_t id_;
};

}  // namespace connpool

#endif  // CONNPOOL_CORE_CONNECTION_HPP
