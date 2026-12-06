// `PoolStats`: an immutable metrics snapshot, and the collector that feeds it.
#ifndef CONNPOOL_OBSERVABILITY_STATS_HPP
#define CONNPOOL_OBSERVABILITY_STATS_HPP

#include <algorithm>
#include <cstdint>
#include <exception>
#include <map>
#include <mutex>
#include <numeric>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "connpool/core/connection.hpp"
#include "connpool/observability/events.hpp"
#include "connpool/resilience/breaker.hpp"

namespace connpool {

// Caps how many recent acquire-wait / create-latency samples are kept. avg and all percentiles
// are computed over this same window, so they always describe the same bounded population.
inline constexpr std::size_t kAcquireWaitWindow = 1024;

// A value in the `PoolStats::to_dictionary` wire representation. The alternatives mirror Rust's
// `StatValue` enum: string, int, float, reason->count map, and null (absent breaker state).
using StatMap = std::map<std::string, std::int64_t>;
struct StatNull {
    bool operator==(const StatNull&) const { return true; }
};
using StatValue = std::variant<std::string, std::int64_t, double, StatMap, StatNull>;

namespace detail {

// Linear-interpolated percentile of an already-sorted vector. `q` in [0, 1]. Empty -> 0.0.
inline double percentile(const std::vector<double>& sorted, double q) {
    if (sorted.empty()) {
        return 0.0;
    }
    double k = static_cast<double>(sorted.size() - 1) * q;
    std::size_t lo = static_cast<std::size_t>(k);
    std::size_t hi = std::min(lo + 1, sorted.size() - 1);
    return sorted[lo] + (sorted[hi] - sorted[lo]) * (k - static_cast<double>(lo));
}

inline double average(const std::vector<double>& values) {
    if (values.empty()) {
        return 0.0;
    }
    return std::accumulate(values.begin(), values.end(), 0.0) /
           static_cast<double>(values.size());
}

inline void push_window(std::vector<double>& window, double value) {
    window.push_back(value);
    if (window.size() > kAcquireWaitWindow) {
        std::size_t overflow = window.size() - kAcquireWaitWindow;
        window.erase(window.begin(), window.begin() + static_cast<std::ptrdiff_t>(overflow));
    }
}

}  // namespace detail

// An immutable snapshot of pool metrics. The keys of `to_dictionary` are snake_case wire
// strings identical across every poolyglot language.
struct PoolStats {
    std::string name;
    std::size_t max_size = 0;
    std::size_t size = 0;
    std::size_t idle = 0;
    std::size_t in_use = 0;
    std::size_t waiting = 0;

    std::uint64_t created = 0;
    std::uint64_t create_failures = 0;
    std::uint64_t acquired = 0;
    std::uint64_t released = 0;
    std::uint64_t timeouts = 0;
    std::uint64_t closed = 0;
    std::uint64_t leaks = 0;
    StatMap closed_by_reason;

    double avg_acquire_wait = 0.0;
    double p50_acquire_wait = 0.0;
    double p95_acquire_wait = 0.0;
    double p99_acquire_wait = 0.0;

    double avg_create_latency = 0.0;
    double p50_create_latency = 0.0;
    double p95_create_latency = 0.0;
    double p99_create_latency = 0.0;

    std::optional<std::string> breaker_state;

    // The snake_case wire representation, identical across every poolyglot language.
    [[nodiscard]] std::map<std::string, StatValue> to_dictionary() const {
        std::map<std::string, StatValue> m;
        m.emplace("name", StatValue(name));
        m.emplace("max_size", StatValue(static_cast<std::int64_t>(max_size)));
        m.emplace("size", StatValue(static_cast<std::int64_t>(size)));
        m.emplace("idle", StatValue(static_cast<std::int64_t>(idle)));
        m.emplace("in_use", StatValue(static_cast<std::int64_t>(in_use)));
        m.emplace("waiting", StatValue(static_cast<std::int64_t>(waiting)));
        m.emplace("created", StatValue(static_cast<std::int64_t>(created)));
        m.emplace("create_failures", StatValue(static_cast<std::int64_t>(create_failures)));
        m.emplace("acquired", StatValue(static_cast<std::int64_t>(acquired)));
        m.emplace("released", StatValue(static_cast<std::int64_t>(released)));
        m.emplace("timeouts", StatValue(static_cast<std::int64_t>(timeouts)));
        m.emplace("closed", StatValue(static_cast<std::int64_t>(closed)));
        m.emplace("leaks", StatValue(static_cast<std::int64_t>(leaks)));
        m.emplace("closed_by_reason", StatValue(closed_by_reason));
        m.emplace("avg_acquire_wait", StatValue(avg_acquire_wait));
        m.emplace("p50_acquire_wait", StatValue(p50_acquire_wait));
        m.emplace("p95_acquire_wait", StatValue(p95_acquire_wait));
        m.emplace("p99_acquire_wait", StatValue(p99_acquire_wait));
        m.emplace("avg_create_latency", StatValue(avg_create_latency));
        m.emplace("p50_create_latency", StatValue(p50_create_latency));
        m.emplace("p95_create_latency", StatValue(p95_create_latency));
        m.emplace("p99_create_latency", StatValue(p99_create_latency));
        if (breaker_state.has_value()) {
            m.emplace("breaker_state", StatValue(*breaker_state));
        } else {
            m.emplace("breaker_state", StatValue(StatNull{}));
        }
        return m;
    }
};

// The point-in-time gauges a collector doesn't itself track (supplied by the pool at snapshot).
struct StatsGauges {
    std::string name;
    std::size_t max_size = 0;
    std::size_t size = 0;
    std::size_t idle = 0;
    std::size_t in_use = 0;
    std::size_t waiting = 0;
    std::optional<std::string> breaker_state;
};

// A `PoolListener` that counts events and keeps bounded windows of acquire-wait and
// create-latency samples for percentile reporting.
template <class T>
class StatsCollector : public PoolListener<T> {
public:
    StatsCollector() = default;

    PoolStats snapshot(const StatsGauges& g) const {
        std::lock_guard<std::mutex> lock(mu_);
        std::vector<double> waits = waits_;
        std::sort(waits.begin(), waits.end());
        std::vector<double> creates = creates_;
        std::sort(creates.begin(), creates.end());

        PoolStats s;
        s.name = g.name;
        s.max_size = g.max_size;
        s.size = g.size;
        s.idle = g.idle;
        s.in_use = g.in_use;
        s.waiting = g.waiting;
        s.created = created_;
        s.create_failures = create_failures_;
        s.acquired = acquired_;
        s.released = released_;
        s.timeouts = timeouts_;
        s.closed = closed_;
        s.leaks = leaks_;
        s.closed_by_reason = by_reason_;
        s.avg_acquire_wait = detail::average(waits);
        s.p50_acquire_wait = detail::percentile(waits, 0.50);
        s.p95_acquire_wait = detail::percentile(waits, 0.95);
        s.p99_acquire_wait = detail::percentile(waits, 0.99);
        s.avg_create_latency = detail::average(creates);
        s.p50_create_latency = detail::percentile(creates, 0.50);
        s.p95_create_latency = detail::percentile(creates, 0.95);
        s.p99_create_latency = detail::percentile(creates, 0.99);
        s.breaker_state = g.breaker_state;
        return s;
    }

    void on_connection_created(const PooledConnection<T>& /*conn*/, double duration) override {
        std::lock_guard<std::mutex> lock(mu_);
        created_ += 1;
        detail::push_window(creates_, duration);
    }

    void on_connection_closed(const PooledConnection<T>& /*conn*/, CloseReason reason) override {
        std::lock_guard<std::mutex> lock(mu_);
        closed_ += 1;
        by_reason_[close_reason_value(reason)] += 1;
    }

    void on_create_failed(const std::exception& /*error*/) override {
        std::lock_guard<std::mutex> lock(mu_);
        create_failures_ += 1;
    }

    void on_acquired(const PooledConnection<T>& /*conn*/, double wait_time) override {
        std::lock_guard<std::mutex> lock(mu_);
        acquired_ += 1;
        detail::push_window(waits_, wait_time);
    }

    void on_released(const PooledConnection<T>& /*conn*/, double /*hold_time*/) override {
        std::lock_guard<std::mutex> lock(mu_);
        released_ += 1;
    }

    void on_acquire_timeout(double /*waited*/) override {
        std::lock_guard<std::mutex> lock(mu_);
        timeouts_ += 1;
    }

    void on_connection_leak(const PooledConnection<T>& /*conn*/, double /*held_for*/) override {
        std::lock_guard<std::mutex> lock(mu_);
        leaks_ += 1;
    }

    void on_breaker_state_change(BreakerState /*old_state*/, BreakerState /*new_state*/) override {}

    // Test-only inspection of the bounded acquire-wait window size.
    [[nodiscard]] std::size_t waits_window_size() const {
        std::lock_guard<std::mutex> lock(mu_);
        return waits_.size();
    }

    [[nodiscard]] double waits_window_front() const {
        std::lock_guard<std::mutex> lock(mu_);
        return waits_.front();
    }

private:
    mutable std::mutex mu_;
    std::uint64_t created_ = 0;
    std::uint64_t create_failures_ = 0;
    std::uint64_t acquired_ = 0;
    std::uint64_t released_ = 0;
    std::uint64_t timeouts_ = 0;
    std::uint64_t closed_ = 0;
    std::uint64_t leaks_ = 0;
    StatMap by_reason_;
    std::vector<double> waits_;
    std::vector<double> creates_;
};

}  // namespace connpool

#endif  // CONNPOOL_OBSERVABILITY_STATS_HPP
