// The per-call acquire timeout argument and the deadline math.
#ifndef CONNPOOL_CORE_TIMEOUTS_HPP
#define CONNPOOL_CORE_TIMEOUTS_HPP

#include <optional>

namespace connpool {

// The per-call acquire timeout. One of three things:
//
// - `Timeout::unset()` — use the pool's configured `acquire_timeout` default.
// - `Timeout::infinite()` — wait forever.
// - `Timeout::of(s)` — wait that many seconds (`0.0` = don't wait).
class Timeout {
public:
    enum class Kind { Unset, Infinite, Of };

    static Timeout unset() { return Timeout(Kind::Unset, 0.0); }
    static Timeout infinite() { return Timeout(Kind::Infinite, 0.0); }
    static Timeout of(double seconds) { return Timeout(Kind::Of, seconds); }

    // Maps nullopt -> Infinite and a value -> Of.
    static Timeout from_optional(std::optional<double> seconds) {
        if (!seconds.has_value()) {
            return infinite();
        }
        return of(*seconds);
    }

    [[nodiscard]] Kind kind() const { return kind_; }
    [[nodiscard]] double seconds() const { return seconds_; }

    bool operator==(const Timeout& other) const {
        return kind_ == other.kind_ && (kind_ != Kind::Of || seconds_ == other.seconds_);
    }

    // Resolves this timeout against a default (nullopt = forever) at time `now`, returning the
    // absolute deadline (nullopt = no deadline / wait forever).
    [[nodiscard]] std::optional<double> compute_deadline(std::optional<double> dflt,
                                                         double now) const {
        switch (kind_) {
            case Kind::Unset:
                if (dflt.has_value()) {
                    return now + *dflt;
                }
                return std::nullopt;
            case Kind::Infinite:
                return std::nullopt;
            case Kind::Of:
                return now + seconds_;
        }
        return std::nullopt;  // unreachable
    }

private:
    Timeout(Kind kind, double seconds) : kind_(kind), seconds_(seconds) {}
    Kind kind_;
    double seconds_;
};

// Seconds left until `deadline` (nullopt = no deadline).
inline std::optional<double> remaining(std::optional<double> deadline, double now) {
    if (deadline.has_value()) {
        return *deadline - now;
    }
    return std::nullopt;
}

}  // namespace connpool

#endif  // CONNPOOL_CORE_TIMEOUTS_HPP
