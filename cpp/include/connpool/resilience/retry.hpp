// Retry policy: exponential backoff with jitter for `factory.create()`.
#ifndef CONNPOOL_RESILIENCE_RETRY_HPP
#define CONNPOOL_RESILIENCE_RETRY_HPP

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <exception>
#include <functional>

#include "connpool/core/errors.hpp"
#include "connpool/core/rng.hpp"

namespace connpool {

// A predicate deciding whether a given factory error is retryable.
using RetryOn = std::function<bool(const std::exception& err)>;

// How to retry `factory.create()`: exponential backoff with jitter.
//
// `jitter` in [0, 1]: 0 = deterministic delays, 1 = "full jitter" (uniform in [0, delay]).
// `retry_on` narrows what is retryable (e.g. don't retry auth failures); an empty function
// means retry everything.
struct RetryPolicy {
    // Maximum attempts (including the first). 1 = no retries.
    std::uint32_t max_attempts = 3;
    // Base delay in seconds for the first retry.
    double base_delay = 0.1;
    // Upper bound on any single delay, in seconds.
    double max_delay = 5.0;
    // Exponential growth factor between attempts.
    double multiplier = 2.0;
    // Jitter fraction in [0, 1].
    double jitter = 0.5;
    // Optional predicate: retry only when it returns true. Empty = retry everything.
    RetryOn retry_on;

    // A policy that never retries (one attempt only).
    static RetryPolicy no_retry() {
        RetryPolicy p;
        p.max_attempts = 1;
        return p;
    }

    // Checks the policy's invariants; throws PoolConfigError on the first violation.
    void validate() const {
        if (max_attempts < 1) {
            throw PoolConfigError("retry.max_attempts must be >= 1");
        }
        if (base_delay < 0.0 || max_delay < 0.0 || multiplier < 1.0) {
            throw PoolConfigError("retry delays must be >= 0 and multiplier >= 1");
        }
        if (jitter < 0.0 || jitter > 1.0) {
            throw PoolConfigError("retry.jitter must be within [0, 1]");
        }
    }

    // Reports whether `err` is retryable under this policy.
    [[nodiscard]] bool should_retry(const std::exception& err) const {
        if (!retry_on) {
            return true;
        }
        return retry_on(err);
    }

    // The delay before the next attempt, given how many attempts have failed so far
    // (`failed_attempts` is 1-based: pass 1 after the first failure).
    [[nodiscard]] double delay_for(std::uint32_t failed_attempts, Rng& rng) const {
        // base_delay == 0 means no backoff configured; guard separately so a large
        // `std::pow(..)` overflow to +Inf can't turn `0.0 * Inf` into NaN.
        double ceiling;
        if (base_delay == 0.0) {
            ceiling = 0.0;
        } else {
            ceiling = std::min(max_delay,
                                base_delay * std::pow(multiplier, static_cast<double>(failed_attempts) - 1.0));
        }
        return ceiling * (1.0 - jitter + jitter * rng.next_double());
    }
};

}  // namespace connpool

#endif  // CONNPOOL_RESILIENCE_RETRY_HPP
