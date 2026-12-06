// The error taxonomy raised by the pool.
//
// The sibling implementations use an exception hierarchy (Python/C#/Java), a single enum
// (Rust), or a marker interface over several structs (Go). C++'s idiom is an exception
// hierarchy rooted at a single base: callers `catch (const PoolTimeoutError&)` (the analog of
// `except PoolTimeoutError`). The taxonomy — config, closed, timeout, exhausted,
// connection-create, circuit-open, invalid-release — is preserved one-to-one.
#ifndef CONNPOOL_CORE_ERRORS_HPP
#define CONNPOOL_CORE_ERRORS_HPP

#include <exception>
#include <stdexcept>
#include <string>
#include <utility>

namespace connpool {

// Base of every error the pool raises. Mirrors the `PoolError` base type of the other
// languages; each subclass corresponds to a sibling error class.
class PoolError : public std::runtime_error {
public:
    explicit PoolError(const std::string& message) : std::runtime_error(message) {}
};

// Invalid pool / breaker / retry configuration.
class PoolConfigError : public PoolError {
public:
    explicit PoolConfigError(const std::string& message) : PoolError(message) {}
};

// The pool has been closed; no more connections can be acquired.
class PoolClosedError : public PoolError {
public:
    explicit PoolClosedError(const std::string& message) : PoolError(message) {}
};

// No connection became available before the acquire deadline.
class PoolTimeoutError : public PoolError {
public:
    explicit PoolTimeoutError(const std::string& message) : PoolError(message) {}
};

// The pool is full and the waiter queue is at `max_waiters`.
class PoolExhaustedError : public PoolError {
public:
    explicit PoolExhaustedError(const std::string& message) : PoolError(message) {}
};

// The factory failed to create a connection after all retries. The original error, if any, is
// available via `cause()` (the analog of Rust's `Error::source` / Python's `__cause__`).
class ConnectionCreateError : public PoolError {
public:
    ConnectionCreateError(const std::string& message, std::exception_ptr cause)
        : PoolError(message), cause_(std::move(cause)) {}

    explicit ConnectionCreateError(const std::string& message)
        : ConnectionCreateError(message, nullptr) {}

    // The underlying factory error, or nullptr if none was captured.
    [[nodiscard]] std::exception_ptr cause() const noexcept { return cause_; }

private:
    std::exception_ptr cause_;
};

// The circuit breaker is rejecting calls to protect a failing backend. `retry_after` is the
// approximate seconds until it probes again.
class CircuitOpenError : public PoolError {
public:
    explicit CircuitOpenError(double retry_after)
        : PoolError(build_message(retry_after)), retry_after_(retry_after) {}

    // Approximate seconds until the breaker probes again.
    [[nodiscard]] double retry_after() const noexcept { return retry_after_; }

private:
    static std::string build_message(double retry_after);
    double retry_after_;
};

// An object that is not checked out from this pool was released — a double release?
class InvalidReleaseError : public PoolError {
public:
    explicit InvalidReleaseError(const std::string& message) : PoolError(message) {}
};

}  // namespace connpool

#endif  // CONNPOOL_CORE_ERRORS_HPP
