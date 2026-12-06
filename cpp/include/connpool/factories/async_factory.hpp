// `AsyncConnectionFactory`: the async seam users implement to pool anything.
//
// Unlike a cancellation-token design, cancellation here is "destroy the Task" (the C++ analog
// of Rust's "drop the future"). The pool enforces `create_timeout` by racing `create` against a
// timer, and shields disposal by running `close` to completion. Methods return `Task<...>`;
// coroutines as virtual overrides are standard-supported.
#ifndef CONNPOOL_FACTORIES_ASYNC_FACTORY_HPP
#define CONNPOOL_FACTORIES_ASYNC_FACTORY_HPP

#include <exception>
#include <functional>
#include <utility>

#include "connpool/pools/async_primitives.hpp"

namespace connpool {

// Implement this to pool anything asynchronously. `create` must return a distinct object each
// call (tracked by value identity). Failure is signalled by throwing inside the coroutine.
template <class T>
class AsyncConnectionFactory {
public:
    virtual ~AsyncConnectionFactory() = default;

    // Opens a new connection. Throws on failure.
    virtual Task<T> create() = 0;

    // A cheap liveness check. Defaults to true.
    virtual Task<bool> validate(const T& /*conn*/) { co_return true; }

    // Scrubs session state on release. Defaults to a no-op; throws on failure.
    virtual Task<void> reset(const T& /*conn*/) { co_return; }

    // Disposes of a connection. Defaults to a no-op.
    virtual Task<void> close(const T& /*conn*/) { co_return; }

    // Whether `err` proves the connection is broken. Defaults to false.
    virtual bool is_fatal_error(const std::exception& /*err*/) { return false; }
};

// An AsyncConnectionFactory built from closures returning Task<...>. Unset hooks fall back to
// the base defaults.
template <class T>
class AsyncFnFactory : public AsyncConnectionFactory<T> {
public:
    using CreateFn = std::function<Task<T>()>;
    using ValidateFn = std::function<Task<bool>(const T&)>;
    using ResetFn = std::function<Task<void>(const T&)>;
    using CloseFn = std::function<Task<void>(const T&)>;
    using IsFatalFn = std::function<bool(const std::exception&)>;

    explicit AsyncFnFactory(CreateFn create) : create_fn_(std::move(create)) {}

    AsyncFnFactory& with_validate(ValidateFn f) {
        validate_fn_ = std::move(f);
        return *this;
    }
    AsyncFnFactory& with_reset(ResetFn f) {
        reset_fn_ = std::move(f);
        return *this;
    }
    AsyncFnFactory& with_close(CloseFn f) {
        close_fn_ = std::move(f);
        return *this;
    }
    AsyncFnFactory& with_is_fatal_error(IsFatalFn f) {
        is_fatal_fn_ = std::move(f);
        return *this;
    }

    Task<T> create() override { return create_fn_(); }

    Task<bool> validate(const T& conn) override {
        if (validate_fn_) {
            return validate_fn_(conn);
        }
        return AsyncConnectionFactory<T>::validate(conn);
    }

    Task<void> reset(const T& conn) override {
        if (reset_fn_) {
            return reset_fn_(conn);
        }
        return AsyncConnectionFactory<T>::reset(conn);
    }

    Task<void> close(const T& conn) override {
        if (close_fn_) {
            return close_fn_(conn);
        }
        return AsyncConnectionFactory<T>::close(conn);
    }

    bool is_fatal_error(const std::exception& err) override {
        return is_fatal_fn_ ? is_fatal_fn_(err) : false;
    }

private:
    CreateFn create_fn_;
    ValidateFn validate_fn_;
    ResetFn reset_fn_;
    CloseFn close_fn_;
    IsFatalFn is_fatal_fn_;
};

}  // namespace connpool

#endif  // CONNPOOL_FACTORIES_ASYNC_FACTORY_HPP
