// `ConnectionFactory`: the ONE seam between the pool and the outside world (blocking).
#ifndef CONNPOOL_FACTORIES_FACTORY_HPP
#define CONNPOOL_FACTORIES_FACTORY_HPP

#include <exception>
#include <functional>
#include <utility>

namespace connpool {

// Implement this to pool anything (DB driver, HTTP client, SSH session, socket…) — or build one
// from closures via `FnFactory`.
//
// `create` must return a **distinct** object each call; the pool tracks borrow state by value
// identity and rejects a factory that returns an object it already manages.
//
// The factory's methods signal failure by throwing (the C++ analog of Rust's
// `Result<_, FactoryError>`): `create`/`reset`/`close` may throw any exception.
template <class T>
class ConnectionFactory {
public:
    virtual ~ConnectionFactory() = default;

    // Opens a new connection. Should enforce its own connect timeout. Throws on failure.
    virtual T create() = 0;

    // A cheap liveness check (e.g. `SELECT 1`). false = dead. Defaults to true.
    virtual bool validate(const T& /*conn*/) { return true; }

    // Called on release to scrub session state (e.g. rollback). Defaults to a no-op; throws on
    // failure.
    virtual void reset(const T& /*conn*/) {}

    // Disposes of a connection. Defaults to a no-op; override when explicit teardown is needed.
    virtual void close(const T& /*conn*/) {}

    // Whether `err` (raised by user code using the connection) proves the connection is broken,
    // so it is discarded without further checks. Defaults to false.
    virtual bool is_fatal_error(const std::exception& /*err*/) { return false; }
};

// A `ConnectionFactory` built from plain closures. Unset hooks fall back to the base defaults.
template <class T>
class FnFactory : public ConnectionFactory<T> {
public:
    using CreateFn = std::function<T()>;
    using ValidateFn = std::function<bool(const T&)>;
    using ResetFn = std::function<void(const T&)>;
    using CloseFn = std::function<void(const T&)>;
    using IsFatalFn = std::function<bool(const std::exception&)>;

    explicit FnFactory(CreateFn create) : create_fn_(std::move(create)) {}

    FnFactory& with_validate(ValidateFn f) {
        validate_fn_ = std::move(f);
        return *this;
    }
    FnFactory& with_reset(ResetFn f) {
        reset_fn_ = std::move(f);
        return *this;
    }
    FnFactory& with_close(CloseFn f) {
        close_fn_ = std::move(f);
        return *this;
    }
    FnFactory& with_is_fatal_error(IsFatalFn f) {
        is_fatal_fn_ = std::move(f);
        return *this;
    }

    T create() override { return create_fn_(); }

    bool validate(const T& conn) override { return validate_fn_ ? validate_fn_(conn) : true; }

    void reset(const T& conn) override {
        if (reset_fn_) {
            reset_fn_(conn);
        }
    }

    void close(const T& conn) override {
        if (close_fn_) {
            close_fn_(conn);
        }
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

#endif  // CONNPOOL_FACTORIES_FACTORY_HPP
