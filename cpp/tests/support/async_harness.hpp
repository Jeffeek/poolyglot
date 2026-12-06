// Shared async test fakes: an async factory over a FactoryState, plus an AsyncHarness that
// wires an AsyncConnectionPool to a ManualClock + seeded RNG. Reuses the sync harness's `Conn`,
// `FactoryState`, and `Recorder` (identical bookkeeping); only the factory differs, since its
// methods return Task<...>.
//
// A "slow create" is modelled by a gate: when `block_create()` is set, create() suspends on a
// far-future deadline so the pool's create_timeout timer preempts it (the single-threaded
// analog of a backend that never answers). `unblock_create()` releases it.
#ifndef CONNPOOL_TESTS_SUPPORT_ASYNC_HARNESS_HPP
#define CONNPOOL_TESTS_SUPPORT_ASYNC_HARNESS_HPP

#include <atomic>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "connpool/core/clock.hpp"
#include "connpool/core/rng.hpp"
#include "connpool/factories/async_factory.hpp"
#include "connpool/observability/events.hpp"
#include "connpool/policy/config.hpp"
#include "connpool/pools/async_pool.hpp"
#include "connpool/pools/async_primitives.hpp"
#include "support/harness.hpp"  // Conn, FactoryState, Recorder, CreateFailed, ResetFailed

namespace connpool::testing {

// An AsyncConnectionFactory over the shared FactoryState. Delegates the same knobs as the sync
// TestFactory; the only addition is a create gate for cancellation / create-timeout tests.
class AsyncTestFactory : public AsyncConnectionFactory<Conn> {
public:
    explicit AsyncTestFactory(std::shared_ptr<FactoryState> state) : state_(std::move(state)) {}

    // When true, create() suspends on a never-fired gate (a blocked backend). The pool's
    // create_timeout timer fires first, modelling a slow create for timeout/cancel tests.
    void set_block_create(std::shared_ptr<std::atomic<bool>> gate) { gate_ = std::move(gate); }

    Task<Conn> create() override {
        if (gate_ && gate_->load()) {
            // Suspend "forever" — a deadline far beyond any create_timeout the tests use. The
            // executor fires the pool's shorter create_timeout timer first.
            AsyncCondition never;
            co_await never.wait(std::optional<double>(1e18));
        }
        co_return state_->do_create();
    }

    Task<bool> validate(const Conn& c) override { co_return state_->do_validate(c); }

    Task<void> reset(const Conn& c) override {
        state_->do_reset(c);
        co_return;
    }

    Task<void> close(const Conn& c) override {
        state_->do_close(c);
        co_return;
    }

    bool is_fatal_error(const std::exception&) override { return state_->fatal(); }

private:
    std::shared_ptr<FactoryState> state_;
    std::shared_ptr<std::atomic<bool>> gate_;
};

// Wires an async pool to a controllable clock, seeded RNG and shared factory state.
class AsyncHarness {
public:
    std::shared_ptr<ManualClock> clock = std::make_shared<ManualClock>(1000.0);
    std::shared_ptr<FactoryState> fac = std::make_shared<FactoryState>();
    std::shared_ptr<std::atomic<bool>> create_gate = std::make_shared<std::atomic<bool>>(false);

    std::shared_ptr<AsyncTestFactory> factory() {
        auto f = std::make_shared<AsyncTestFactory>(fac);
        f->set_block_create(create_gate);
        return f;
    }

    AsyncConnectionPool<Conn> pool(PoolConfig cfg) {
        return AsyncConnectionPool<Conn>(factory(), std::move(cfg), options({}));
    }

    AsyncConnectionPool<Conn> pool_with(
        PoolConfig cfg, std::vector<std::shared_ptr<PoolListener<Conn>>> listeners) {
        return AsyncConnectionPool<Conn>(factory(), std::move(cfg), options(std::move(listeners)));
    }

private:
    AsyncPoolOptions<Conn> options(std::vector<std::shared_ptr<PoolListener<Conn>>> listeners) {
        AsyncPoolOptions<Conn> o;
        o.name = "test";
        o.clock = clock;
        o.rng = std::make_unique<SystemRng>(1);
        o.listeners = std::move(listeners);
        return o;
    }
};

}  // namespace connpool::testing

#endif  // CONNPOOL_TESTS_SUPPORT_ASYNC_HARNESS_HPP
