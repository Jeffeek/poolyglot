// `PoolRegistry`: one `ConnectionPool` per key (per host, tenant, database…), created on
// demand.
#ifndef CONNPOOL_POOLS_REGISTRY_HPP
#define CONNPOOL_POOLS_REGISTRY_HPP

#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "connpool/core/clock.hpp"
#include "connpool/core/errors.hpp"
#include "connpool/core/timeouts.hpp"
#include "connpool/factories/factory.hpp"
#include "connpool/observability/events.hpp"
#include "connpool/policy/config.hpp"
#include "connpool/pools/sync_pool.hpp"

namespace connpool {

// Hands out one `ConnectionPool` per key, built on first use. It is **lazy**: a pool is created
// on first access and is NOT opened, so it does no background maintenance unless you open it
// yourself.
//
// `K` must be copyable, hashable, and convertible to a name via `to_name` (defaults to
// std::to_string-like via a user callback); `T` has the same identity requirements as
// `ConnectionPool<T>`.
template <class K, class T>
class PoolRegistry {
public:
    using FactoryFor = std::function<std::shared_ptr<ConnectionFactory<T>>(const K&)>;
    using NameFor = std::function<std::string(const K&)>;

    // Builds a registry. `factory_for` makes the factory for a given key; `config` is shared by
    // every pool; `name_for` derives each pool's name from its key.
    PoolRegistry(FactoryFor factory_for, PoolConfig config, NameFor name_for)
        : factory_for_(std::move(factory_for)),
          name_for_(std::move(name_for)),
          config_(std::move(config)) {}

    // Shares `clock` with every pool the registry creates.
    PoolRegistry& with_clock(std::shared_ptr<Clock> clock) {
        clock_ = std::move(clock);
        return *this;
    }

    // Shares `listeners` with every pool the registry creates.
    PoolRegistry& with_listeners(std::vector<std::shared_ptr<PoolListener<T>>> listeners) {
        listeners_ = std::move(listeners);
        return *this;
    }

    // Returns the pool for `key`, creating it on first use. The returned handle shares the
    // registry-owned pool.
    ConnectionPool<T> pool(const K& key) {
        std::lock_guard<std::mutex> lock(mu_);
        if (closed_) {
            throw PoolClosedError("registry is closed");
        }
        auto it = pools_.find(key);
        if (it != pools_.end()) {
            return it->second;
        }
        PoolOptions<T> options;
        options.name = name_for_(key);
        options.clock = clock_;
        options.listeners = listeners_;
        ConnectionPool<T> p(factory_for_(key), config_, std::move(options));
        pools_.emplace(key, p);
        return p;
    }

    // Borrows a connection from the pool for `key` for the duration of `f`.
    template <class F>
    auto with_connection(const K& key, Timeout timeout, F&& f)
        -> decltype(f(std::declval<const T&>())) {
        return pool(key).with_connection(timeout, std::forward<F>(f));
    }

    // Closes every pool and rejects further use.
    void close() {
        std::unordered_map<K, ConnectionPool<T>> pools;
        {
            std::lock_guard<std::mutex> lock(mu_);
            closed_ = true;
            pools = std::move(pools_);
            pools_.clear();
        }
        for (auto& entry : pools) {
            entry.second.close();
        }
    }

private:
    FactoryFor factory_for_;
    NameFor name_for_;
    PoolConfig config_;
    std::shared_ptr<Clock> clock_;
    std::vector<std::shared_ptr<PoolListener<T>>> listeners_;
    std::mutex mu_;
    std::unordered_map<K, ConnectionPool<T>> pools_;
    bool closed_ = false;
};

}  // namespace connpool

#endif  // CONNPOOL_POOLS_REGISTRY_HPP
