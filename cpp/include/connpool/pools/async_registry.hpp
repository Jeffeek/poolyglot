// `AsyncPoolRegistry`: one `AsyncConnectionPool` per key, created on demand.
#ifndef CONNPOOL_POOLS_ASYNC_REGISTRY_HPP
#define CONNPOOL_POOLS_ASYNC_REGISTRY_HPP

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
#include "connpool/factories/async_factory.hpp"
#include "connpool/observability/events.hpp"
#include "connpool/policy/config.hpp"
#include "connpool/pools/async_pool.hpp"
#include "connpool/pools/async_primitives.hpp"

namespace connpool {

// Hands out one `AsyncConnectionPool` per key, built on first use. Lazy: pools are not opened
// automatically.
template <class K, class T>
class AsyncPoolRegistry {
public:
    using FactoryFor = std::function<std::shared_ptr<AsyncConnectionFactory<T>>(const K&)>;
    using NameFor = std::function<std::string(const K&)>;

    AsyncPoolRegistry(FactoryFor factory_for, PoolConfig config, NameFor name_for)
        : factory_for_(std::move(factory_for)),
          name_for_(std::move(name_for)),
          config_(std::move(config)) {}

    AsyncPoolRegistry& with_clock(std::shared_ptr<Clock> clock) {
        clock_ = std::move(clock);
        return *this;
    }

    AsyncPoolRegistry& with_listeners(std::vector<std::shared_ptr<PoolListener<T>>> listeners) {
        listeners_ = std::move(listeners);
        return *this;
    }

    // Returns the pool for `key`, creating it on first use.
    AsyncConnectionPool<T> pool(const K& key) {
        std::lock_guard<std::mutex> lock(mu_);
        if (closed_) {
            throw PoolClosedError("registry is closed");
        }
        auto it = pools_.find(key);
        if (it != pools_.end()) {
            return it->second;
        }
        AsyncPoolOptions<T> options;
        options.name = name_for_(key);
        options.clock = clock_;
        options.listeners = listeners_;
        AsyncConnectionPool<T> p(factory_for_(key), config_, std::move(options));
        pools_.emplace(key, p);
        return p;
    }

    // Closes every pool and rejects further use.
    Task<void> close() {
        std::unordered_map<K, AsyncConnectionPool<T>> pools;
        {
            std::lock_guard<std::mutex> lock(mu_);
            closed_ = true;
            pools = std::move(pools_);
            pools_.clear();
        }
        for (auto& entry : pools) {
            co_await entry.second.close();
        }
        co_return;
    }

private:
    FactoryFor factory_for_;
    NameFor name_for_;
    PoolConfig config_;
    std::shared_ptr<Clock> clock_;
    std::vector<std::shared_ptr<PoolListener<T>>> listeners_;
    std::mutex mu_;
    std::unordered_map<K, AsyncConnectionPool<T>> pools_;
    bool closed_ = false;
};

}  // namespace connpool

#endif  // CONNPOOL_POOLS_ASYNC_REGISTRY_HPP
