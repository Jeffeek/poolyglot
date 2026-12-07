// connpool — a connection-pool library with identical behavior across languages (the C++ port
// of poolyglot). This umbrella header is the public-API facade: include it to get the whole
// library. Internal headers may move freely as long as this facade is stable.
//
// Layering (strict, downward-only): core -> resilience -> policy ->
// factories/observability -> pools.
#ifndef CONNPOOL_CONNPOOL_HPP
#define CONNPOOL_CONNPOOL_HPP

// The library version. Kept in lock-step with the repo-root VERSION file by release.sh.
#define CONNPOOL_VERSION "1.0.19"

// core
#include "connpool/core/clock.hpp"
#include "connpool/core/connection.hpp"
#include "connpool/core/errors.hpp"
#include "connpool/core/rng.hpp"
#include "connpool/core/timeouts.hpp"

// resilience
#include "connpool/resilience/breaker.hpp"
#include "connpool/resilience/retry.hpp"

// policy
#include "connpool/policy/config.hpp"
#include "connpool/policy/lifecycle.hpp"

// factories
#include "connpool/factories/async_factory.hpp"
#include "connpool/factories/factory.hpp"

// observability
#include "connpool/observability/events.hpp"
#include "connpool/observability/stats.hpp"

// pools
#include "connpool/pools/async_pool.hpp"
#include "connpool/pools/async_primitives.hpp"
#include "connpool/pools/async_registry.hpp"
#include "connpool/pools/registry.hpp"
#include "connpool/pools/sync_pool.hpp"

#endif  // CONNPOOL_CONNPOOL_HPP
