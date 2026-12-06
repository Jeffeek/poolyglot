#include "connpool/core/errors.hpp"

#include <cstdio>

namespace connpool {

std::string CircuitOpenError::build_message(double retry_after) {
    // Matches the wire format of the sibling implementations: one decimal place.
    char buf[64];
    std::snprintf(buf, sizeof(buf), "circuit breaker is open; retry in ~%.1fs", retry_after);
    return std::string(buf);
}

}  // namespace connpool
