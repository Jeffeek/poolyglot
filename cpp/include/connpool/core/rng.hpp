// A tiny, dependency-free random source for jitter (retry backoff and lifetime jitter).
//
// The library never needs cryptographic randomness — only uniform doubles in [0, 1) to
// spread retries and connection lifetimes. Rather than pull in a dependency (and break the
// zero-runtime-dependency rule), we ship a small SplitMix64 generator seeded from
// std::random_device. Tests inject a deterministic seed for reproducibility.
//
// SplitMix64: https://prng.di.unimi.it/splitmix64.c
#ifndef CONNPOOL_CORE_RNG_HPP
#define CONNPOOL_CORE_RNG_HPP

#include <cstdint>
#include <random>

namespace connpool {

// A source of uniform doubles in [0, 1). Mirrors `random.Random.random()` /
// `rand.Rand.Float64()` from the sibling implementations.
class Rng {
public:
    virtual ~Rng() = default;
    // Returns the next uniform value in [0, 1).
    virtual double next_double() = 0;
};

// The default Rng: a SplitMix64 PRNG seeded from std::random_device. Non-cryptographic — it
// exists only to jitter timings.
class SystemRng : public Rng {
public:
    // Builds a generator with a fresh, random seed.
    SystemRng() : SystemRng(seed_from_device()) {}

    // Builds a generator from an explicit seed (deterministic; used in tests).
    explicit SystemRng(std::uint64_t seed) : state_(seed) {}

    double next_double() override {
        // Take the top 53 bits for a uniform double in [0, 1), the usual construction.
        return static_cast<double>(next_u64() >> 11) / static_cast<double>(1ULL << 53);
    }

private:
    static std::uint64_t seed_from_device() {
        std::random_device rd;
        return (static_cast<std::uint64_t>(rd()) << 32) ^ static_cast<std::uint64_t>(rd());
    }

    std::uint64_t next_u64() {
        state_ += 0x9E3779B97F4A7C15ULL;
        std::uint64_t z = state_;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
        return z ^ (z >> 31);
    }

    std::uint64_t state_;
};

}  // namespace connpool

#endif  // CONNPOOL_CORE_RNG_HPP
