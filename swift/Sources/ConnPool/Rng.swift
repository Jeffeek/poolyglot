import Foundation

/// A source of uniform `Double`s in `[0, 1)`. Mirrors `random.Random.random()` /
/// `rand.Rand.Float64()` from the sibling implementations. The library never needs cryptographic
/// randomness — only uniform values to spread retries and connection lifetimes.
public protocol Rng: AnyObject, Sendable {
    /// Returns the next uniform value in `[0, 1)`.
    func nextDouble() -> Double
}

/// The default ``Rng``: a SplitMix64 PRNG. Non-cryptographic — it exists only to jitter timings.
/// Rather than pull in a dependency (and break the zero-runtime-dependency rule), we ship this
/// small generator; tests inject a deterministic seed for reproducibility.
///
/// See <https://prng.di.unimi.it/splitmix64.c>.
public final class SystemRng: Rng, @unchecked Sendable {
    private var state: UInt64

    /// Builds a generator with a fresh, process-randomized seed.
    public convenience init() {
        self.init(seed: UInt64.random(in: UInt64.min...UInt64.max))
    }

    /// Builds a generator from an explicit seed (deterministic; used in tests).
    public init(seed: UInt64) {
        self.state = seed
    }

    private func nextUInt64() -> UInt64 {
        // SplitMix64 (all arithmetic wraps).
        state = state &+ 0x9E37_79B9_7F4A_7C15
        var z = state
        z = (z ^ (z >> 30)) &* 0xBF58_476D_1CE4_E5B9
        z = (z ^ (z >> 27)) &* 0x94D0_49BB_1331_11EB
        return z ^ (z >> 31)
    }

    public func nextDouble() -> Double {
        // Take the top 53 bits for a uniform double in [0, 1), the usual construction.
        Double(nextUInt64() >> 11) / Double(UInt64(1) << 53)
    }
}
