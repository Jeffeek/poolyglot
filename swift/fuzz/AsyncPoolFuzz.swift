import ConnPool
import Foundation

// Seeded op-sequence fuzzer for `AsyncConnectionPool`, modeled on go/fuzz_test.go's
// FuzzAsyncPoolSequence and rust/fuzz/fuzz_targets/async_pool_cancel.rs. Swift's libFuzzer story
// is fragile on Linux (no stable swiftpm-fuzz driver across toolchains), so this drives the same
// idea deterministically: a local SplitMix64 PRNG decodes a bounded op sequence per seed, and the
// pool's accounting invariant (idle + inUse == size, from the coarsely-available `PoolStats`) is
// checked after every settled op and after draining. Seeds run 0..N so a failure is reproducible
// by seed number alone — this is a plain executable (not a test target) so `swift test` /
// run_tests.sh's 100%-coverage gate never touches it (see swift/fuzz/README.md).

/// A minimal SplitMix64 PRNG, local to the fuzz harness (the library's `SystemRng` only exposes
/// `nextDouble()`; op decoding wants raw integers).
private struct SplitMix64 {
    private var state: UInt64
    init(seed: UInt64) { self.state = seed }

    mutating func next() -> UInt64 {
        state = state &+ 0x9E37_79B9_7F4A_7C15
        var z = state
        z = (z ^ (z >> 30)) &* 0xBF58_476D_1CE4_E5B9
        z = (z ^ (z >> 27)) &* 0x94D0_49BB_1331_11EB
        return z ^ (z >> 31)
    }

    /// Uniform value in `0..<bound` (`bound > 0`).
    mutating func nextInt(_ bound: Int) -> Int {
        Int(next() % UInt64(bound))
    }
}

/// The pooled connection: tracked by reference identity, like every other fuzz/test fake.
/// `@unchecked Sendable`: immutable after construction, safely shared across the harness's tasks.
private final class Conn: @unchecked Sendable {
    let id: UInt64
    init(id: UInt64) { self.id = id }
}

/// A trivial factory: `create` yields briefly (so cancel-mid-flight has a window to land inside
/// it) and hands back a fresh `Conn`. The connection id is only a label — the pool tracks
/// connections by reference identity — so a lock-free random id avoids shared mutable state in the
/// async `create` (an `NSLock` is unavailable from async contexts under Swift 6).
private final class FuzzFactory: AsyncConnectionFactory, @unchecked Sendable {
    typealias Connection = Conn

    func create() async throws -> Conn {
        try? await Task.sleep(nanoseconds: 50_000)
        return Conn(id: UInt64.random(in: UInt64.min...UInt64.max))
    }
}

/// Watchdog ceiling for a single op: any op taking longer than this is a deadlock finding, not a
/// slow pass.
private let opDeadline: UInt64 = 2_000_000_000  // 2s

/// Races an op's own `Task` against a deadline `Task`; if the deadline wins, the op hung — a
/// deadlock finding, not a slow pass. Runs the op on its own `Task` so a hang doesn't block this
/// function (and thus the whole fuzz loop) forever.
private func withDeadlock<T: Sendable>(_ where_: String, _ body: @Sendable @escaping () async -> T) async -> T? {
    let work = Task { await body() }
    let watchdog = Task {
        try? await Task.sleep(nanoseconds: opDeadline)
        work.cancel()
    }
    let result = await work.value
    if work.isCancelled {
        FileHandle.standardError.write(Data("deadlock: \(where_) did not settle within 2s\n".utf8))
        exit(1)
    }
    watchdog.cancel()
    return result
}

/// Checks the accounting invariant available from `PoolStats`: every connection the pool thinks
/// it owns is idle or in use, nothing lost or double-counted. Mirrors go/fuzz_test.go's `check`.
private func checkInvariant(_ stats: PoolStats, maxSize: Int, held: Int, where_: String) -> String? {
    if stats.size < 0 || stats.idle < 0 || stats.inUse < 0 {
        return "\(where_): negative gauge \(stats)"
    }
    if stats.size > maxSize {
        return "\(where_): size=\(stats.size) exceeds maxSize=\(maxSize)"
    }
    if stats.idle + stats.inUse != stats.size {
        return "\(where_): idle(\(stats.idle)) + inUse(\(stats.inUse)) != size(\(stats.size))"
    }
    if stats.inUse != held {
        return "\(where_): inUse=\(stats.inUse) but harness holds \(held)"
    }
    return nil
}

/// Runs one seeded iteration: fresh pool, a random bounded op sequence, invariant checks after
/// every settled op and after drain. Returns an error message on the first invariant violation.
private func runSeed(_ seed: UInt64) async -> String? {
    var prng = SplitMix64(seed: seed)
    let maxSize = prng.nextInt(2) + 1  // 1..2, matching the task's "maxSize=2" model
    let opCount = prng.nextInt(32) + 1  // 1..32

    let clock = ManualClock(1000.0)
    var cfg = PoolConfig()
    cfg.maxSize = maxSize
    cfg.minSize = 0
    cfg.acquireTimeout = 0.2
    cfg.maintenanceInterval = nil
    cfg.retry = .noRetry()
    cfg.breaker = nil

    let options = PoolOptions<Conn>(clock: clock, rng: SystemRng(seed: seed))
    guard let pool = try? AsyncConnectionPool(factory: FuzzFactory(), config: cfg, options: options) else {
        return "seed \(seed): valid config rejected"
    }

    var held: [Conn] = []
    var failure: String?

    func check(_ where_: String) {
        guard failure == nil else { return }
        failure = checkInvariant(pool.stats(), maxSize: maxSize, held: held.count, where_: "seed \(seed) \(where_)")
    }

    for i in 0..<opCount where failure == nil {
        let op = prng.nextInt(5)
        let oldest = held.first
        let newest = held.last
        let acquired: Conn? = await withDeadlock("seed \(seed) op #\(i) (kind \(op))") {
            switch op {
            case 0:  // non-blocking acquire (zero timeout: a full pool must fail fast, not park —
                // the injected ManualClock is frozen between advance ops, so a positive timeout
                // would never elapse and the acquire would spin, mirroring go/fuzz_test.go's Of(0))
                return try? await pool.acquire(.of(0.0))
            case 1:  // release the oldest held connection
                if let c = oldest {
                    try? await pool.release(c)
                }
                return nil
            case 2:  // release-discard
                if let c = newest {
                    try? await pool.discard(c)
                }
                return nil
            case 3:  // advance the logical clock (idle/lifetime eviction)
                clock.advance(0.3)
                return nil
            default:  // cancel a mid-flight acquire
                let t = Task<Conn?, Never> {
                    try? await pool.acquire(.of(0.0))
                }
                t.cancel()
                return await t.value  // the pool may legally finish serving before noticing cancellation
            }
        } ?? nil

        switch op {
        case 0, 4:
            if let c = acquired { held.append(c) }
        case 1:
            if oldest != nil { held.removeFirst() }
        case 2:
            if newest != nil { held.removeLast() }
        default:
            break
        }
        check("after-op-\(i)")
    }

    // Drain whatever is still held; the pool must end with nothing in use.
    if failure == nil {
        for c in held {
            try? await pool.release(c)
        }
        held = []
        check("drained")
    }

    await pool.close(1.0)
    return failure
}

@main
struct AsyncPoolFuzz {
    static func main() async {
        let seconds = ProcessInfo.processInfo.environment["FUZZ_SECONDS"].flatMap(Double.init)
        // Each seed is cheap (<=32 ops on a 2-slot pool); default to a fixed iteration count so a
        // plain local run is fast, scaling up only when FUZZ_SECONDS asks for a longer search.
        let seedCount: UInt64 = seconds.map { UInt64(max(1.0, $0 * 200.0)) } ?? 200

        print("fuzzing AsyncConnectionPool over \(seedCount) seeds...")
        for seed in 0..<seedCount {
            if let failure = await runSeed(seed) {
                FileHandle.standardError.write(Data("invariant violated: \(failure)\n".utf8))
                exit(1)
            }
            if seed % 1000 == 0 && seed > 0 {
                print("  ...\(seed) seeds ok")
            }
        }
        print("ok: \(seedCount) seeds, no invariant violation")
    }
}
