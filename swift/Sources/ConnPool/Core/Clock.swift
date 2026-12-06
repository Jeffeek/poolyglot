import Foundation

/// A monotonic time source so every time-dependent rule is deterministic in tests. Time is
/// measured in `Double` seconds (like every sibling implementation).
///
/// The pool uses the injected clock for *logical* time (connection age, idle time, breaker
/// recovery, retry backoff); real-time blocking in the async pool is driven by the runtime, not
/// the clock (exactly as Python's `asyncio.timeout` ignores the injected clock).
public protocol Clock: Sendable {
    /// Monotonically increasing time, in seconds.
    func monotonic() -> Double

    /// Blocks for the given number of seconds (no-op for `seconds <= 0`).
    func sleep(_ seconds: Double)

    /// Async sleep for the given number of seconds. For ``SystemClock`` this awaits a real timer;
    /// for ``ManualClock`` it advances logical time and returns immediately.
    func sleepAsync(_ seconds: Double) async
}

/// Real wall-clock time (the default). Anchored at construction so `monotonic` starts near 0.
public final class SystemClock: Clock {
    private let start: TimeInterval

    /// Returns a clock anchored at the current instant.
    public init() {
        self.start = SystemClock.now()
    }

    private static func now() -> TimeInterval {
        // Monotonic, unaffected by wall-clock adjustments.
        ProcessInfo.processInfo.systemUptime
    }

    public func monotonic() -> Double {
        SystemClock.now() - start
    }

    public func sleep(_ seconds: Double) {
        if seconds > 0.0 {
            Thread.sleep(forTimeInterval: seconds)
        }
    }

    public func sleepAsync(_ seconds: Double) async {
        if seconds > 0.0 {
            try? await Task.sleep(nanoseconds: UInt64(seconds * 1_000_000_000))
        }
    }
}

/// A fake clock for tests: time moves only when you tell it to; sleeping just advances it. Use
/// `1000.0` as the start to match the other languages' default.
public final class ManualClock: Clock, @unchecked Sendable {
    private let lock = NSLock()
    private var current: Double

    /// Returns a manual clock starting at `start` seconds.
    public init(_ start: Double) {
        self.current = start
    }

    /// Moves the clock forward by `seconds`.
    public func advance(_ seconds: Double) {
        lock.lock()
        current += seconds
        lock.unlock()
    }

    public func monotonic() -> Double {
        lock.lock()
        defer { lock.unlock() }
        return current
    }

    public func sleep(_ seconds: Double) {
        advance(seconds)
    }

    public func sleepAsync(_ seconds: Double) async {
        // Advance logical time and yield like asyncio.sleep(0): a cancellation point without real
        // waiting.
        advance(seconds)
        await Task.yield()
    }
}
