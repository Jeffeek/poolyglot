import Foundation

/// Caps how many recent acquire-wait / create-latency samples are kept. avg and all percentiles
/// are computed over this same window, so they always describe the same bounded population.
private let acquireWaitWindow = 1024

/// A value in the ``PoolStats/toDictionary()`` wire representation.
public enum StatValue: Sendable, Equatable {
    /// A string value.
    case str(String)
    /// An integer value.
    case int(Int64)
    /// A floating-point value.
    case float(Double)
    /// A map of close-reason → count.
    case map([String: Int64])
    /// A null value (used for an absent breaker state).
    case null
}

/// Linear-interpolated percentile of an already-sorted array. `q` in `[0, 1]`. Empty → `0.0`.
private func percentile(_ sorted: [Double], _ q: Double) -> Double {
    if sorted.isEmpty { return 0.0 }
    let k = Double(sorted.count - 1) * q
    let lo = Int(k)
    let hi = min(lo + 1, sorted.count - 1)
    return sorted[lo] + (sorted[hi] - sorted[lo]) * (k - Double(lo))
}

private func average(_ values: [Double]) -> Double {
    if values.isEmpty { return 0.0 }
    return values.reduce(0, +) / Double(values.count)
}

/// An immutable snapshot of pool metrics. The keys of ``toDictionary()`` are snake_case wire
/// strings identical across every poolyglot language.
public struct PoolStats: Sendable, Equatable {
    /// Pool name.
    public let name: String
    /// Configured hard cap.
    public let maxSize: Int
    /// idle + in use + being created.
    public let size: Int
    /// Available for checkout right now.
    public let idle: Int
    /// Checked out, or briefly reserved by a background idle check.
    public let inUse: Int
    /// Callers currently blocked in `acquire()`.
    public let waiting: Int

    /// Total connections created.
    public let created: UInt64
    /// Total create failures.
    public let createFailures: UInt64
    /// Total acquires.
    public let acquired: UInt64
    /// Total releases.
    public let released: UInt64
    /// Total acquire timeouts.
    public let timeouts: UInt64
    /// Total connections closed.
    public let closed: UInt64
    /// Borrowed connections flagged as possibly leaked.
    public let leaks: UInt64
    /// Close counts by reason wire string.
    public let closedByReason: [String: Int64]

    /// Average acquire-wait seconds over the window.
    public let avgAcquireWait: Double
    /// p50 acquire-wait.
    public let p50AcquireWait: Double
    /// p95 acquire-wait.
    public let p95AcquireWait: Double
    /// p99 acquire-wait.
    public let p99AcquireWait: Double

    /// Average create-latency seconds over the window.
    public let avgCreateLatency: Double
    /// p50 create-latency.
    public let p50CreateLatency: Double
    /// p95 create-latency.
    public let p95CreateLatency: Double
    /// p99 create-latency.
    public let p99CreateLatency: Double

    /// Current breaker state wire string, if a breaker is enabled.
    public let breakerState: String?

    /// The snake_case wire representation, identical across every poolyglot language.
    public func toDictionary() -> [String: StatValue] {
        [
            "name": .str(name),
            "max_size": .int(Int64(maxSize)),
            "size": .int(Int64(size)),
            "idle": .int(Int64(idle)),
            "in_use": .int(Int64(inUse)),
            "waiting": .int(Int64(waiting)),
            "created": .int(Int64(created)),
            "create_failures": .int(Int64(createFailures)),
            "acquired": .int(Int64(acquired)),
            "released": .int(Int64(released)),
            "timeouts": .int(Int64(timeouts)),
            "closed": .int(Int64(closed)),
            "leaks": .int(Int64(leaks)),
            "closed_by_reason": .map(closedByReason),
            "avg_acquire_wait": .float(avgAcquireWait),
            "p50_acquire_wait": .float(p50AcquireWait),
            "p95_acquire_wait": .float(p95AcquireWait),
            "p99_acquire_wait": .float(p99AcquireWait),
            "avg_create_latency": .float(avgCreateLatency),
            "p50_create_latency": .float(p50CreateLatency),
            "p95_create_latency": .float(p95CreateLatency),
            "p99_create_latency": .float(p99CreateLatency),
            "breaker_state": breakerState.map { StatValue.str($0) } ?? .null,
        ]
    }
}

/// The point-in-time gauges a collector doesn't itself track.
struct StatsGauges {
    var name: String
    var maxSize: Int
    var size: Int
    var idle: Int
    var inUse: Int
    var waiting: Int
    var breakerState: String?
}

/// A ``PoolListener`` that counts events and keeps bounded windows of acquire-wait and
/// create-latency samples for percentile reporting.
final class StatsCollector<Connection: AnyObject>: PoolListener, @unchecked Sendable {
    private let lock = NSLock()
    private var created: UInt64 = 0
    private var createFailures: UInt64 = 0
    private var acquired: UInt64 = 0
    private var released: UInt64 = 0
    private var timeouts: UInt64 = 0
    private var closedCount: UInt64 = 0
    private var leaks: UInt64 = 0
    private var byReason: [String: Int64] = [:]
    private var waits: [Double] = []
    private var creates: [Double] = []

    private func pushWindow(_ window: inout [Double], _ value: Double) {
        window.append(value)
        if window.count > acquireWaitWindow {
            window.removeFirst(window.count - acquireWaitWindow)
        }
    }

    func snapshot(_ g: StatsGauges) -> PoolStats {
        lock.lock()
        let w = waits.sorted()
        let c = creates.sorted()
        let stats = PoolStats(
            name: g.name,
            maxSize: g.maxSize,
            size: g.size,
            idle: g.idle,
            inUse: g.inUse,
            waiting: g.waiting,
            created: created,
            createFailures: createFailures,
            acquired: acquired,
            released: released,
            timeouts: timeouts,
            closed: closedCount,
            leaks: leaks,
            closedByReason: byReason,
            avgAcquireWait: average(w),
            p50AcquireWait: percentile(w, 0.50),
            p95AcquireWait: percentile(w, 0.95),
            p99AcquireWait: percentile(w, 0.99),
            avgCreateLatency: average(c),
            p50CreateLatency: percentile(c, 0.50),
            p95CreateLatency: percentile(c, 0.95),
            p99CreateLatency: percentile(c, 0.99),
            breakerState: g.breakerState
        )
        lock.unlock()
        return stats
    }

    func onConnectionCreated(_ conn: PooledConnection<Connection>, duration: Double) {
        lock.lock()
        created += 1
        pushWindow(&creates, duration)
        lock.unlock()
    }

    func onConnectionClosed(_ conn: PooledConnection<Connection>, reason: CloseReason) {
        lock.lock()
        closedCount += 1
        byReason[reason.value, default: 0] += 1
        lock.unlock()
    }

    func onCreateFailed(_ error: any Error) {
        lock.lock()
        createFailures += 1
        lock.unlock()
    }

    func onAcquired(_ conn: PooledConnection<Connection>, waitTime: Double) {
        lock.lock()
        acquired += 1
        pushWindow(&waits, waitTime)
        lock.unlock()
    }

    func onReleased(_ conn: PooledConnection<Connection>, holdTime: Double) {
        lock.lock()
        released += 1
        lock.unlock()
    }

    func onAcquireTimeout(_ waited: Double) {
        lock.lock()
        timeouts += 1
        lock.unlock()
    }

    func onConnectionLeak(_ conn: PooledConnection<Connection>, heldFor: Double) {
        lock.lock()
        leaks += 1
        lock.unlock()
    }
}
