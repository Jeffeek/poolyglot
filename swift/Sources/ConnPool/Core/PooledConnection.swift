import Foundation

/// Why a connection left the pool. The raw values are **wire values** kept identical across every
/// poolyglot language — do not localize them. ``value`` is the sibling languages' `as_str()`.
public enum CloseReason: String, Sendable, Hashable {
    /// `maxLifetime` reached (rotation).
    case expired
    /// `maxUses` reached (rotation).
    case maxUses = "max_uses"
    /// Sat idle longer than `maxIdleTime`.
    case idle
    /// Failed validation.
    case unhealthy
    /// The caller's work raised and the connection is suspect.
    case error
    /// `reset()` failed on release.
    case resetFailed = "reset_failed"
    /// The caller asked for it to be discarded.
    case discarded
    /// The pool was closed.
    case poolClosed = "pool_closed"

    /// The snake_case wire string for this reason.
    public var value: String { rawValue }
}

/// A process-wide monotonic id source for pooled connections.
private final class ConnIds: @unchecked Sendable {
    static let shared = ConnIds()
    private let lock = NSLock()
    private var next: UInt64 = 0
    func nextId() -> UInt64 {
        lock.lock()
        defer { lock.unlock() }
        next += 1
        return next
    }
}

/// A raw connection plus pool bookkeeping. Instances are tracked by the pool; listeners receive a
/// `PooledConnection<T>`. The raw connection is reachable via ``raw``.
///
/// `T` is pooled by **reference identity** (`AnyObject`) — the Swift analog of the Go port's
/// `comparable` / Rust's `Clone + Eq + Hash` constraint.
public final class PooledConnection<T: AnyObject> {
    let rawValue: T
    let createdAtValue: Double
    var expiresAt: Double?
    var lastReturnedAt: Double?
    var checkedOutAt: Double?
    var useCountValue: UInt64
    var leakReported: Bool
    let idValue: UInt64

    /// Builds a wrapper; `lastReturnedAt` defaults to `createdAt`.
    init(raw: T, createdAt: Double, expiresAt: Double?) {
        self.rawValue = raw
        self.createdAtValue = createdAt
        self.expiresAt = expiresAt
        self.lastReturnedAt = createdAt
        self.checkedOutAt = nil
        self.useCountValue = 0
        self.leakReported = false
        self.idValue = ConnIds.shared.nextId()
    }

    /// The wrapped connection.
    public var raw: T { rawValue }

    /// This connection's unique id (monotonic across the process).
    public var id: UInt64 { idValue }

    /// How many times this connection has been checked out.
    public var useCount: UInt64 { useCountValue }

    /// When the connection was created (clock seconds).
    public var createdAt: Double { createdAtValue }

    /// Age in seconds at `now`.
    public func age(_ now: Double) -> Double {
        now - createdAtValue
    }

    /// Seconds spent idle since last returned (or created), at `now`.
    public func idleTime(_ now: Double) -> Double {
        now - (lastReturnedAt ?? createdAtValue)
    }

    /// Seconds held since checkout at `now`, or `0.0` if not checked out.
    public func holdTime(_ now: Double) -> Double {
        guard let t = checkedOutAt else { return 0.0 }
        return now - t
    }

    func markCheckedOut(_ now: Double) {
        checkedOutAt = now
        useCountValue += 1
        leakReported = false
    }

    func markReturned(_ now: Double) {
        checkedOutAt = nil
        lastReturnedAt = now
    }

    var describe: String {
        "<PooledConnection #\(idValue) uses=\(useCountValue)>"
    }
}
