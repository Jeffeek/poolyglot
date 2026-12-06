import Foundation

/// The error type a ``ConnectionFactory``/``AsyncConnectionFactory`` throws from
/// `create`/`reset`/`close`. Any Swift `Error` works; this alias mirrors the sibling languages'
/// `FactoryError` name.
public typealias FactoryError = any Error

/// Every error the pool raises. Mirrors the `PoolError` base type of the other languages; each
/// case corresponds to a sibling error class. The taxonomy — config, closed, timeout, exhausted,
/// connection-create, circuit-open, invalid-release — is identical across poolyglot.
public enum PoolError: Error, CustomStringConvertible {
    /// Invalid pool / breaker / retry configuration (`PoolConfigError`).
    case config(String)
    /// The pool has been closed; no more connections can be acquired (`PoolClosedError`).
    case closed(String)
    /// No connection became available before the acquire deadline (`PoolTimeoutError`).
    case timeout(String)
    /// The pool is full and the waiter queue is at `maxWaiters` (`PoolExhaustedError`).
    case exhausted(String)
    /// The factory failed to create a connection after all retries (`ConnectionCreateError`).
    /// The original error is available via ``sourceError``.
    case connectionCreate(message: String, source: (any Error)?)
    /// The circuit breaker is rejecting calls to protect a failing backend (`CircuitOpenError`).
    /// `retryAfter` is the approximate seconds until it probes again.
    case circuitOpen(retryAfter: Double)
    /// An object that is not checked out from this pool was released — a double release?
    /// (`InvalidReleaseError`).
    case invalidRelease(String)

    /// The underlying factory error for a ``connectionCreate`` case, if present.
    public var sourceError: (any Error)? {
        if case let .connectionCreate(_, source) = self { return source }
        return nil
    }

    public var description: String {
        switch self {
        case let .config(m), let .closed(m), let .timeout(m), let .exhausted(m),
            let .invalidRelease(m):
            return m
        case let .connectionCreate(message, _):
            return message
        case let .circuitOpen(retryAfter):
            return "circuit breaker is open; retry in ~\(String(format: "%.1f", retryAfter))s"
        }
    }
}
