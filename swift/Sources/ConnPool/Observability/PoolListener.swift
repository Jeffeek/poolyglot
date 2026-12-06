/// Observability hooks for metrics, tracing, logging. Implement the ones you care about; all have
/// default no-op implementations. Hooks run synchronously on the calling thread, outside the
/// pool's lock, so keep them fast.
///
/// Unlike the sibling languages (which catch listener exceptions), Swift has no recoverable traps;
/// listener methods are therefore non-throwing — a hook that must not fail the pool should simply
/// not crash.
public protocol PoolListener<Connection>: AnyObject, Sendable {
    /// The pooled connection type.
    associatedtype Connection: AnyObject

    /// A new connection was created and registered.
    func onConnectionCreated(_ conn: PooledConnection<Connection>, duration: Double)
    /// A connection was closed, with the reason it left the pool.
    func onConnectionClosed(_ conn: PooledConnection<Connection>, reason: CloseReason)
    /// A `create` attempt failed (fires per attempt inside the retry loop).
    func onCreateFailed(_ error: any Error)
    /// A connection was acquired, with how long the caller waited.
    func onAcquired(_ conn: PooledConnection<Connection>, waitTime: Double)
    /// A connection was released, with how long it was held.
    func onReleased(_ conn: PooledConnection<Connection>, holdTime: Double)
    /// An acquire timed out, with how long the caller waited.
    func onAcquireTimeout(_ waited: Double)
    /// A borrowed connection was flagged as possibly leaked (held too long).
    func onConnectionLeak(_ conn: PooledConnection<Connection>, heldFor: Double)
    /// The circuit breaker changed state.
    func onBreakerStateChange(_ old: BreakerState, _ new: BreakerState)
}

extension PoolListener {
    public func onConnectionCreated(_ conn: PooledConnection<Connection>, duration: Double) {}
    public func onConnectionClosed(_ conn: PooledConnection<Connection>, reason: CloseReason) {}
    public func onCreateFailed(_ error: any Error) {}
    public func onAcquired(_ conn: PooledConnection<Connection>, waitTime: Double) {}
    public func onReleased(_ conn: PooledConnection<Connection>, holdTime: Double) {}
    public func onAcquireTimeout(_ waited: Double) {}
    public func onConnectionLeak(_ conn: PooledConnection<Connection>, heldFor: Double) {}
    public func onBreakerStateChange(_ old: BreakerState, _ new: BreakerState) {}
}

/// An internal group of listeners with a single dispatch entry point.
final class Listeners<Connection: AnyObject>: @unchecked Sendable {
    private let listeners: [any PoolListener<Connection>]

    init(_ listeners: [any PoolListener<Connection>]) {
        self.listeners = listeners
    }

    /// Calls `f` for every listener.
    func each(_ f: (any PoolListener<Connection>) -> Void) {
        for listener in listeners {
            f(listener)
        }
    }

    /// Dispatches a breaker state change to every listener.
    func breakerChange(_ old: BreakerState, _ new: BreakerState) {
        each { $0.onBreakerStateChange(old, new) }
    }
}
