/// The ONE seam between the pool and the outside world (blocking).
///
/// Implement this to pool anything (DB driver, HTTP client, SSH session, socket…) — or build one
/// from closures via ``FnFactory``.
///
/// `create` must return a **distinct** object each call; the pool tracks borrow state by
/// reference identity and rejects a factory that returns an object it already manages.
public protocol ConnectionFactory<Connection>: Sendable {
    /// The pooled connection type (tracked by reference identity).
    associatedtype Connection: AnyObject

    /// Opens a new connection. Should enforce its own connect timeout.
    func create() throws -> Connection

    /// A cheap liveness check (e.g. `SELECT 1`). `false` = dead. Defaults to `true`.
    func validate(_ conn: Connection) -> Bool

    /// Called on release to scrub session state (e.g. rollback). Defaults to a no-op.
    func reset(_ conn: Connection) throws

    /// Disposes of a connection. Defaults to a no-op.
    func close(_ conn: Connection) throws

    /// Whether `err` (raised by user code using the connection) proves the connection is broken,
    /// so it is discarded without further checks. Defaults to `false`.
    func isFatalError(_ err: any Error) -> Bool
}

extension ConnectionFactory {
    public func validate(_ conn: Connection) -> Bool { true }
    public func reset(_ conn: Connection) throws {}
    public func close(_ conn: Connection) throws {}
    public func isFatalError(_ err: any Error) -> Bool { false }
}

/// A ``ConnectionFactory`` built from plain closures. Unset hooks fall back to the protocol
/// defaults.
public final class FnFactory<Connection: AnyObject>: ConnectionFactory, @unchecked Sendable {
    private let createFn: @Sendable () throws -> Connection
    private let validateFn: (@Sendable (Connection) -> Bool)?
    private let resetFn: (@Sendable (Connection) throws -> Void)?
    private let closeFn: (@Sendable (Connection) throws -> Void)?
    private let isFatalFn: (@Sendable (any Error) -> Bool)?

    private init(
        create: @escaping @Sendable () throws -> Connection,
        validate: (@Sendable (Connection) -> Bool)?,
        reset: (@Sendable (Connection) throws -> Void)?,
        close: (@Sendable (Connection) throws -> Void)?,
        isFatal: (@Sendable (any Error) -> Bool)?
    ) {
        self.createFn = create
        self.validateFn = validate
        self.resetFn = reset
        self.closeFn = close
        self.isFatalFn = isFatal
    }

    /// Builds a factory from a `create` closure.
    public convenience init(_ create: @escaping @Sendable () throws -> Connection) {
        self.init(create: create, validate: nil, reset: nil, close: nil, isFatal: nil)
    }

    /// Returns a copy with the liveness check set.
    public func withValidate(_ f: @escaping @Sendable (Connection) -> Bool) -> FnFactory {
        FnFactory(create: createFn, validate: f, reset: resetFn, close: closeFn, isFatal: isFatalFn)
    }

    /// Returns a copy with the release-time reset set.
    public func withReset(_ f: @escaping @Sendable (Connection) throws -> Void) -> FnFactory {
        FnFactory(create: createFn, validate: validateFn, reset: f, close: closeFn, isFatal: isFatalFn)
    }

    /// Returns a copy with the disposal hook set.
    public func withClose(_ f: @escaping @Sendable (Connection) throws -> Void) -> FnFactory {
        FnFactory(create: createFn, validate: validateFn, reset: resetFn, close: f, isFatal: isFatalFn)
    }

    /// Returns a copy with the fatal-error classifier set.
    public func withIsFatalError(_ f: @escaping @Sendable (any Error) -> Bool) -> FnFactory {
        FnFactory(create: createFn, validate: validateFn, reset: resetFn, close: closeFn, isFatal: f)
    }

    public func create() throws -> Connection { try createFn() }
    public func validate(_ conn: Connection) -> Bool { validateFn?(conn) ?? true }
    public func reset(_ conn: Connection) throws { try resetFn?(conn) }
    public func close(_ conn: Connection) throws { try closeFn?(conn) }
    public func isFatalError(_ err: any Error) -> Bool { isFatalFn?(err) ?? false }
}
