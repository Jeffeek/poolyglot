/// The async seam users implement to pool anything.
///
/// Unlike the sibling languages with explicit cancellation tokens, Swift async cancellation is
/// cooperative via `Task`. The pool enforces `createTimeout` by racing `create` against a timer,
/// and shields disposal by running `close` to completion.
///
/// `create` must return a **distinct** object each call (tracked by reference identity).
public protocol AsyncConnectionFactory<Connection>: Sendable {
    /// The pooled connection type (tracked by reference identity).
    associatedtype Connection: AnyObject

    /// Opens a new connection.
    func create() async throws -> Connection

    /// A cheap liveness check. Defaults to `true`.
    func validate(_ conn: Connection) async -> Bool

    /// Scrubs session state on release. Defaults to a no-op.
    func reset(_ conn: Connection) async throws

    /// Disposes of a connection. Defaults to a no-op.
    func close(_ conn: Connection) async throws

    /// Whether `err` proves the connection is broken. Defaults to `false`.
    func isFatalError(_ err: any Error) -> Bool
}

extension AsyncConnectionFactory {
    public func validate(_ conn: Connection) async -> Bool { true }
    public func reset(_ conn: Connection) async throws {}
    public func close(_ conn: Connection) async throws {}
    public func isFatalError(_ err: any Error) -> Bool { false }
}

/// An ``AsyncConnectionFactory`` built from async closures. Unset hooks fall back to the protocol
/// defaults.
public final class AsyncFnFactory<Connection: AnyObject>: AsyncConnectionFactory, @unchecked Sendable {
    private let createFn: @Sendable () async throws -> Connection
    private let validateFn: (@Sendable (Connection) async -> Bool)?
    private let resetFn: (@Sendable (Connection) async throws -> Void)?
    private let closeFn: (@Sendable (Connection) async throws -> Void)?
    private let isFatalFn: (@Sendable (any Error) -> Bool)?

    private init(
        create: @escaping @Sendable () async throws -> Connection,
        validate: (@Sendable (Connection) async -> Bool)?,
        reset: (@Sendable (Connection) async throws -> Void)?,
        close: (@Sendable (Connection) async throws -> Void)?,
        isFatal: (@Sendable (any Error) -> Bool)?
    ) {
        self.createFn = create
        self.validateFn = validate
        self.resetFn = reset
        self.closeFn = close
        self.isFatalFn = isFatal
    }

    /// Builds a factory from a `create` closure.
    public convenience init(_ create: @escaping @Sendable () async throws -> Connection) {
        self.init(create: create, validate: nil, reset: nil, close: nil, isFatal: nil)
    }

    /// Returns a copy with the liveness check set.
    public func withValidate(_ f: @escaping @Sendable (Connection) async -> Bool) -> AsyncFnFactory {
        AsyncFnFactory(create: createFn, validate: f, reset: resetFn, close: closeFn, isFatal: isFatalFn)
    }

    /// Returns a copy with the release-time reset set.
    public func withReset(_ f: @escaping @Sendable (Connection) async throws -> Void) -> AsyncFnFactory {
        AsyncFnFactory(create: createFn, validate: validateFn, reset: f, close: closeFn, isFatal: isFatalFn)
    }

    /// Returns a copy with the disposal hook set.
    public func withClose(_ f: @escaping @Sendable (Connection) async throws -> Void) -> AsyncFnFactory {
        AsyncFnFactory(create: createFn, validate: validateFn, reset: resetFn, close: f, isFatal: isFatalFn)
    }

    /// Returns a copy with the fatal-error classifier set.
    public func withIsFatalError(_ f: @escaping @Sendable (any Error) -> Bool) -> AsyncFnFactory {
        AsyncFnFactory(create: createFn, validate: validateFn, reset: resetFn, close: closeFn, isFatal: f)
    }

    public func create() async throws -> Connection { try await createFn() }
    public func validate(_ conn: Connection) async -> Bool {
        if let f = validateFn { return await f(conn) }
        return true
    }
    public func reset(_ conn: Connection) async throws { try await resetFn?(conn) }
    public func close(_ conn: Connection) async throws { try await closeFn?(conn) }
    public func isFatalError(_ err: any Error) -> Bool { isFatalFn?(err) ?? false }
}
