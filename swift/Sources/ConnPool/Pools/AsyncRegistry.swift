import Foundation

/// Hands out one ``AsyncConnectionPool`` per key, built on first use. Lazy: pools are not opened
/// automatically.
public final class AsyncPoolRegistry<
    K: Hashable & CustomStringConvertible, F: AsyncConnectionFactory
>: @unchecked Sendable {
    /// The pooled connection type.
    public typealias T = F.Connection

    private let factoryFor: @Sendable (K) -> F
    private let config: PoolConfig
    private let clock: (any Clock)?
    private let listeners: [any PoolListener<T>]

    private let lock = PlainLock()
    private var pools: [K: AsyncConnectionPool<F>] = [:]
    private var closed = false

    /// Builds a registry. `factoryFor` makes the factory for a given key; `config` is shared.
    public init(
        factoryFor: @escaping @Sendable (K) -> F,
        config: PoolConfig,
        clock: (any Clock)? = nil,
        listeners: [any PoolListener<T>] = []
    ) {
        self.factoryFor = factoryFor
        self.config = config
        self.clock = clock
        self.listeners = listeners
    }

    /// Returns the pool for `key`, creating it on first use.
    public func pool(_ key: K) throws -> AsyncConnectionPool<F> {
        lock.lock()
        defer { lock.unlock() }
        if closed {
            throw PoolError.closed("registry is closed")
        }
        if let pool = pools[key] {
            return pool
        }
        let options = PoolOptions<T>(
            name: key.description, clock: clock, rng: nil, listeners: listeners)
        let pool = try AsyncConnectionPool(factory: factoryFor(key), config: config, options: options)
        pools[key] = pool
        return pool
    }

    /// Borrows a connection from the pool for `key` for the duration of `body`.
    public func withConnection<R>(_ key: K, _ timeout: Timeout = .unset, _ body: (T) async throws -> R) async throws -> R {
        let pool = try pool(key)
        let conn = try await pool.acquire(timeout)
        let out: R
        do {
            out = try await body(conn)
        } catch {
            try? await pool.release(conn)
            throw error
        }
        try await pool.release(conn)
        return out
    }

    /// Closes every pool and rejects further use.
    public func close() async {
        lock.lock()
        closed = true
        let all = pools
        pools = [:]
        lock.unlock()
        for (_, pool) in all {
            await pool.close()
        }
    }
}
