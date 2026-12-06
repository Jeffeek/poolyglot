import Foundation

/// Hands out one ``ConnectionPool`` per key (per host, tenant, database…), built on first use.
///
/// It is **lazy**: a pool is created on first access and is NOT opened, so it does no background
/// maintenance unless you open it yourself.
public final class PoolRegistry<K: Hashable & CustomStringConvertible, T: AnyObject>: @unchecked Sendable {
    private let factoryFor: @Sendable (K) -> any ConnectionFactory<T>
    private let config: PoolConfig
    private let clock: (any Clock)?
    private let listeners: [any PoolListener<T>]

    private let lock = NSLock()
    private var pools: [K: ConnectionPool<T>] = [:]
    private var closed = false

    /// Builds a registry. `factoryFor` makes the factory for a given key; `config` is shared by
    /// every pool.
    public init(
        factoryFor: @escaping @Sendable (K) -> any ConnectionFactory<T>,
        config: PoolConfig,
        clock: (any Clock)? = nil,
        listeners: [any PoolListener<T>] = []
    ) {
        self.factoryFor = factoryFor
        self.config = config
        self.clock = clock
        self.listeners = listeners
    }

    /// Returns the pool for `key`, creating it on first use. The returned pool is a shared handle
    /// to the registry-owned pool.
    public func pool(_ key: K) throws -> ConnectionPool<T> {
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
        let pool = try ConnectionPool(factory: factoryFor(key), config: config, options: options)
        pools[key] = pool
        return pool
    }

    /// Borrows a connection from the pool for `key` for the duration of `body`.
    public func withConnection<R>(_ key: K, _ timeout: Timeout = .unset, _ body: (T) throws -> R) throws -> R {
        try pool(key).withConnection(timeout, body)
    }

    /// Closes every pool and rejects further use.
    public func close() {
        lock.lock()
        closed = true
        let all = pools
        pools = [:]
        lock.unlock()
        for (_, pool) in all {
            pool.close()
        }
    }
}
