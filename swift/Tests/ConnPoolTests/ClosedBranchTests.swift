import Foundation
import Testing

@testable import ConnPool

/// A factory that can close its own pool from inside `create()` or `validate()`, to exercise the
/// pool's "closed mid-create" / "closed mid-validation" branches.
final class SelfClosingSyncFactory: ConnectionFactory, @unchecked Sendable {
    typealias Connection = Conn
    private let lock = NSLock()
    private var pool: ConnectionPool<Conn>?
    private let createOk: Bool
    private let closeOnValidate: Bool
    private var nextId: UInt64 = 0

    init(createOk: Bool, closeOnValidate: Bool) {
        self.createOk = createOk
        self.closeOnValidate = closeOnValidate
    }

    func attach(_ p: ConnectionPool<Conn>) { lock.lock(); pool = p; lock.unlock() }
    private func currentPool() -> ConnectionPool<Conn>? { lock.lock(); defer { lock.unlock() }; return pool }

    func create() throws -> Conn {
        if !closeOnValidate {
            currentPool()?.close()
        }
        if createOk {
            lock.lock(); nextId += 1; let id = nextId; lock.unlock()
            return Conn(id)
        }
        throw SampleError(message: "boom")
    }

    func validate(_ conn: Conn) -> Bool {
        if closeOnValidate {
            currentPool()?.close()
        }
        return true
    }
}

@Suite struct SyncClosedBranchTests {
    private func cfg(minSize: Int = 0, retry: RetryPolicy = .noRetry(), validateIdle: Bool = false) -> PoolConfig {
        var c = PoolConfig(minSize: minSize)
        c.retry = retry
        c.maintenanceInterval = nil
        c.breaker = nil
        if validateIdle {
            c.validateIdle = true
            c.validateAfterIdle = nil
            c.maxLifetime = nil
            c.maxIdleTime = nil
        }
        return c
    }

    @Test func poolClosedDuringCreateRegistersAsClosed() throws {
        let fac = SelfClosingSyncFactory(createOk: true, closeOnValidate: false)
        let pool = try ConnectionPool(factory: fac, config: cfg(minSize: 0, retry: .noRetry()))
        fac.attach(pool)
        #expect(isClosed(captureError { try pool.acquire() }))
    }

    @Test func poolClosedMidRetryLoop() throws {
        let fac = SelfClosingSyncFactory(createOk: false, closeOnValidate: false)
        let pool = try ConnectionPool(
            factory: fac, config: cfg(retry: RetryPolicy(maxAttempts: 3, baseDelay: 0.0)))
        fac.attach(pool)
        #expect(isClosed(captureError { try pool.acquire() }))
    }

    @Test func fillToMinParkFailsWhenClosedMidCreate() throws {
        let fac = SelfClosingSyncFactory(createOk: true, closeOnValidate: false)
        let pool = try ConnectionPool(factory: fac, config: cfg(minSize: 1))
        fac.attach(pool)
        try pool.open()  // warm-up creates one, pool closes, park fails -> destroyed
        #expect(pool.isClosed)
    }

    @Test func healthCheckClosedMidValidationUsesPoolClosed() throws {
        let fac = SelfClosingSyncFactory(createOk: true, closeOnValidate: true)
        let pool = try ConnectionPool(factory: fac, config: cfg(validateIdle: true))
        fac.attach(pool)
        let a = try pool.acquire()
        try pool.release(a)  // one idle conn
        pool.runMaintenance()  // validate closes pool, reports healthy -> PoolClosed evict
        #expect(pool.isClosed)
    }
}

/// Async twin of ``SelfClosingSyncFactory``.
final class SelfClosingAsyncFactory: AsyncConnectionFactory, @unchecked Sendable {
    typealias Connection = Conn
    private let lock = NSLock()
    private var pool: AsyncConnectionPool<SelfClosingAsyncFactory>?
    private let createOk: Bool
    private let closeOnValidate: Bool
    private var nextId: UInt64 = 0

    init(createOk: Bool, closeOnValidate: Bool) {
        self.createOk = createOk
        self.closeOnValidate = closeOnValidate
    }

    func attach(_ p: AsyncConnectionPool<SelfClosingAsyncFactory>) { lock.lock(); pool = p; lock.unlock() }
    private func currentPool() -> AsyncConnectionPool<SelfClosingAsyncFactory>? {
        lock.lock(); defer { lock.unlock() }; return pool
    }

    func create() async throws -> Conn {
        if !closeOnValidate {
            await currentPool()?.close()
        }
        if createOk {
            return Conn(bump())
        }
        throw SampleError(message: "boom")
    }

    private func bump() -> UInt64 {
        lock.lock(); nextId += 1; let id = nextId; lock.unlock()
        return id
    }

    func validate(_ conn: Conn) async -> Bool {
        if closeOnValidate {
            await currentPool()?.close()
        }
        return true
    }
}

@Suite struct AsyncClosedBranchTests {
    private func cfg(minSize: Int = 0, retry: RetryPolicy = .noRetry(), validateIdle: Bool = false) -> PoolConfig {
        var c = PoolConfig(minSize: minSize)
        c.retry = retry
        c.maintenanceInterval = nil
        c.breaker = nil
        if validateIdle {
            c.validateIdle = true
            c.validateAfterIdle = nil
            c.maxLifetime = nil
            c.maxIdleTime = nil
        }
        return c
    }

    @Test func poolClosedDuringCreateRegistersAsClosed() async throws {
        let fac = SelfClosingAsyncFactory(createOk: true, closeOnValidate: false)
        let pool = try AsyncConnectionPool(factory: fac, config: cfg())
        fac.attach(pool)
        #expect(isClosed(await captureError { try await pool.acquire() }))
    }

    @Test func poolClosedMidRetryLoop() async throws {
        let fac = SelfClosingAsyncFactory(createOk: false, closeOnValidate: false)
        let pool = try AsyncConnectionPool(
            factory: fac, config: cfg(retry: RetryPolicy(maxAttempts: 2, baseDelay: 0.0)))
        fac.attach(pool)
        #expect(isClosed(await captureError { try await pool.acquire() }))
    }

    @Test func fillToMinParkFailsWhenClosedMidCreate() async throws {
        let fac = SelfClosingAsyncFactory(createOk: true, closeOnValidate: false)
        let pool = try AsyncConnectionPool(factory: fac, config: cfg(minSize: 1))
        fac.attach(pool)
        try await pool.open()
        #expect(pool.isClosed)
    }

    @Test func healthCheckClosedMidValidation() async throws {
        let fac = SelfClosingAsyncFactory(createOk: true, closeOnValidate: true)
        let pool = try AsyncConnectionPool(factory: fac, config: cfg(validateIdle: true))
        fac.attach(pool)
        let a = try await pool.acquire()
        try await pool.release(a)
        await pool.runMaintenance()
        #expect(pool.isClosed)
    }

    @Test func maintenanceTaskStopsWhenPoolDropped() async throws {
        let h = AsyncHarness.withSystemClock()
        var c = PoolConfig()
        c.maintenanceInterval = 0.01
        c.breaker = nil
        var p: AsyncConnectionPool<AsyncTestFactory>? = h.pool(c)
        try await p!.open()
        p = nil  // drop; the task's next weak self is nil -> exits
        try await Task.sleep(nanoseconds: 50_000_000)
    }
}
