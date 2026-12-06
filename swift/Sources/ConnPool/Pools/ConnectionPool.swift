import Foundation

/// A thread-safe, blocking connection pool.
///
/// A single condition variable guards a tiny amount of state (an idle array, a checked-out map, a
/// slot counter). All I/O — create, validate, reset, close — happens outside that lock, so a slow
/// backend never blocks unrelated callers. A slot is reserved under the lock before creating,
/// which makes `maxSize` a hard cap. The retirement rules live in ``Lifecycle``.
///
/// `T` is pooled by **reference identity** (`AnyObject`) — the Swift analog of the Go port's
/// `comparable` constraint. Being a class, the pool is itself a shared handle: copies of the
/// reference share one pool.
public final class ConnectionPool<T: AnyObject>: @unchecked Sendable {
    private struct State {
        var idle: [PooledConnection<T>] = []
        var checkedOut: [ObjectIdentifier: PooledConnection<T>] = [:]
        var size = 0
        var waiters = 0
        var closed = false
        var opened = false
    }

    private let nameValue: String
    private let factory: any ConnectionFactory<T>
    private let cfg: PoolConfig
    private let clock: any Clock
    private let rng: any Rng
    private let rngLock = NSLock()

    private let cond = NSCondition()  // guards `state` and wakes blocked acquirers
    private var state = State()

    private let statsCollector: StatsCollector<T>
    private let events: Listeners<T>
    private var breaker: CircuitBreaker?

    // Background maintenance: a Thread plus a stop flag/condition.
    private let stopCond = NSCondition()
    private var stopFlag = false
    private var maintThread: Thread?

    private enum Taken {
        case reused(T)
        case reserved
    }

    /// Builds a pool, validating `config`.
    public init(
        factory: any ConnectionFactory<T>,
        config: PoolConfig,
        options: PoolOptions<T>? = nil
    ) throws {
        try config.validate()
        let options = options ?? PoolOptions<T>()
        self.nameValue = options.name ?? "pool"
        self.factory = factory
        self.cfg = config
        self.clock = options.clock ?? SystemClock()
        self.rng = options.rng ?? SystemRng()

        let stats = StatsCollector<T>()
        self.statsCollector = stats
        var listeners: [any PoolListener<T>] = [stats]
        listeners.append(contentsOf: options.listeners)
        self.events = Listeners(listeners)

        if let bc = config.breaker {
            // The callback captures self weakly so the breaker never keeps the pool alive.
            let cb: OnStateChange = { [weak self] old, new in
                self?.events.breakerChange(old, new)
            }
            self.breaker = CircuitBreaker(config: bc, clock: self.clock, onStateChange: cb)
        }
    }

    deinit {
        // Stop the maintenance thread if the pool is dropped without close().
        stopCond.lock()
        stopFlag = true
        stopCond.broadcast()
        stopCond.unlock()
    }

    /// The pool's name.
    public var name: String { nameValue }

    // MARK: - lifecycle

    /// Warms up `minSize` connections and starts the background maintenance thread. Optional:
    /// without it the pool is purely lazy. Idempotent.
    public func open() throws {
        cond.lock()
        if state.closed {
            cond.unlock()
            throw PoolError.closed("pool \"\(nameValue)\" is closed")
        }
        if state.opened {
            cond.unlock()
            return
        }
        state.opened = true
        let interval = cfg.maintenanceInterval
        cond.unlock()

        fillToMin()
        if let interval {
            startMaintenance(interval)
        }
    }

    private func startMaintenance(_ interval: Double) {
        let thread = Thread { [weak self] in
            while true {
                guard let self else { return }
                self.stopCond.lock()
                if !self.stopFlag {
                    _ = self.stopCond.wait(until: Date().addingTimeInterval(interval))
                }
                let stop = self.stopFlag
                self.stopCond.unlock()
                if stop { return }
                self.runMaintenanceSafe()
            }
        }
        thread.start()
        maintThread = thread
    }

    /// Closes idle connections now; checked-out ones close when released. Blocked `acquire`
    /// callers get a ``PoolError/closed(_:)``. Idempotent.
    ///
    /// `timeout` (`nil` = don't wait) drains gracefully: wait up to that many seconds for in-use
    /// connections to return before giving up (they still close on release). `0` returns at once.
    public func close(_ timeout: Double? = nil) {
        cond.lock()
        if state.closed {
            cond.unlock()
            return
        }
        state.closed = true
        let idle = state.idle
        state.idle = []
        cond.broadcast()
        if let t = timeout {
            let deadline = clock.monotonic() + t
            while !state.checkedOut.isEmpty {
                let left = deadline - clock.monotonic()
                if left <= 0.0 { break }
                _ = cond.wait(until: Date().addingTimeInterval(left))
            }
        }
        cond.unlock()

        // Signal + join the maintenance thread.
        stopCond.lock()
        stopFlag = true
        stopCond.broadcast()
        stopCond.unlock()
        // Thread has no join; it observes the flag and returns. Drop our reference.
        maintThread = nil

        for pooled in idle {
            destroyDetached(pooled, reason: .poolClosed)
        }
    }

    /// Whether ``close(_:)`` has been called.
    public var isClosed: Bool {
        cond.lock()
        defer { cond.unlock() }
        return state.closed
    }

    // MARK: - acquire / release

    /// Gets a connection. ``Timeout/unset`` uses `config.acquireTimeout`; ``Timeout/infinite``
    /// waits forever; `.of(0.0)` never waits.
    public func acquire(_ timeout: Timeout = .unset) throws -> T {
        let started = clock.monotonic()
        let deadline = timeout.computeDeadline(default: cfg.acquireTimeout, now: started)
        let key: T
        do {
            key = try acquireLoop(deadline: deadline)
        } catch let e as PoolError {
            if case .timeout = e {
                let waited = clock.monotonic() - started
                events.each { $0.onAcquireTimeout(waited) }
            }
            throw e
        }
        let now = clock.monotonic()
        cond.lock()
        let pooled = state.checkedOut[ObjectIdentifier(key)]!
        pooled.markCheckedOut(now)
        let wait = now - started
        cond.unlock()
        events.each { $0.onAcquired(pooled, waitTime: wait) }
        return key
    }

    private func acquireLoop(deadline: Double?) throws -> T {
        while true {
            switch try takeIdleOrReserve(deadline: deadline) {
            case .reserved:
                let (pooled, createdIn) = try create(deadline: deadline)
                return try registerNew(pooled, createdIn: createdIn)
            case let .reused(key):
                if let reason = checkBorrow(key) {
                    destroyByKey(key, reason: reason)
                } else {
                    return key
                }
            }
        }
    }

    private func takeIdleOrReserve(deadline: Double?) throws -> Taken {
        cond.lock()
        defer { cond.unlock() }
        while true {
            if state.closed {
                throw PoolError.closed("pool \"\(nameValue)\" is closed")
            }
            if let conn = Lifecycle.popIdle(&state.idle, strategy: cfg.idleStrategy) {
                state.checkedOut[ObjectIdentifier(conn.raw)] = conn
                return .reused(conn.raw)
            }
            if state.size < cfg.maxSize {
                state.size += 1
                return .reserved
            }
            let left = remaining(deadline, now: clock.monotonic())
            if let l = left, l <= 0.0 {
                throw PoolError.timeout(
                    "pool \"\(nameValue)\": no connection available (max_size=\(cfg.maxSize))")
            }
            if let max = cfg.maxWaiters, state.waiters >= max {
                throw PoolError.exhausted(
                    "pool \"\(nameValue)\": waiter queue full (max_waiters=\(max))")
            }
            state.waiters += 1
            if let l = left {
                _ = cond.wait(until: Date().addingTimeInterval(max(0.0, l)))
            } else {
                cond.wait()
            }
            state.waiters -= 1
        }
    }

    private func checkBorrow(_ key: T) -> CloseReason? {
        let now = clock.monotonic()
        cond.lock()
        let pooled = state.checkedOut[ObjectIdentifier(key)]!
        let reason = Lifecycle.borrowReason(pooled, cfg: cfg, now: now)
        let needValidate = Lifecycle.needsValidation(pooled, cfg: cfg, now: now)
        let raw = pooled.raw
        cond.unlock()

        if let r = reason { return r }
        if needValidate, !isHealthy(raw) { return .unhealthy }
        return nil
    }

    /// Returns a connection to the pool for reuse.
    public func release(_ conn: T) throws {
        try releaseImpl(conn, discard: false, error: nil)
    }

    /// Returns a connection but forces it to be closed instead of reused.
    public func discard(_ conn: T) throws {
        try releaseImpl(conn, discard: true, error: nil)
    }

    /// Returns a connection, signalling that the caller's work raised `error`; the pool discards
    /// the connection if the factory deems the error fatal or validation fails.
    public func releaseWithError(_ conn: T, error: any Error) throws {
        try releaseImpl(conn, discard: false, error: error)
    }

    private func releaseImpl(_ conn: T, discard: Bool, error: (any Error)?) throws {
        cond.lock()
        let pooled = state.checkedOut.removeValue(forKey: ObjectIdentifier(conn))
        cond.unlock()
        guard let pooled else {
            throw PoolError.invalidRelease(
                "object is not checked out from this pool (double release?)")
        }
        let now = clock.monotonic()
        let hold = pooled.holdTime(now)
        let reason = checkRelease(pooled, conn: conn, discard: discard, error: error, now: now)
        events.each { $0.onReleased(pooled, holdTime: hold) }
        if let r = reason {
            destroyDetached(pooled, reason: r)
        } else if !park(pooled, now: now) {
            destroyDetached(pooled, reason: .poolClosed)
        }
    }

    private func checkRelease(
        _ pooled: PooledConnection<T>, conn: T, discard: Bool, error: (any Error)?, now: Double
    ) -> CloseReason? {
        if discard { return .discarded }
        if let e = error {
            if factory.isFatalError(e) || !isHealthy(conn) {
                return .error
            }
        }
        if let r = Lifecycle.rotationReason(pooled, cfg: cfg, now: now) {
            return r
        }
        if !resetConn(conn) {
            FileHandle.standardError.write(
                Data("connpool: pool \"\(nameValue)\": reset failed; discarding \(pooled.describe)\n".utf8))
            return .resetFailed
        }
        return nil
    }

    /// Returns the connection to idle, or `false` if the pool has closed (caller disposes it).
    private func park(_ pooled: PooledConnection<T>, now: Double) -> Bool {
        cond.lock()
        defer { cond.unlock() }
        if state.closed { return false }
        pooled.markReturned(now)
        state.idle.append(pooled)
        cond.broadcast()
        return true
    }

    // MARK: - creation

    private func create(deadline: Double?) throws -> (PooledConnection<T>, Double) {
        let started = clock.monotonic()
        let raw: T
        do {
            raw = try createRaw(deadline: deadline)
        } catch {
            freeSlot()
            throw error
        }
        let now = clock.monotonic()
        return (newConn(raw, now: now), now - started)
    }

    private func registerNew(_ pooled: PooledConnection<T>, createdIn: Double) throws -> T {
        let key = pooled.raw
        cond.lock()
        if state.closed {
            cond.unlock()
            events.each { $0.onConnectionCreated(pooled, duration: createdIn) }
            destroyDetached(pooled, reason: .poolClosed)
            throw PoolError.closed("pool \"\(nameValue)\" is closed")
        }
        let oid = ObjectIdentifier(key)
        if state.checkedOut[oid] != nil || state.idle.contains(where: { ObjectIdentifier($0.raw) == oid }) {
            cond.unlock()
            freeSlot()
            throw PoolError.connectionCreate(
                message:
                    "pool \"\(nameValue)\": factory.create() returned an object the pool already manages; each create must return a distinct connection",
                source: nil)
        }
        state.checkedOut[oid] = pooled
        cond.unlock()
        events.each { $0.onConnectionCreated(pooled, duration: createdIn) }
        return key
    }

    private func createRaw(deadline: Double?) throws -> T {
        try breaker?.beforeCall()
        do {
            let raw = try createWithRetry(deadline: deadline)
            breaker?.recordSuccess()
            return raw
        } catch let e as PoolError {
            if let b = breaker {
                if case .connectionCreate = e {
                    b.recordFailure()
                } else {
                    b.recordAbort()
                }
            }
            throw e
        }
    }

    private func createWithRetry(deadline: Double?) throws -> T {
        let retry = cfg.retry
        var attempt: UInt32 = 0
        while true {
            if isClosed {
                throw PoolError.closed("pool \"\(nameValue)\" is closed")
            }
            attempt += 1
            do {
                return try factory.create()
            } catch {
                events.each { $0.onCreateFailed(error) }
                if attempt >= retry.maxAttempts || !retry.shouldRetry(error) {
                    throw PoolError.connectionCreate(
                        message:
                            "pool \"\(nameValue)\": could not create connection after \(attempt) attempt(s): \(error)",
                        source: error)
                }
                let delay = retryDelay(attempt)
                if let l = remaining(deadline, now: clock.monotonic()), delay >= l {
                    throw PoolError.timeout(
                        "pool \"\(nameValue)\": acquire deadline reached while retrying creation")
                }
                clock.sleep(delay)
            }
        }
    }

    private func isHealthy(_ raw: T) -> Bool {
        factory.validate(raw)
    }

    private func resetConn(_ conn: T) -> Bool {
        do {
            try factory.reset(conn)
            return true
        } catch {
            return false
        }
    }

    private func newConn(_ raw: T, now: Double) -> PooledConnection<T> {
        rngLock.lock()
        defer { rngLock.unlock() }
        return Lifecycle.newConnection(raw: raw, cfg: cfg, now: now, rng: rng)
    }

    private func retryDelay(_ attempt: UInt32) -> Double {
        rngLock.lock()
        defer { rngLock.unlock() }
        return cfg.retry.delay(failedAttempts: attempt, rng: rng)
    }

    private func freeSlot() {
        cond.lock()
        state.size -= 1
        cond.broadcast()
        cond.unlock()
    }

    // MARK: - destruction

    private func destroyByKey(_ key: T, reason: CloseReason) {
        cond.lock()
        let pooled = state.checkedOut.removeValue(forKey: ObjectIdentifier(key))
        cond.unlock()
        if let p = pooled {
            destroyDetached(p, reason: reason)
        }
    }

    private func destroyDetached(_ pooled: PooledConnection<T>, reason: CloseReason) {
        closeConn(pooled)
        cond.lock()
        state.size -= 1
        cond.broadcast()
        cond.unlock()
        events.each { $0.onConnectionClosed(pooled, reason: reason) }
    }

    private func closeConn(_ pooled: PooledConnection<T>) {
        do {
            try factory.close(pooled.raw)
        } catch {
            FileHandle.standardError.write(
                Data("connpool: pool \"\(nameValue)\": error closing \(pooled.describe): \(error)\n".utf8))
        }
    }

    // MARK: - maintenance

    private func fillToMin() {
        while true {
            cond.lock()
            if state.closed || state.size >= cfg.minSize {
                cond.unlock()
                return
            }
            state.size += 1
            cond.unlock()

            do {
                let (pooled, createdIn) = try create(deadline: nil)
                events.each { $0.onConnectionCreated(pooled, duration: createdIn) }
                if !park(pooled, now: clock.monotonic()) {
                    destroyDetached(pooled, reason: .poolClosed)
                }
            } catch {
                FileHandle.standardError.write(
                    Data("connpool: pool \"\(nameValue)\": warm-up failed: \(error)\n".utf8))
                return
            }
        }
    }

    /// Performs one maintenance sweep (evict expired/over-idle, optionally validate idle, refill
    /// to `minSize`, flag leaks). Runs periodically after ``open()``; public for cron-style use.
    public func runMaintenance() {
        cond.lock()
        if state.closed {
            cond.unlock()
            return
        }
        let idle = state.idle
        state.idle = []
        let (keep, doomed) = Lifecycle.sweep(idle, totalSize: state.size, cfg: cfg, now: clock.monotonic())
        state.idle = keep
        cond.unlock()

        for (p, reason) in doomed {
            destroyDetached(p, reason: reason)
        }
        healthCheckIdle()
        fillToMin()
        checkLeaks()
    }

    private func runMaintenanceSafe() {
        runMaintenance()
    }

    private func healthCheckIdle() {
        if !cfg.validateIdle { return }
        cond.lock()
        let batch = state.idle
        state.idle = []
        var keys: [T] = []
        keys.reserveCapacity(batch.count)
        for conn in batch {
            state.checkedOut[ObjectIdentifier(conn.raw)] = conn
            keys.append(conn.raw)
        }
        cond.unlock()

        for key in keys {
            cond.lock()
            let raw = state.checkedOut[ObjectIdentifier(key)]!.raw
            cond.unlock()
            let healthy = isHealthy(raw)
            cond.lock()
            let pooled = state.checkedOut.removeValue(forKey: ObjectIdentifier(key))!
            var doomed: PooledConnection<T>?
            if healthy, !state.closed {
                state.idle.append(pooled)
                cond.broadcast()
            } else {
                doomed = pooled
            }
            cond.unlock()
            if let p = doomed {
                destroyDetached(p, reason: healthy ? .poolClosed : .unhealthy)
            }
        }
    }

    private func checkLeaks() {
        guard let timeout = cfg.leakDetectionTimeout else { return }
        let now = clock.monotonic()
        cond.lock()
        var leaked: [(PooledConnection<T>, Double)] = []
        for pooled in state.checkedOut.values {
            if !pooled.leakReported, pooled.holdTime(now) >= timeout {
                pooled.leakReported = true
                leaked.append((pooled, pooled.holdTime(now)))
            }
        }
        cond.unlock()
        for (pooled, held) in leaked {
            FileHandle.standardError.write(
                Data("connpool: pool \"\(nameValue)\": possible connection leak: \(pooled.describe) held for \(String(format: "%.1f", held))s\n".utf8))
            events.each { $0.onConnectionLeak(pooled, heldFor: held) }
        }
    }

    // MARK: - borrow helper & stats

    /// Borrows a connection for the duration of `body`, releasing it afterwards.
    public func withConnection<R>(_ timeout: Timeout = .unset, _ body: (T) throws -> R) throws -> R {
        let conn = try acquire(timeout)
        let out: R
        do {
            out = try body(conn)
        } catch {
            try? release(conn)
            throw error
        }
        try release(conn)
        return out
    }

    /// An immutable snapshot of pool counters and gauges.
    public func stats() -> PoolStats {
        cond.lock()
        let g = StatsGauges(
            name: nameValue,
            maxSize: cfg.maxSize,
            size: state.size,
            idle: state.idle.count,
            inUse: state.checkedOut.count,
            waiting: state.waiters,
            breakerState: nil)
        cond.unlock()
        var gauges = g
        gauges.breakerState = breaker?.state().value
        return statsCollector.snapshot(gauges)
    }
}
