import Foundation

/// The async twin of ``ConnectionPool``.
///
/// Same model and rules as the blocking pool; the differences are Swift's async idioms:
///
/// - **Cancellation is cooperative** (`Task` cancellation). A caller whose task is cancelled
///   mid-acquire never leaks a slot: `defer`-based cleanup frees a reserved slot or returns a
///   briefly-borrowed connection — the analog of the Rust port's drop guards.
/// - **Real time drives waits/timeouts** (``AsyncCondition``, `Task.sleep`); the injected
///   ``Clock`` drives only logical time (lifetime, idle, breaker recovery, backoff).
/// - **`createTimeout` is enforced here** (by racing `create` against a timer) rather than left to
///   the factory, and disposal runs `close` to completion (shielded).
///
/// The pool is generic over the factory type `F`. `T` is pooled by reference identity.
public final class AsyncConnectionPool<F: AsyncConnectionFactory>: @unchecked Sendable {
    /// The pooled connection type.
    public typealias T = F.Connection

    private struct State {
        var idle: [PooledConnection<T>] = []
        var checkedOut: [ObjectIdentifier: PooledConnection<T>] = [:]
        var size = 0
        var waiters = 0
        var closed = false
        var opened = false
    }

    private let nameValue: String
    private let factory: F
    private let cfg: PoolConfig
    private let clock: any Clock
    private let rng: any Rng
    private let rngLock = NSLock()

    private let lock = PlainLock()
    private var state = State()
    private let notify = AsyncCondition()

    private let statsCollector: StatsCollector<T>
    private let events: Listeners<T>
    private var breaker: CircuitBreaker?

    private let stop = AsyncCondition()
    private var maintTask: Task<Void, Never>?

    private enum Taken {
        case reused(T)
        case reserved
    }

    private enum CreateErr: Error {
        case createTimeout
        case factory(any Error)
    }

    private enum RegisterOutcome { case closed, duplicate, ok }

    /// Builds an async pool, validating `config`.
    public init(factory: F, config: PoolConfig, options: PoolOptions<T>? = nil) throws {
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
            let cb: OnStateChange = { [weak self] old, new in
                self?.events.breakerChange(old, new)
            }
            self.breaker = CircuitBreaker(config: bc, clock: self.clock, onStateChange: cb)
        }
    }

    /// The pool's name.
    public var name: String { nameValue }

    // MARK: - lifecycle

    /// Warms up `minSize` connections and starts background maintenance. Idempotent.
    public func open() async throws {
        lock.lock()
        if state.closed {
            lock.unlock()
            throw PoolError.closed("pool \"\(nameValue)\" is closed")
        }
        if state.opened {
            lock.unlock()
            return
        }
        state.opened = true
        let interval = cfg.maintenanceInterval
        lock.unlock()

        await fillToMin()
        if let interval {
            lock.lock()
            let closed = state.closed
            lock.unlock()
            if !closed {
                startMaintenance(interval)
            }
        }
    }

    private func startMaintenance(_ interval: Double) {
        maintTask = Task { [weak self] in
            while true {
                guard let self else { return }
                let w = self.stop.prepareWait()
                await self.stop.wait(w, timeoutSeconds: interval)
                self.lock.lock()
                let closed = self.state.closed
                self.lock.unlock()
                if closed { return }
                await self.runMaintenance()
            }
        }
    }

    /// Closes idle connections now; checked-out ones close on release. Idempotent. `timeout`
    /// (`nil` = don't wait) drains gracefully up to that many seconds.
    public func close(_ timeout: Double? = nil) async {
        lock.lock()
        if state.closed {
            lock.unlock()
            return
        }
        state.closed = true
        let idle = state.idle
        state.idle = []
        lock.unlock()
        notify.notifyAll()

        if let t = timeout {
            let deadline = clock.monotonic() + t
            while true {
                lock.lock()
                let empty = state.checkedOut.isEmpty
                lock.unlock()
                if empty { break }
                let left = deadline - clock.monotonic()
                if left <= 0.0 { break }
                let w = notify.prepareWait()
                await notify.wait(w, timeoutSeconds: left)
            }
        }

        stop.notifyAll()
        if let task = maintTask {
            maintTask = nil
            await task.value
        }
        for pooled in idle {
            await destroyDetached(pooled, reason: .poolClosed)
        }
    }

    /// Whether ``close(_:)`` has been called.
    public var isClosed: Bool {
        lock.lock()
        defer { lock.unlock() }
        return state.closed
    }

    // MARK: - acquire / release

    /// Gets a connection, honoring task cancellation and the acquire timeout.
    public func acquire(_ timeout: Timeout = .unset) async throws -> T {
        let started = clock.monotonic()
        let deadline = timeout.computeDeadline(default: cfg.acquireTimeout, now: started)
        let key: T
        do {
            key = try await acquireLoop(deadline: deadline)
        } catch let e as PoolError {
            if case .timeout = e {
                let waited = clock.monotonic() - started
                events.each { $0.onAcquireTimeout(waited) }
            }
            throw e
        }
        let now = clock.monotonic()
        lock.lock()
        let pooled = state.checkedOut[ObjectIdentifier(key)]!
        pooled.markCheckedOut(now)
        let wait = now - started
        lock.unlock()
        events.each { $0.onAcquired(pooled, waitTime: wait) }
        return key
    }

    private func acquireLoop(deadline: Double?) async throws -> T {
        while true {
            try Task.checkCancellation()
            switch try await takeIdleOrReserve(deadline: deadline) {
            case .reserved:
                var slotArmed = true
                defer {
                    if slotArmed { freeSlot() }
                }
                let (pooled, createdIn) = try await create(deadline: deadline)
                if Task.isCancelled {
                    // Cancelled after the connection was created: dispose it and free the slot
                    // (destroyDetached decrements size), the analog of the Rust port's SlotGuard.
                    slotArmed = false
                    await destroyDetached(pooled, reason: .poolClosed)
                    throw CancellationError()
                }
                slotArmed = false  // slot now owned by the connection
                return try await registerNew(pooled, createdIn: createdIn)
            case let .reused(key):
                var borrowArmed = true
                defer {
                    // Cleanup if this scope unwinds (throw) before the borrow is resolved — the
                    // analog of the Rust port's BorrowGuard. On the normal paths we disarm first.
                    if borrowArmed { returnBorrowed(key) }
                }
                if let reason = await checkBorrow(key) {
                    borrowArmed = false
                    await destroyByKey(key, reason: reason)
                } else if Task.isCancelled {
                    // Cancelled while borrowing a healthy connection: return it to idle (via the
                    // armed defer) rather than handing out a connection nobody awaited.
                    throw CancellationError()
                } else {
                    borrowArmed = false
                    return key
                }
            }
        }
    }

    private func takeIdleOrReserve(deadline: Double?) async throws -> Taken {
        while true {
            let waiter: AsyncCondition.Waiter
            let left: Double?
            do {
                lock.lock()
                defer { lock.unlock() }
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
                let rem = remaining(deadline, now: clock.monotonic())
                if let l = rem, l <= 0.0 {
                    throw PoolError.timeout(
                        "pool \"\(nameValue)\": no connection available (max_size=\(cfg.maxSize))")
                }
                if let max = cfg.maxWaiters, state.waiters >= max {
                    throw PoolError.exhausted(
                        "pool \"\(nameValue)\": waiter queue full (max_waiters=\(max))")
                }
                state.waiters += 1
                left = rem
                waiter = notify.prepareWait()
            }
            await notify.wait(waiter, timeoutSeconds: left.map { max(0.0, $0) })
            lock.lock()
            state.waiters -= 1
            lock.unlock()
            try Task.checkCancellation()
        }
    }

    private func checkBorrow(_ key: T) async -> CloseReason? {
        let now = clock.monotonic()
        lock.lock()
        let pooled = state.checkedOut[ObjectIdentifier(key)]!
        let reason = Lifecycle.borrowReason(pooled, cfg: cfg, now: now)
        let needValidate = Lifecycle.needsValidation(pooled, cfg: cfg, now: now)
        let raw = pooled.raw
        lock.unlock()

        if let r = reason { return r }
        if needValidate, !(await isHealthy(raw)) { return .unhealthy }
        return nil
    }

    /// Cleanup for a cancelled borrow: return the connection to idle, or free the slot if closed.
    private func returnBorrowed(_ key: T) {
        lock.lock()
        if let p = state.checkedOut.removeValue(forKey: ObjectIdentifier(key)) {
            if state.closed {
                state.size -= 1
            } else {
                p.markReturned(clock.monotonic())
                state.idle.append(p)
            }
        }
        lock.unlock()
        notify.notifyAll()
    }

    /// Returns a connection to the pool for reuse.
    public func release(_ conn: T) async throws {
        try await releaseImpl(conn, discard: false, error: nil)
    }

    /// Returns a connection but forces it to be closed instead of reused.
    public func discard(_ conn: T) async throws {
        try await releaseImpl(conn, discard: true, error: nil)
    }

    /// Returns a connection, signalling the caller's work raised `error`.
    public func releaseWithError(_ conn: T, error: any Error) async throws {
        try await releaseImpl(conn, discard: false, error: error)
    }

    private func releaseImpl(_ conn: T, discard: Bool, error: (any Error)?) async throws {
        lock.lock()
        let pooled = state.checkedOut.removeValue(forKey: ObjectIdentifier(conn))
        lock.unlock()
        guard let pooled else {
            throw PoolError.invalidRelease(
                "object is not checked out from this pool (double release?)")
        }
        let now = clock.monotonic()
        let hold = pooled.holdTime(now)
        let reason = await checkRelease(pooled, conn: conn, discard: discard, error: error, now: now)
        events.each { $0.onReleased(pooled, holdTime: hold) }
        if let r = reason {
            await destroyDetached(pooled, reason: r)
        } else if !park(pooled, now: now) {
            await destroyDetached(pooled, reason: .poolClosed)
        }
    }

    private func checkRelease(
        _ pooled: PooledConnection<T>, conn: T, discard: Bool, error: (any Error)?, now: Double
    ) async -> CloseReason? {
        if discard { return .discarded }
        if let e = error {
            var suspect = factory.isFatalError(e)
            if !suspect {
                suspect = !(await isHealthy(conn))
            }
            if suspect { return .error }
        }
        if let r = Lifecycle.rotationReason(pooled, cfg: cfg, now: now) {
            return r
        }
        if !(await resetConn(conn)) {
            FileHandle.standardError.write(
                Data("connpool: pool \"\(nameValue)\": reset failed; discarding \(pooled.describe)\n".utf8))
            return .resetFailed
        }
        return nil
    }

    private func park(_ pooled: PooledConnection<T>, now: Double) -> Bool {
        lock.lock()
        if state.closed {
            lock.unlock()
            return false
        }
        pooled.markReturned(now)
        state.idle.append(pooled)
        lock.unlock()
        notify.notifyAll()
        return true
    }

    // MARK: - creation

    private func create(deadline: Double?) async throws -> (PooledConnection<T>, Double) {
        let started = clock.monotonic()
        let raw = try await createRaw(deadline: deadline)
        let now = clock.monotonic()
        return (newConn(raw, now: now), now - started)
    }

    private func registerNew(_ pooled: PooledConnection<T>, createdIn: Double) async throws -> T {
        let key = pooled.raw
        let oid = ObjectIdentifier(key)
        let outcome: RegisterOutcome
        lock.lock()
        if state.closed {
            outcome = .closed
        } else if state.checkedOut[oid] != nil
            || state.idle.contains(where: { ObjectIdentifier($0.raw) == oid }) {
            outcome = .duplicate
        } else {
            state.checkedOut[oid] = pooled
            outcome = .ok
        }
        lock.unlock()

        switch outcome {
        case .closed:
            events.each { $0.onConnectionCreated(pooled, duration: createdIn) }
            await destroyDetached(pooled, reason: .poolClosed)
            throw PoolError.closed("pool \"\(nameValue)\" is closed")
        case .duplicate:
            freeSlot()
            throw PoolError.connectionCreate(
                message:
                    "pool \"\(nameValue)\": factory.create() returned an object the pool already manages; each create must return a distinct connection",
                source: nil)
        case .ok:
            events.each { $0.onConnectionCreated(pooled, duration: createdIn) }
            return key
        }
    }

    private func createRaw(deadline: Double?) async throws -> T {
        try breaker?.beforeCall()
        do {
            let raw = try await createWithRetry(deadline: deadline)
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

    /// The tightest of `createTimeout` and the remaining acquire deadline (nil = no limit).
    private func createLimit(deadline: Double?) -> Double? {
        var limit = cfg.createTimeout
        if let r = remaining(deadline, now: clock.monotonic()) {
            limit = limit.map { Swift.min($0, r) } ?? r
        }
        return limit.map { Swift.max(0.0, $0) }
    }

    private func createWithRetry(deadline: Double?) async throws -> T {
        let retry = cfg.retry
        var attempt: UInt32 = 0
        while true {
            if isClosed {
                throw PoolError.closed("pool \"\(nameValue)\" is closed")
            }
            attempt += 1
            let limit = createLimit(deadline: deadline)
            do {
                return try await createOne(limit: limit)
            } catch CreateErr.createTimeout {
                // The binding limit was the acquire deadline → caller impatience (abort).
                if let l = remaining(deadline, now: clock.monotonic()), l <= 0.0 {
                    throw PoolError.timeout(
                        "pool \"\(nameValue)\": acquire deadline reached while creating connection")
                }
                // Otherwise create_timeout firing → a backend fault.
                let e = PoolError.timeout("create timed out")
                events.each { $0.onCreateFailed(e) }
                if attempt >= retry.maxAttempts {
                    throw PoolError.connectionCreate(
                        message:
                            "pool \"\(nameValue)\": could not create connection after \(attempt) attempt(s): create timed out",
                        source: e)
                }
                if let stop = await backoff(attempt, deadline: deadline) {
                    throw stop
                }
            } catch let CreateErr.factory(e) {
                events.each { $0.onCreateFailed(e) }
                if attempt >= retry.maxAttempts || !retry.shouldRetry(e) {
                    throw PoolError.connectionCreate(
                        message:
                            "pool \"\(nameValue)\": could not create connection after \(attempt) attempt(s): \(e)",
                        source: e)
                }
                if let stop = await backoff(attempt, deadline: deadline) {
                    throw stop
                }
            }
        }
    }

    /// Sleeps the retry backoff; returns a non-nil error if the deadline is reached first.
    private func backoff(_ attempt: UInt32, deadline: Double?) async -> PoolError? {
        let delay = retryDelay(attempt)
        if let l = remaining(deadline, now: clock.monotonic()), delay >= l {
            return .timeout("pool \"\(nameValue)\": acquire deadline reached while retrying creation")
        }
        await clock.sleepAsync(delay)
        return nil
    }

    private func createOne(limit: Double?) async throws -> T {
        if let l = limit {
            return try await withCreateTimeout(seconds: l)
        }
        do {
            return try await factory.create()
        } catch {
            throw CreateErr.factory(error)
        }
    }

    /// Races `factory.create()` against a real-time timer; throws ``CreateErr/createTimeout`` if
    /// the timer wins.
    private func withCreateTimeout(seconds: Double) async throws -> T {
        // T is AnyObject but not necessarily Sendable; a task-group result must be Sendable, so the
        // created connection crosses back through an unchecked box. The pool owns identity tracking,
        // so this is safe — the value is handed straight to the single awaiting caller.
        try await withThrowingTaskGroup(of: SendableBox<T>?.self) { group in
            let factory = self.factory
            group.addTask {
                do {
                    return SendableBox(try await factory.create())
                } catch {
                    throw CreateErr.factory(error)
                }
            }
            group.addTask {
                try? await Task.sleep(nanoseconds: UInt64(Swift.max(0.0, seconds) * 1_000_000_000))
                return nil
            }
            defer { group.cancelAll() }
            // Exactly one of the two tasks finishes first. If it is the create task with a value,
            // return it; otherwise (the timer, carrying nil) the create timed out.
            let first = try await group.next() ?? nil
            if let box = first {
                return box.value
            }
            throw CreateErr.createTimeout
        }
    }

    private func isHealthy(_ raw: T) async -> Bool {
        await factory.validate(raw)
    }

    private func resetConn(_ conn: T) async -> Bool {
        do {
            try await factory.reset(conn)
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
        lock.lock()
        state.size -= 1
        lock.unlock()
        notify.notifyAll()
    }

    // MARK: - destruction

    private func destroyByKey(_ key: T, reason: CloseReason) async {
        lock.lock()
        let pooled = state.checkedOut.removeValue(forKey: ObjectIdentifier(key))
        lock.unlock()
        guard let p = pooled else { return }
        await destroyDetached(p, reason: reason)
    }

    private func destroyDetached(_ pooled: PooledConnection<T>, reason: CloseReason) async {
        await closeConn(pooled)
        lock.lock()
        state.size -= 1
        lock.unlock()
        notify.notifyAll()
        events.each { $0.onConnectionClosed(pooled, reason: reason) }
    }

    private func closeConn(_ pooled: PooledConnection<T>) async {
        // Shielded: disposal runs to completion regardless of the caller's cancellation.
        await shielded {
            do {
                try await factory.close(pooled.raw)
            } catch {
                FileHandle.standardError.write(
                    Data("connpool: pool \"\(nameValue)\": error closing \(pooled.describe): \(error)\n".utf8))
            }
        }
    }

    // MARK: - maintenance

    private func fillToMin() async {
        while true {
            lock.lock()
            if state.closed || state.size >= cfg.minSize {
                lock.unlock()
                return
            }
            state.size += 1
            lock.unlock()

            do {
                let (pooled, createdIn) = try await create(deadline: nil)
                events.each { $0.onConnectionCreated(pooled, duration: createdIn) }
                if !park(pooled, now: clock.monotonic()) {
                    await destroyDetached(pooled, reason: .poolClosed)
                }
            } catch {
                freeSlot()
                FileHandle.standardError.write(
                    Data("connpool: pool \"\(nameValue)\": warm-up failed: \(error)\n".utf8))
                return
            }
        }
    }

    /// Performs one maintenance sweep (see ``ConnectionPool/runMaintenance()``).
    public func runMaintenance() async {
        lock.lock()
        if state.closed {
            lock.unlock()
            return
        }
        let idle = state.idle
        state.idle = []
        let (keep, doomed) = Lifecycle.sweep(idle, totalSize: state.size, cfg: cfg, now: clock.monotonic())
        state.idle = keep
        lock.unlock()

        for (p, reason) in doomed {
            await destroyDetached(p, reason: reason)
        }
        await healthCheckIdle()
        await fillToMin()
        checkLeaks()
    }

    private func healthCheckIdle() async {
        if !cfg.validateIdle { return }
        lock.lock()
        let batch = state.idle
        state.idle = []
        var keys: [T] = []
        keys.reserveCapacity(batch.count)
        for conn in batch {
            state.checkedOut[ObjectIdentifier(conn.raw)] = conn
            keys.append(conn.raw)
        }
        lock.unlock()

        for key in keys {
            lock.lock()
            let raw = state.checkedOut[ObjectIdentifier(key)]!.raw
            lock.unlock()
            let healthy = await isHealthy(raw)
            lock.lock()
            let pooled = state.checkedOut.removeValue(forKey: ObjectIdentifier(key))!
            var doomed: PooledConnection<T>?
            if healthy, !state.closed {
                state.idle.append(pooled)
            } else {
                doomed = pooled
            }
            lock.unlock()
            notify.notifyAll()
            if let p = doomed {
                await destroyDetached(p, reason: healthy ? .poolClosed : .unhealthy)
            }
        }
    }

    private func checkLeaks() {
        guard let timeout = cfg.leakDetectionTimeout else { return }
        let now = clock.monotonic()
        lock.lock()
        var leaked: [(PooledConnection<T>, Double)] = []
        for pooled in state.checkedOut.values {
            if !pooled.leakReported, pooled.holdTime(now) >= timeout {
                pooled.leakReported = true
                leaked.append((pooled, pooled.holdTime(now)))
            }
        }
        lock.unlock()
        for (pooled, held) in leaked {
            FileHandle.standardError.write(
                Data("connpool: pool \"\(nameValue)\": possible connection leak: \(pooled.describe) held for \(String(format: "%.1f", held))s\n".utf8))
            events.each { $0.onConnectionLeak(pooled, heldFor: held) }
        }
    }

    // MARK: - borrow helper & stats

    /// Borrows a connection for the duration of `body`, releasing it afterwards.
    public func withConnection<R>(_ timeout: Timeout = .unset, _ body: (T) async throws -> R) async throws -> R {
        let conn = try await acquire(timeout)
        let out: R
        do {
            out = try await body(conn)
        } catch {
            try? await release(conn)
            throw error
        }
        try await release(conn)
        return out
    }

    /// An immutable snapshot of pool counters and gauges.
    public func stats() -> PoolStats {
        lock.lock()
        var g = StatsGauges(
            name: nameValue,
            maxSize: cfg.maxSize,
            size: state.size,
            idle: state.idle.count,
            inUse: state.checkedOut.count,
            waiting: state.waiters,
            breakerState: nil)
        lock.unlock()
        g.breakerState = breaker?.state().value
        return statsCollector.snapshot(g)
    }
}
