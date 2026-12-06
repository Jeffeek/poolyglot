import Foundation
import Testing

@testable import ConnPool

@Suite struct SyncPoolTests {
    /// A config with background maintenance and breaker off (the default for most tests).
    private func plain(_ maxSize: Int) -> PoolConfig {
        var c = PoolConfig(maxSize: maxSize)
        c.maintenanceInterval = nil
        c.breaker = nil
        return c
    }

    @Test func acquireReleaseReusesSameConnection() throws {
        let h = Harness()
        let pool = h.pool(plain(2))
        let a = try pool.acquire()
        let idA = a.id
        try pool.release(a)
        let b = try pool.acquire()
        #expect(b.id == idA)  // LIFO reuse returns same connection
        try pool.release(b)
        let s = pool.stats()
        #expect(s.created == 1)
        #expect(s.acquired == 2)
        #expect(s.released == 2)
        #expect(pool.name == "test")
    }

    @Test func fifoStrategyRotates() throws {
        let h = Harness()
        var cfg = plain(3)
        cfg.idleStrategy = .fifo
        let pool = h.pool(cfg)
        let a = try pool.acquire()
        let b = try pool.acquire()
        try pool.release(a)
        try pool.release(b)
        let c = try pool.acquire()
        #expect(c.id == a.id)
        try pool.release(c)
    }

    @Test func maxSizeHardCapAndZeroTimeoutFailsFast() throws {
        let h = Harness()
        let pool = h.pool(plain(1))
        let a = try pool.acquire()
        #expect(isTimeout(captureError { try pool.acquire(.of(0.0)) }))
        #expect(pool.stats().timeouts == 1)
        try pool.release(a)
    }

    @Test func maxWaitersBackpressure() throws {
        let h = Harness()
        var cfg = plain(1)
        cfg.maxWaiters = 0
        let pool = h.pool(cfg)
        let a = try pool.acquire()
        #expect(isExhausted(captureError { try pool.acquire(.infinite) }))
        try pool.release(a)
    }

    @Test func blockedWaiterIsWokenOnRelease() throws {
        let h = Harness()
        let pool = h.pool(plain(1))
        let a = try pool.acquire()
        let gotBox = ResultBox()
        let t = Thread {
            let c = try? pool.acquire(.infinite)
            gotBox.set(c)
        }
        t.start()
        Thread.sleep(forTimeInterval: 0.03)
        try pool.release(a)
        var got: Conn?
        for _ in 0..<200 {
            if let c = gotBox.get() { got = c; break }
            Thread.sleep(forTimeInterval: 0.01)
        }
        #expect(got?.id == a.id)
        if let c = got { try pool.release(c) }
    }

    @Test func timedWaitEventuallyTimesOut() throws {
        let h = Harness(systemClock: true)
        let pool = h.pool(plain(1))
        let a = try pool.acquire()
        #expect(isTimeout(captureError { try pool.acquire(.of(0.05)) }))
        try pool.release(a)
    }

    @Test func invalidReleaseDetected() {
        let h = Harness()
        let pool = h.pool(plain(10))
        #expect(isInvalidRelease(captureError { try pool.release(Conn(9999)) }))
    }

    @Test func withConnectionRunsAndReleases() throws {
        let h = Harness()
        let pool = h.pool(plain(10))
        let out = try pool.withConnection { $0.id }
        #expect(out >= 1)
        #expect(pool.stats().released == 1)
        let full = h.pool(plain(1))
        let held = try full.acquire()
        #expect(isTimeout(captureError { try full.withConnection(.of(0.0)) { $0.id } }))
        try full.release(held)
    }

    @Test func configValidationSurfacesOnNew() {
        let h = Harness()
        #expect(throws: PoolError.self) {
            _ = try ConnectionPool(factory: h.factory(), config: PoolConfig(maxSize: 0))
        }
    }

    @Test func discardAndErrorReleaseCloseConnection() throws {
        let h = Harness()
        let pool = h.pool(plain(5))
        let a = try pool.acquire()
        try pool.discard(a)
        #expect(h.fac.closedIds() == [a.id])

        let b = try pool.acquire()
        try pool.releaseWithError(b, error: SampleError(message: "oops"))
        #expect(h.fac.closedIds().count == 1)

        h.fac.setValidateOk(false)
        let c = try pool.acquire()
        try pool.releaseWithError(c, error: SampleError(message: "bad"))
        #expect(h.fac.closedIds().contains(c.id))
        let s = pool.stats()
        #expect(s.closedByReason["discarded"] == 1)
        #expect(s.closedByReason["error"] == 1)
    }

    @Test func fatalErrorClosesWithoutValidation() throws {
        let h = Harness()
        h.fac.setFatal(true)
        let pool = h.pool(plain(5))
        let a = try pool.acquire()
        try pool.releaseWithError(a, error: SampleError(message: "fatal"))
        #expect(h.fac.closedIds().contains(a.id))
    }

    @Test func resetFailureDiscardsOnRelease() throws {
        let h = Harness()
        h.fac.setResetOk(false)
        let pool = h.pool(plain(5))
        let a = try pool.acquire()
        try pool.release(a)
        #expect(h.fac.closedIds().contains(a.id))
        #expect(pool.stats().closedByReason["reset_failed"] == 1)
    }

    @Test func rotationOnReleaseWhenOverused() throws {
        let h = Harness()
        var cfg = plain(5)
        cfg.maxUses = 1
        cfg.maxLifetime = nil
        let pool = h.pool(cfg)
        let a = try pool.acquire()
        try pool.release(a)
        #expect(h.fac.closedIds().contains(a.id))
        #expect(pool.stats().closedByReason["max_uses"] == 1)
    }

    @Test func staleIdleConnectionReplacedOnAcquire() throws {
        let h = Harness()
        var cfg = plain(5)
        cfg.maxLifetime = 100.0
        cfg.lifetimeJitter = 0.0
        cfg.maxIdleTime = nil
        cfg.validateAfterIdle = nil
        let pool = h.pool(cfg)
        let a = try pool.acquire()
        try pool.release(a)
        h.clock.advance(200.0)
        let b = try pool.acquire()
        #expect(b.id != a.id)
        #expect(h.fac.closedIds().contains(a.id))
        try pool.release(b)
    }

    @Test func validateOnCheckoutReplacesUnhealthy() throws {
        let h = Harness()
        var cfg = plain(5)
        cfg.validateAfterIdle = 5.0
        cfg.maxLifetime = nil
        cfg.maxIdleTime = nil
        let pool = h.pool(cfg)
        let a = try pool.acquire()
        try pool.release(a)
        h.clock.advance(10.0)
        h.fac.setValidateOk(false)
        let b = try pool.acquire()
        #expect(b.id != a.id)
        #expect(pool.stats().closedByReason["unhealthy"] == 1)
        try pool.release(b)
    }

    @Test func createFailureAfterRetriesSurfacesConnectionCreate() throws {
        let h = Harness()
        h.fac.failNextCreates(10)
        var cfg = plain(2)
        cfg.retry = RetryPolicy(maxAttempts: 3, baseDelay: 0.0)
        let pool = h.pool(cfg)
        #expect(isConnectionCreate(captureError { try pool.acquire() }))
        #expect(pool.stats().createFailures == 3)
        h.fac.failNextCreates(0)
        let a = try pool.acquire()
        try pool.release(a)
    }

    @Test func createRetryThenSuccess() throws {
        let h = Harness()
        h.fac.failNextCreates(1)
        var cfg = plain(2)
        cfg.retry = RetryPolicy(maxAttempts: 3, baseDelay: 0.0)
        let pool = h.pool(cfg)
        let a = try pool.acquire()
        #expect(pool.stats().createFailures == 1)
        try pool.release(a)
    }

    @Test func retryDelayExceedingDeadlineTimesOut() throws {
        let h = Harness()
        h.fac.failNextCreates(10)
        var cfg = plain(2)
        cfg.acquireTimeout = 0.05
        cfg.retry = RetryPolicy(maxAttempts: 5, baseDelay: 100.0, jitter: 0.0)
        let pool = h.pool(cfg)
        #expect(isTimeout(captureError { try pool.acquire() }))
    }

    @Test func duplicateObjectRejected() throws {
        let h = Harness()
        h.fac.forceId(42)
        let pool = h.pool(plain(5))
        _ = try pool.acquire()  // id 42 checked out
        #expect(isConnectionCreate(captureError { try pool.acquire() }))
    }

    @Test func breakerTripsThenBlocksThenRecovers() throws {
        let h = Harness()
        h.fac.failNextCreates(100)
        var cfg = PoolConfig()
        cfg.retry = .noRetry()
        cfg.maintenanceInterval = nil
        cfg.breaker = BreakerConfig(failureThreshold: 1, recoveryTimeout: 10.0)
        let pool = h.pool(cfg)
        #expect(isConnectionCreate(captureError { try pool.acquire() }))
        #expect(isCircuitOpen(captureError { try pool.acquire() }))
        #expect(pool.stats().breakerState == "open")
        h.clock.advance(10.0)
        h.fac.failNextCreates(0)
        let a = try pool.acquire()
        #expect(pool.stats().breakerState == "closed")
        try pool.release(a)
    }

    @Test func breakerAbortDoesNotTrip() throws {
        let h = Harness()
        h.fac.failNextCreates(100)
        var cfg = PoolConfig()
        cfg.acquireTimeout = 0.05
        cfg.retry = RetryPolicy(maxAttempts: 5, baseDelay: 100.0, jitter: 0.0)
        cfg.maintenanceInterval = nil
        cfg.breaker = BreakerConfig(failureThreshold: 1)
        let pool = h.pool(cfg)
        #expect(isTimeout(captureError { try pool.acquire() }))
        #expect(pool.stats().breakerState == "closed")
    }

    @Test func openWarmsUpAndCloseDrains() throws {
        let h = Harness()
        let rec = Recorder()
        var cfg = PoolConfig(minSize: 2)
        cfg.maintenanceInterval = nil
        cfg.breaker = nil
        let pool = h.poolWith(cfg, [rec])
        try pool.open()
        try pool.open()  // idempotent
        #expect(pool.stats().idle == 2)
        #expect(rec.createdCount() == 2)
        pool.close(0.0)
        pool.close()  // idempotent
        #expect(pool.isClosed)
        #expect(rec.closedCount() == 2)
        #expect(isClosed(captureError { try pool.open() }))
    }

    @Test func releaseIntoClosedPoolClosesConnection() throws {
        let h = Harness()
        let pool = h.pool(plain(2))
        let a = try pool.acquire()
        pool.close()
        try pool.release(a)
        #expect(h.fac.closedIds().contains(a.id))
    }

    @Test func maintenanceSweepsAndRefills() throws {
        let h = Harness()
        var cfg = PoolConfig(minSize: 1)
        cfg.maxLifetime = 100.0
        cfg.lifetimeJitter = 0.0
        cfg.maxIdleTime = 50.0
        cfg.validateAfterIdle = nil
        cfg.maintenanceInterval = nil
        cfg.breaker = nil
        let pool = h.pool(cfg)
        try pool.open()
        #expect(pool.stats().idle == 1)
        h.clock.advance(200.0)
        pool.runMaintenance()
        let s = pool.stats()
        #expect(s.idle == 1)  // refilled
        #expect(s.closed >= 1)  // old one evicted
        pool.close()
    }

    @Test func maintenanceNoopWhenClosed() {
        let h = Harness()
        let pool = h.pool(plain(2))
        pool.close()
        pool.runMaintenance()  // early-returns, no crash
    }

    @Test func healthCheckIdleEvictsUnhealthy() throws {
        let h = Harness()
        var cfg = PoolConfig()
        cfg.validateIdle = true
        cfg.maxLifetime = nil
        cfg.maxIdleTime = nil
        cfg.validateAfterIdle = nil
        cfg.maintenanceInterval = nil
        cfg.breaker = nil
        let pool = h.pool(cfg)
        let a = try pool.acquire()
        try pool.release(a)
        pool.runMaintenance()  // healthy pass keeps it
        #expect(pool.stats().idle == 1)
        h.fac.setValidateOk(false)
        pool.runMaintenance()  // unhealthy pass evicts it
        #expect(pool.stats().idle == 0)
        #expect(pool.stats().closedByReason["unhealthy"] == 1)
    }

    @Test func leakDetectionWarnsOnce() throws {
        let h = Harness()
        let rec = Recorder()
        var cfg = PoolConfig()
        cfg.leakDetectionTimeout = 10.0
        cfg.maintenanceInterval = nil
        cfg.breaker = nil
        let pool = h.poolWith(cfg, [rec])
        let a = try pool.acquire()
        h.clock.advance(20.0)
        pool.runMaintenance()
        pool.runMaintenance()  // already reported -> not counted twice
        #expect(rec.leakCount() == 1)
        try pool.release(a)
    }

    @Test func backgroundMaintenanceThreadRunsAndStops() throws {
        // Poll for an observable sweep effect instead of racing a fixed sleep (flaky on a loaded
        // runner — the background thread might not run before close()). The interval is real time;
        // the lifecycle rules use the injected clock, so advancing it makes an idle connection
        // stale and the next sweep must evict it.
        let h = Harness()
        var cfg = PoolConfig()
        cfg.minSize = 0
        cfg.maintenanceInterval = 0.01  // real 10ms
        cfg.maxIdleTime = 50.0
        cfg.maxLifetime = nil
        cfg.validateAfterIdle = nil
        cfg.breaker = nil
        let pool = h.pool(cfg)
        try pool.open()
        let a = try pool.acquire()
        try pool.release(a)  // one idle connection
        #expect(pool.stats().idle == 1)
        h.clock.advance(100.0)  // now logically past maxIdleTime
        var swept = false
        for _ in 0..<500 {  // up to ~5s
            if pool.stats().closed >= 1 { swept = true; break }
            Thread.sleep(forTimeInterval: 0.01)
        }
        #expect(swept)  // the background maintenance thread ran and evicted the stale connection
        pool.close()
        #expect(pool.isClosed)
    }

    @Test func listenerDoesNotBreakPool() throws {
        let h = Harness()
        let rec = Recorder()
        let pool = h.poolWith(plain(2), [rec])
        let a = try pool.acquire()
        try pool.release(a)
        #expect(rec.acquired == 1)
    }

    @Test func breakerStateChangeReachesListeners() throws {
        let h = Harness()
        let rec = Recorder()
        h.fac.failNextCreates(100)
        var cfg = PoolConfig()
        cfg.retry = .noRetry()
        cfg.maintenanceInterval = nil
        cfg.breaker = BreakerConfig(failureThreshold: 1)
        let pool = h.poolWith(cfg, [rec])
        _ = try? pool.acquire()
        #expect(rec.breakerChangeCount() > 0)
    }

    @Test func retrySleepsWithoutDeadline() throws {
        let h = Harness()
        h.fac.failNextCreates(1)
        var cfg = plain(2)
        cfg.acquireTimeout = nil
        cfg.retry = RetryPolicy(maxAttempts: 3, baseDelay: 1.0, jitter: 0.0)
        let pool = h.pool(cfg)
        let a = try pool.acquire()  // first create fails, sleeps, then ok
        try pool.release(a)
    }

    @Test func closeErrorIsLogged() throws {
        let h = Harness()
        h.fac.setCloseErr(true)
        let pool = h.pool(plain(5))
        let a = try pool.acquire()
        try pool.discard(a)  // close returns error -> logged, still counted
        #expect(pool.stats().closed == 1)
    }

    @Test func warmupFailureIsLoggedAndStops() throws {
        let h = Harness()
        h.fac.failNextCreates(100)
        var cfg = PoolConfig(minSize: 2)
        cfg.retry = .noRetry()
        cfg.maintenanceInterval = nil
        cfg.breaker = nil
        let pool = h.pool(cfg)
        try pool.open()
        #expect(pool.stats().idle == 0)
    }

    @Test func defaultOptionsWhenNil() throws {
        let h = Harness()
        let pool = try ConnectionPool(factory: h.factory(), config: plain(2))
        #expect(pool.name == "pool")
        let a = try pool.acquire()
        try pool.release(a)
    }

    @Test func closeWithTimeoutGivesUpWhenDeadlinePassed() throws {
        let h = Harness()
        let pool = h.pool(plain(2))
        let a = try pool.acquire()
        pool.close(0.0)
        #expect(pool.isClosed)
        try pool.release(a)
    }

    @Test func blockedWaiterWakesAsClosed() throws {
        let h = Harness()
        let pool = h.pool(plain(1))
        let a = try pool.acquire()
        let resBox = ResultBox()
        let t = Thread {
            resBox.setError(captureError { try pool.acquire(.infinite) } ?? SampleError(message: "none"))
        }
        t.start()
        Thread.sleep(forTimeInterval: 0.03)
        pool.close()
        var err: (any Error)?
        for _ in 0..<200 {
            if resBox.hasError() { err = resBox.error(); break }
            Thread.sleep(forTimeInterval: 0.01)
        }
        #expect(isClosed(err))
        try pool.release(a)
    }

    // MARK: - sync withConnection throwing body

    @Test func syncWithConnectionReleasesWhenBodyThrows() throws {
        let h = Harness()
        let pool = h.pool(plain(2))
        let err = captureError {
            try pool.withConnection { _ -> Int in throw SampleError(message: "boom") }
        }
        #expect(err is SampleError)
        #expect(pool.stats().released == 1)
    }

    // MARK: - sync close drain actually waits for a checked-out connection

    @Test func syncCloseDrainWaitsForReturn() throws {
        let h = Harness(systemClock: true)
        let pool = h.pool(plain(2))
        let a = try pool.acquire()
        let t = Thread {
            Thread.sleep(forTimeInterval: 0.03)
            try? pool.release(a)
        }
        t.start()
        pool.close(5.0)  // blocks in cond.wait until the release above
        #expect(pool.isClosed)
    }
}

/// A small thread-safe box for shuttling an acquire result out of a worker thread.
final class ResultBox: @unchecked Sendable {
    private let lock = NSLock()
    private var conn: Conn?
    private var err: (any Error)?
    private var errSet = false
    func set(_ c: Conn?) { lock.lock(); conn = c; lock.unlock() }
    func get() -> Conn? { lock.lock(); defer { lock.unlock() }; return conn }
    func setError(_ e: (any Error)?) { lock.lock(); err = e; errSet = true; lock.unlock() }
    func hasError() -> Bool { lock.lock(); defer { lock.unlock() }; return errSet }
    func error() -> (any Error)? { lock.lock(); defer { lock.unlock() }; return err }
}
