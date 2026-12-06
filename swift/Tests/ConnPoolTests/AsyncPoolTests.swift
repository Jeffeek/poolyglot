import Foundation
import Testing

@testable import ConnPool

@Suite struct AsyncPoolTests {
    private func plain(_ maxSize: Int) -> PoolConfig {
        var c = PoolConfig(maxSize: maxSize)
        c.maintenanceInterval = nil
        c.breaker = nil
        return c
    }

    @Test func acquireReleaseReuseAndTimeout() async throws {
        let h = AsyncHarness()
        let p = h.pool(plain(1))
        let a = try await p.acquire()
        #expect(isTimeout(await captureError { try await p.acquire(.of(0.0)) }))
        try await p.release(a)
        let b = try await p.acquire()
        #expect(b.id == a.id)
        try await p.release(b)
        let s = p.stats()
        #expect(s.created == 1)
        #expect(s.acquired == 2)
        #expect(s.timeouts == 1)
        #expect(p.name == "test")
        await p.close()
        await p.close()  // idempotent
        #expect(p.isClosed)
        #expect(isClosed(await captureError { try await p.acquire() }))
    }

    @Test func fifoStrategyAndConfigValidation() async throws {
        let h = AsyncHarness()
        var cfg = plain(3)
        cfg.idleStrategy = .fifo
        let p = h.pool(cfg)
        let a = try await p.acquire()
        let b = try await p.acquire()
        try await p.release(a)
        try await p.release(b)
        let c = try await p.acquire()
        #expect(c.id == a.id)
        try await p.release(c)

        #expect(throws: PoolError.self) {
            _ = try AsyncConnectionPool(factory: h.factory(), config: PoolConfig(maxSize: 0))
        }
    }

    @Test func invalidReleaseDetected() async {
        let h = AsyncHarness()
        let p = h.pool(plain(2))
        #expect(isInvalidRelease(await captureError { try await p.release(Conn(999)) }))
    }

    @Test func maxWaitersBackpressure() async throws {
        let h = AsyncHarness()
        var cfg = plain(1)
        cfg.maxWaiters = 0
        let p = h.pool(cfg)
        let a = try await p.acquire()
        #expect(isExhausted(await captureError { try await p.acquire(.infinite) }))
        try await p.release(a)
    }

    @Test func blockedWaiterWokenOnRelease() async throws {
        let h = AsyncHarness()
        let p = h.pool(plain(1))
        let a = try await p.acquire()
        let waiter = Task { try await p.acquire(.infinite) }
        try await Task.sleep(nanoseconds: 30_000_000)
        try await p.release(a)
        let got = try await waiter.value
        #expect(got.id == a.id)
        try await p.release(got)
    }

    @Test func cancelledWaiterDoesNotLeakWaiterSlot() async throws {
        let h = AsyncHarness()
        let p = h.pool(plain(1))
        let a = try await p.acquire()
        let waiter = Task { try await p.acquire(.infinite) }
        try await Task.sleep(nanoseconds: 20_000_000)
        waiter.cancel()
        _ = try? await waiter.value
        try await Task.sleep(nanoseconds: 10_000_000)
        #expect(p.stats().waiting == 0)
        try await p.release(a)
    }

    @Test func realTimeWaitTimesOut() async throws {
        let h = AsyncHarness.withSystemClock()
        let p = h.pool(plain(1))
        let a = try await p.acquire()
        #expect(isTimeout(await captureError { try await p.acquire(.of(0.05)) }))
        try await p.release(a)
    }

    @Test func discardErrorAndResetPaths() async throws {
        let h = AsyncHarness()
        let p = h.pool(plain(5))
        let a = try await p.acquire()
        try await p.discard(a)
        #expect(h.fac.closedIds().contains(a.id))

        h.fac.setValidateOk(false)
        let b = try await p.acquire()
        try await p.releaseWithError(b, error: SampleError(message: "bad"))
        #expect(h.fac.closedIds().contains(b.id))

        h.fac.setValidateOk(true)
        h.fac.setResetOk(false)
        let c = try await p.acquire()
        try await p.release(c)
        #expect(p.stats().closedByReason["reset_failed"] == 1)
    }

    @Test func fatalErrorClosesWithoutValidation() async throws {
        let h = AsyncHarness()
        h.fac.setFatal(true)
        let p = h.pool(plain(5))
        let a = try await p.acquire()
        try await p.releaseWithError(a, error: SampleError(message: "fatal"))
        #expect(h.fac.closedIds().contains(a.id))
    }

    @Test func rotationAndStaleReplacement() async throws {
        let h = AsyncHarness()
        var cfg = plain(5)
        cfg.maxLifetime = 100.0
        cfg.lifetimeJitter = 0.0
        cfg.maxIdleTime = nil
        cfg.validateAfterIdle = nil
        let p = h.pool(cfg)
        let a = try await p.acquire()
        try await p.release(a)
        h.clock.advance(200.0)
        let b = try await p.acquire()
        #expect(b.id != a.id)
        try await p.release(b)
    }

    @Test func validateOnCheckoutReplacesUnhealthy() async throws {
        let h = AsyncHarness()
        var cfg = plain(5)
        cfg.validateAfterIdle = 5.0
        cfg.maxLifetime = nil
        cfg.maxIdleTime = nil
        let p = h.pool(cfg)
        let a = try await p.acquire()
        try await p.release(a)
        h.clock.advance(10.0)
        h.fac.setValidateOk(false)
        let b = try await p.acquire()
        #expect(b.id != a.id)
        #expect(p.stats().closedByReason["unhealthy"] == 1)
        try await p.release(b)
    }

    @Test func createFailureRetryThenError() async throws {
        let h = AsyncHarness()
        h.fac.failNextCreates(10)
        var cfg = plain(2)
        cfg.retry = RetryPolicy(maxAttempts: 3, baseDelay: 0.0)
        let p = h.pool(cfg)
        #expect(isConnectionCreate(await captureError { try await p.acquire() }))
        #expect(p.stats().createFailures == 3)
        h.fac.failNextCreates(1)
        let a = try await p.acquire()
        try await p.release(a)
    }

    @Test func createTimeoutCountsAsBackendFailure() async throws {
        let h = AsyncHarness.withSystemClock()
        h.fac.setCreateDelayMs(1000)
        var cfg = plain(2)
        cfg.createTimeout = 0.02
        cfg.acquireTimeout = 5.0
        cfg.retry = .noRetry()
        let p = h.pool(cfg)
        #expect(isConnectionCreate(await captureError { try await p.acquire() }))
        #expect(p.stats().createFailures >= 1)
    }

    @Test func retryBackoffExceedingDeadlineTimesOut() async throws {
        let h = AsyncHarness()
        h.fac.failNextCreates(10)
        var cfg = plain(2)
        cfg.acquireTimeout = 0.05
        cfg.retry = RetryPolicy(maxAttempts: 5, baseDelay: 100.0, jitter: 0.0)
        let p = h.pool(cfg)
        #expect(isTimeout(await captureError { try await p.acquire() }))
    }

    @Test func breakerTripsBlocksRecovers() async throws {
        let h = AsyncHarness()
        h.fac.failNextCreates(100)
        var cfg = PoolConfig()
        cfg.retry = .noRetry()
        cfg.maintenanceInterval = nil
        cfg.breaker = BreakerConfig(failureThreshold: 1, recoveryTimeout: 10.0)
        let p = h.pool(cfg)
        #expect(isConnectionCreate(await captureError { try await p.acquire() }))
        #expect(isCircuitOpen(await captureError { try await p.acquire() }))
        #expect(p.stats().breakerState == "open")
        h.clock.advance(10.0)
        h.fac.failNextCreates(0)
        let a = try await p.acquire()
        #expect(p.stats().breakerState == "closed")
        try await p.release(a)
    }

    @Test func duplicateObjectRejected() async throws {
        let h = AsyncHarness()
        h.fac.forceId(42)
        let p = h.pool(plain(5))
        _ = try await p.acquire()
        #expect(isConnectionCreate(await captureError { try await p.acquire() }))
    }

    @Test func openWarmsUpCloseDrainsAndMaintenance() async throws {
        let h = AsyncHarness()
        let rec = Recorder()
        var cfg = PoolConfig(minSize: 2)
        cfg.maxLifetime = 100.0
        cfg.lifetimeJitter = 0.0
        cfg.maxIdleTime = 50.0
        cfg.validateAfterIdle = nil
        cfg.maintenanceInterval = nil
        cfg.breaker = nil
        let p = h.poolWith(cfg, [rec])
        try await p.open()
        try await p.open()  // idempotent
        #expect(p.stats().idle == 2)
        h.clock.advance(200.0)
        await p.runMaintenance()
        #expect(p.stats().idle == 2)
        #expect(p.stats().closed >= 2)
        await p.close(0.0)
        #expect(isClosed(await captureError { try await p.open() }))
    }

    @Test func maintenanceNoopWhenClosed() async throws {
        let h = AsyncHarness()
        let p = h.pool(plain(2))
        await p.close()
        await p.runMaintenance()
    }

    @Test func healthCheckIdleAndLeakDetection() async throws {
        let h = AsyncHarness()
        let rec = Recorder()
        var cfg = PoolConfig()
        cfg.validateIdle = true
        cfg.leakDetectionTimeout = 10.0
        cfg.maxLifetime = nil
        cfg.maxIdleTime = nil
        cfg.validateAfterIdle = nil
        cfg.maintenanceInterval = nil
        cfg.breaker = nil
        let p = h.poolWith(cfg, [rec])
        let a = try await p.acquire()
        h.clock.advance(20.0)
        await p.runMaintenance()  // leak detected
        await p.runMaintenance()  // not re-counted
        #expect(rec.leakCount() == 1)
        try await p.release(a)
        await p.runMaintenance()  // healthy keeps
        #expect(p.stats().idle == 1)
        h.fac.setValidateOk(false)
        await p.runMaintenance()  // unhealthy evicts
        #expect(p.stats().idle == 0)
    }

    @Test func releaseIntoClosedPoolClosesConnection() async throws {
        let h = AsyncHarness()
        let p = h.pool(plain(2))
        let a = try await p.acquire()
        await p.close()
        try await p.release(a)
        #expect(h.fac.closedIds().contains(a.id))
    }

    @Test func closeDrainsCheckedOutWithTimeout() async throws {
        let h = AsyncHarness.withSystemClock()
        let p = h.pool(plain(2))
        let a = try await p.acquire()
        let closer = Task { await p.close(5.0) }
        try await Task.sleep(nanoseconds: 30_000_000)
        try await p.release(a)
        await closer.value
        #expect(p.isClosed)
    }

    @Test func backgroundMaintenanceTaskRunsAndStops() async throws {
        // The maintenance *interval* is real time (by design), but the lifecycle rules use the
        // injected clock. So rather than race a fixed sleep (flaky on a loaded runner — the
        // background sweep might not run before close()), make one idle connection logically stale
        // and poll until the background task evicts it. That deterministically proves the task
        // body ran, with a generous ceiling.
        let h = AsyncHarness()  // ManualClock
        var cfg = PoolConfig()
        cfg.maintenanceInterval = 0.01  // real 10ms
        cfg.maxIdleTime = 50.0
        cfg.maxLifetime = nil
        cfg.validateAfterIdle = nil
        cfg.breaker = nil
        let p = h.pool(cfg)
        try await p.open()
        let a = try await p.acquire()
        try await p.release(a)  // one idle connection
        #expect(p.stats().idle == 1)
        h.clock.advance(100.0)  // now logically past maxIdleTime
        var swept = false
        for _ in 0..<500 {  // up to ~5s
            if p.stats().closed >= 1 { swept = true; break }
            try await Task.sleep(nanoseconds: 10_000_000)
        }
        #expect(swept)  // the background maintenance task ran and evicted the stale connection
        await p.close()
        #expect(p.isClosed)
    }

    @Test func defaultOptionsAndWarmupFailure() async throws {
        let h = AsyncHarness()
        let p = try AsyncConnectionPool(factory: h.factory(), config: plain(2))
        #expect(p.name == "pool")
        let a = try await p.acquire()
        try await p.release(a)

        let h2 = AsyncHarness()
        h2.fac.failNextCreates(100)
        var cfg = PoolConfig(minSize: 1)
        cfg.retry = .noRetry()
        cfg.maintenanceInterval = nil
        cfg.breaker = nil
        let p2 = h2.pool(cfg)
        try await p2.open()
        #expect(p2.stats().idle == 0)
    }

    @Test func cancelledCreateFreesSlot() async throws {
        let h = AsyncHarness.withSystemClock()
        h.fac.setCreateDelayMs(1000)
        let p = h.pool(plain(1))
        let acq = Task { try await p.acquire(.infinite) }
        try await Task.sleep(nanoseconds: 20_000_000)
        acq.cancel()
        _ = try? await acq.value
        try await Task.sleep(nanoseconds: 50_000_000)
        #expect(p.stats().size == 0)
        h.fac.setCreateDelayMs(0)
        let a = try await p.acquire()
        try await p.release(a)
    }

    @Test func cancelledBorrowReturnsConnection() async throws {
        let h = AsyncHarness.withSystemClock()
        var cfg = plain(1)
        cfg.validateAfterIdle = 0.0  // always validate on checkout
        cfg.maxLifetime = nil
        cfg.maxIdleTime = nil
        let p = h.pool(cfg)
        let a = try await p.acquire()
        try await p.release(a)
        h.fac.setValidateDelayMs(1000)
        let acq = Task { try await p.acquire(.infinite) }
        try await Task.sleep(nanoseconds: 20_000_000)
        acq.cancel()
        _ = try? await acq.value
        try await Task.sleep(nanoseconds: 50_000_000)
        #expect(p.stats().idle == 1)
        #expect(p.stats().inUse == 0)
    }

    @Test func waiterUnderMaxWaitersBlocksThenSucceeds() async throws {
        let h = AsyncHarness()
        var cfg = plain(1)
        cfg.maxWaiters = 5
        let p = h.pool(cfg)
        let a = try await p.acquire()
        let waiter = Task { try await p.acquire(.infinite) }
        try await Task.sleep(nanoseconds: 30_000_000)
        try await p.release(a)
        let got = try await waiter.value
        #expect(got.id == a.id)
        try await p.release(got)
    }

    @Test func rotationOnRelease() async throws {
        let h = AsyncHarness()
        var cfg = plain(5)
        cfg.maxUses = 1
        cfg.maxLifetime = nil
        let p = h.pool(cfg)
        let a = try await p.acquire()
        try await p.release(a)
        #expect(p.stats().closedByReason["max_uses"] == 1)
    }

    @Test func breakerAbortDoesNotTrip() async throws {
        let h = AsyncHarness()
        h.fac.failNextCreates(100)
        var cfg = PoolConfig()
        cfg.acquireTimeout = 0.05
        cfg.retry = RetryPolicy(maxAttempts: 5, baseDelay: 100.0, jitter: 0.0)
        cfg.maintenanceInterval = nil
        cfg.breaker = BreakerConfig(failureThreshold: 1)
        let p = h.pool(cfg)
        #expect(isTimeout(await captureError { try await p.acquire() }))
        #expect(p.stats().breakerState == "closed")
    }

    @Test func createLimitFromRemainingDeadline() async throws {
        let h = AsyncHarness.withSystemClock()
        var cfg = plain(2)
        cfg.createTimeout = nil
        cfg.acquireTimeout = 5.0
        let p = h.pool(cfg)
        let a = try await p.acquire(.of(5.0))
        try await p.release(a)
    }

    @Test func createWithNoLimitAtAll() async throws {
        let h = AsyncHarness.withSystemClock()
        var cfg = plain(2)
        cfg.createTimeout = nil
        let p = h.pool(cfg)
        let a = try await p.acquire(.infinite)
        try await p.release(a)
    }

    @Test func createTimeoutBoundByAcquireDeadlineIsTimeout() async throws {
        let h = AsyncHarness.withSystemClock()
        h.fac.setCreateDelayMs(1000)
        var cfg = plain(2)
        cfg.acquireTimeout = 0.02
        cfg.createTimeout = 10.0
        cfg.retry = .noRetry()
        let p = h.pool(cfg)
        #expect(isTimeout(await captureError { try await p.acquire() }))
    }

    @Test func createTimeoutThenBackoffThenFail() async throws {
        let h = AsyncHarness.withSystemClock()
        h.fac.setCreateDelayMs(1000)
        var cfg = plain(2)
        cfg.acquireTimeout = 5.0
        cfg.createTimeout = 0.02
        cfg.retry = RetryPolicy(maxAttempts: 2, baseDelay: 0.0)
        let p = h.pool(cfg)
        #expect(isConnectionCreate(await captureError { try await p.acquire() }))
        #expect(p.stats().createFailures >= 2)
    }

    @Test func createTimeoutThenBackoffHitsDeadline() async throws {
        let h = AsyncHarness.withSystemClock()
        h.fac.setCreateDelayMs(1000)
        var cfg = plain(2)
        cfg.acquireTimeout = 1.0
        cfg.createTimeout = 0.01
        cfg.retry = RetryPolicy(maxAttempts: 5, baseDelay: 100.0, jitter: 0.0)
        let p = h.pool(cfg)
        #expect(isTimeout(await captureError { try await p.acquire() }))
    }

    @Test func closeErrorIsLogged() async throws {
        let h = AsyncHarness()
        h.fac.setCloseErr(true)
        let p = h.pool(plain(5))
        let a = try await p.acquire()
        try await p.discard(a)
        #expect(p.stats().closed == 1)
    }

    @Test func closeDrainGivesUpAtDeadline() async throws {
        let h = AsyncHarness()
        let p = h.pool(plain(2))
        let a = try await p.acquire()
        await p.close(0.0)
        #expect(p.isClosed)
        try await p.release(a)
    }

    @Test func blockedWaiterWakesAsClosed() async throws {
        let h = AsyncHarness()
        let p = h.pool(plain(1))
        let a = try await p.acquire()
        let waiter = Task { () -> (any Error)? in
            await captureError { try await p.acquire(.infinite) }
        }
        try await Task.sleep(nanoseconds: 30_000_000)
        await p.close()
        let err = await waiter.value
        #expect(isClosed(err))
        try await p.release(a)
    }

    @Test func listenerReceivesEvents() async throws {
        let h = AsyncHarness()
        let rec = Recorder()
        let p = h.poolWith(plain(2), [rec])
        let a = try await p.acquire()
        try await p.release(a)
        #expect(rec.acquired == 1)
    }

    // MARK: - async withConnection

    @Test func asyncWithConnectionRunsAndReleases() async throws {
        let h = AsyncHarness()
        let p = h.pool(plain(2))
        let id = try await p.withConnection { $0.id }
        #expect(id >= 1)
        #expect(p.stats().released == 1)
    }

    @Test func asyncWithConnectionReleasesWhenBodyThrows() async throws {
        let h = AsyncHarness()
        let p = h.pool(plain(2))
        let err = await captureError {
            try await p.withConnection { _ -> Int in throw SampleError(message: "boom") }
        }
        #expect(err is SampleError)
        #expect(p.stats().released == 1)  // released despite the throw
    }

    // MARK: - async create failure with no limit at all

    @Test func asyncCreateFailsWithNoLimit() async throws {
        let h = AsyncHarness.withSystemClock()
        h.fac.failNextCreates(1)
        var cfg = plain(2)
        cfg.createTimeout = nil  // no create timeout …
        cfg.retry = .noRetry()
        let p = h.pool(cfg)
        // … and an infinite acquire deadline → createLimit is nil → the un-raced create path.
        #expect(isConnectionCreate(await captureError { try await p.acquire(.infinite) }))
    }

    // MARK: - async cancel of a borrow while the pool is closing

    @Test func asyncCancelBorrowWhileClosedFreesSlot() async throws {
        let h = AsyncHarness.withSystemClock()
        var cfg = plain(1)
        cfg.validateAfterIdle = 0.0  // always validate on checkout
        cfg.maxLifetime = nil
        cfg.maxIdleTime = nil
        let p = h.pool(cfg)
        let a = try await p.acquire()
        try await p.release(a)  // one idle connection
        h.fac.setValidateDelayMs(1000)  // next checkout stalls in validate
        let acq = Task { try await p.acquire(.infinite) }
        try await Task.sleep(nanoseconds: 20_000_000)
        await p.close()  // close while the borrow is mid-validation
        acq.cancel()
        _ = try? await acq.value
        try await Task.sleep(nanoseconds: 30_000_000)
        #expect(p.isClosed)
        #expect(p.stats().size == 0)
    }
}
