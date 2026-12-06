import Foundation
import Testing

@testable import ConnPool

/// Targeted tests for paths the main suites don't exercise (the `withConnection` helpers, a
/// few create/close/cancel edges). Kept separate so the main suites stay a direct mirror of the
/// sibling ports.
@Suite struct CoverageGapTests {
    private func plain(_ maxSize: Int) -> PoolConfig {
        var c = PoolConfig(maxSize: maxSize)
        c.maintenanceInterval = nil
        c.breaker = nil
        return c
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

    // MARK: - async registry withConnection throwing body

    @Test func asyncRegistryWithConnectionReleasesWhenBodyThrows() async throws {
        let h = AsyncHarness()
        let fac = h.fac
        var cfg = plain(2)
        cfg.maintenanceInterval = nil
        cfg.breaker = nil
        let reg = AsyncPoolRegistry<String, AsyncTestFactory>(
            factoryFor: { _ in AsyncTestFactory(fac) },
            config: cfg,
            clock: h.clock)
        let err = await captureError {
            _ = try await reg.withConnection("a") { _ -> Int in throw SampleError(message: "x") }
        }
        #expect(err is SampleError)
        let p = try reg.pool("a")
        #expect(p.stats().released == 1)
        await reg.close()
    }

    // MARK: - AsyncCondition: wake before the continuation is attached

    @Test func asyncConditionWakeBeforeAttachResumesImmediately() async {
        let cond = AsyncCondition()
        let w = cond.prepareWait()
        cond.notifyAll()  // wakes the waiter before anyone awaits it
        // attach() now sees `done == true` and resumes the continuation at once (no hang).
        await cond.wait(w, timeoutSeconds: nil)
    }
}
