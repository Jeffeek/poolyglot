import Foundation
import Testing

@testable import ConnPool

@Suite struct CoreTests {
    @Test func errorMessagesMatchWireFormat() {
        #expect(PoolError.config("bad").description == "bad")
        #expect(PoolError.closed("x").description == "x")
        #expect(PoolError.timeout("t").description == "t")
        #expect(PoolError.exhausted("e").description == "e")
        #expect(PoolError.invalidRelease("i").description == "i")
        #expect(PoolError.circuitOpen(retryAfter: 2.34).description
            == "circuit breaker is open; retry in ~2.3s")
        let cc = PoolError.connectionCreate(message: "nope", source: nil)
        #expect(cc.description == "nope")
        #expect(cc.sourceError == nil)
    }

    @Test func connectionCreateExposesSource() {
        let inner = SampleError(message: "boom")
        let err = PoolError.connectionCreate(message: "could not create", source: inner)
        #expect((err.sourceError as? SampleError)?.message == "boom")
        #expect(PoolError.timeout("t").sourceError == nil)
    }

    @Test func systemClockAdvancesAndSleeps() {
        let c = SystemClock()
        let t0 = c.monotonic()
        #expect(t0 >= 0.0)
        c.sleep(0.0)  // no-op branch
        c.sleep(-1.0)  // no-op branch
        c.sleep(0.01)
        #expect(c.monotonic() >= t0)
    }

    @Test func manualClockIsControllable() {
        let c = ManualClock(1000.0)
        #expect(c.monotonic() == 1000.0)
        c.advance(5.0)
        #expect(c.monotonic() == 1005.0)
        c.sleep(2.5)
        #expect(c.monotonic() == 1007.5)
    }

    @Test func systemClockSleepAsync() async {
        let s = SystemClock()
        await s.sleepAsync(0.0)  // no-op branch
        await s.sleepAsync(0.01)  // real timer branch
        let m = ManualClock(0.0)
        await m.sleepAsync(5.0)  // advances logical time
        #expect(m.monotonic() == 5.0)
    }

    @Test func closeReasonWireValues() {
        #expect(CloseReason.expired.value == "expired")
        #expect(CloseReason.maxUses.value == "max_uses")
        #expect(CloseReason.idle.value == "idle")
        #expect(CloseReason.unhealthy.value == "unhealthy")
        #expect(CloseReason.error.value == "error")
        #expect(CloseReason.resetFailed.value == "reset_failed")
        #expect(CloseReason.discarded.value == "discarded")
        #expect(CloseReason.poolClosed.value == "pool_closed")
    }

    @Test func pooledConnectionLifecycle() {
        let raw = Conn(7)
        let c = PooledConnection(raw: raw, createdAt: 100.0, expiresAt: 150.0)
        #expect(c.raw === raw)
        #expect(c.id >= 1)
        #expect(c.useCount == 0)
        #expect(c.createdAt == 100.0)
        #expect(c.age(110.0) == 10.0)
        #expect(c.idleTime(105.0) == 5.0)  // last_returned defaults to created_at
        #expect(c.holdTime(105.0) == 0.0)  // not checked out

        c.markCheckedOut(120.0)
        #expect(c.useCount == 1)
        #expect(c.holdTime(130.0) == 10.0)

        c.markReturned(140.0)
        #expect(c.holdTime(150.0) == 0.0)
        #expect(c.idleTime(145.0) == 5.0)
        #expect(c.describe.hasPrefix("<PooledConnection #"))
    }

    @Test func idsAreDistinctAndMonotonic() {
        let a = PooledConnection(raw: Conn(1), createdAt: 0.0, expiresAt: nil)
        let b = PooledConnection(raw: Conn(2), createdAt: 0.0, expiresAt: nil)
        #expect(b.id > a.id)
        let c = PooledConnection(raw: Conn(3), createdAt: 10.0, expiresAt: nil)
        c.lastReturnedAt = nil
        #expect(c.idleTime(25.0) == 15.0)
    }

    @Test func timeoutFromOptionAndDeadline() {
        #expect(Timeout.from(nil) == .infinite)
        #expect(Timeout.from(3.0) == .of(3.0))
        #expect(Timeout.unset.computeDeadline(default: 30.0, now: 100.0) == 130.0)
        #expect(Timeout.unset.computeDeadline(default: nil, now: 100.0) == nil)
        #expect(Timeout.infinite.computeDeadline(default: 30.0, now: 100.0) == nil)
        #expect(Timeout.of(5.0).computeDeadline(default: nil, now: 100.0) == 105.0)
        #expect(Timeout.of(0.0).computeDeadline(default: 30.0, now: 100.0) == 100.0)
        #expect(remaining(nil, now: 100.0) == nil)
        #expect(remaining(130.0, now: 100.0) == 30.0)
        #expect(remaining(100.0, now: 130.0) == -30.0)
    }

    @Test func rngValuesInUnitIntervalAndDeterministic() {
        let rng = SystemRng(seed: 42)
        for _ in 0..<10_000 {
            let v = rng.nextDouble()
            #expect(v >= 0.0 && v < 1.0)
        }
        let a = SystemRng(seed: 123)
        let b = SystemRng(seed: 123)
        for _ in 0..<100 {
            #expect(a.nextDouble() == b.nextDouble())
        }
        let c = SystemRng(seed: 124)
        #expect(a.nextDouble() != c.nextDouble())
        // Process-seeded constructor runs.
        _ = SystemRng().nextDouble()
    }
}
