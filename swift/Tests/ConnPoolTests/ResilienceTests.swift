import Foundation
import Testing

@testable import ConnPool

@Suite struct ResilienceTests {
    private func breaker(_ cfg: BreakerConfig, _ clock: ManualClock) -> CircuitBreaker {
        CircuitBreaker(config: cfg, clock: clock, onStateChange: nil)
    }

    @Test func breakerWireValuesAndConfig() throws {
        #expect(BreakerState.closed.value == "closed")
        #expect(BreakerState.open.value == "open")
        #expect(BreakerState.halfOpen.value == "half_open")
        let c = BreakerConfig()
        #expect(c.failureThreshold == 5)
        #expect(c.recoveryTimeout == 30.0)
        #expect(c.halfOpenMaxCalls == 1)
        #expect(c.successThreshold == 1)
        try c.validate()
        #expect(throws: PoolError.self) {
            try BreakerConfig(failureThreshold: 0).validate()
        }
        #expect(throws: PoolError.self) {
            try BreakerConfig(recoveryTimeout: -1.0).validate()
        }
    }

    @Test func validateEachThresholdBranch() {
        for bad in [
            BreakerConfig(failureThreshold: 0),
            BreakerConfig(halfOpenMaxCalls: 0),
            BreakerConfig(successThreshold: 0),
        ] {
            #expect(throws: PoolError.self) { try bad.validate() }
        }
    }

    @Test func tripsAfterThresholdAndRecovers() throws {
        let clock = ManualClock(1000.0)
        let b = breaker(
            BreakerConfig(failureThreshold: 2, recoveryTimeout: 10.0), clock)
        #expect(b.state() == .closed)
        try b.beforeCall()
        b.recordFailure()
        #expect(b.state() == .closed)  // one failure, still closed
        try b.beforeCall()
        b.recordFailure()  // second -> trips
        #expect(b.state() == .open)
        // Open rejects with retry_after > 0.
        #expect(throws: PoolError.self) { try b.beforeCall() }
        // After recovery -> half-open, probe allowed, success closes.
        clock.advance(10.0)
        #expect(b.state() == .halfOpen)
        try b.beforeCall()
        b.recordSuccess()
        #expect(b.state() == .closed)
    }

    @Test func halfOpenLimitsProbesAndFailureReopens() throws {
        let clock = ManualClock(0.0)
        let changes = Box(0)
        let cfg = BreakerConfig(
            failureThreshold: 1, recoveryTimeout: 5.0, halfOpenMaxCalls: 1, successThreshold: 2)
        let b = CircuitBreaker(config: cfg, clock: clock, onStateChange: { _, _ in changes.bump() })
        try b.beforeCall()
        b.recordFailure()  // trip -> open
        clock.advance(5.0)
        try b.beforeCall()  // half-open, probe inflight
        // second concurrent probe rejected with retry_after 0
        #expect(throws: PoolError.self) { try b.beforeCall() }
        b.recordFailure()  // probe fails -> back to open
        #expect(b.state() == .open)
        clock.advance(5.0)
        try b.beforeCall()
        b.recordSuccess()  // 1/2, stays half-open
        #expect(b.state() == .halfOpen)
        try b.beforeCall()
        b.recordSuccess()  // 2/2 -> closed
        #expect(b.state() == .closed)
        #expect(changes.value >= 3)
    }

    @Test func abortReleasesProbeWithoutCounting() throws {
        let clock = ManualClock(0.0)
        let b = breaker(
            BreakerConfig(failureThreshold: 1, recoveryTimeout: 1.0), clock)
        try b.beforeCall()
        b.recordFailure()
        clock.advance(1.0)
        try b.beforeCall()  // half-open, probe inflight
        b.recordAbort()  // release slot, no count
        try b.beforeCall()  // a new probe allowed again
        b.recordSuccess()
        #expect(b.state() == .closed)
        b.recordAbort()  // abort in non-half-open is a no-op
    }

    @Test func resetAndLateEvents() throws {
        let clock = ManualClock(0.0)
        let b = breaker(BreakerConfig(), clock)
        b.recordSuccess()  // success in closed resets failures
        let b2 = breaker(BreakerConfig(failureThreshold: 1), clock)
        try b2.beforeCall()
        b2.recordFailure()  // open
        b2.recordFailure()  // ignored (still open)
        b2.recordSuccess()  // ignored
        #expect(b2.state() == .open)
        b2.reset()
        #expect(b2.state() == .closed)
        b2.reset()  // no-op (same state)
    }

    @Test func defaultsToSystemClockWhenNil() throws {
        let b = CircuitBreaker(config: BreakerConfig(), clock: nil, onStateChange: nil)
        #expect(b.state() == .closed)
        try b.beforeCall()
        b.recordSuccess()
    }

    @Test func retryDefaultsAndNoRetry() throws {
        let p = RetryPolicy()
        #expect(p.maxAttempts == 3)
        #expect(p.baseDelay == 0.1)
        #expect(p.maxDelay == 5.0)
        #expect(p.multiplier == 2.0)
        #expect(p.jitter == 0.5)
        #expect(p.retryOn == nil)
        #expect(RetryPolicy.noRetry().maxAttempts == 1)
        try p.validate()
    }

    @Test func retryValidateRules() {
        #expect(throws: PoolError.self) { try RetryPolicy(maxAttempts: 0).validate() }
        #expect(throws: PoolError.self) { try RetryPolicy(baseDelay: -1.0).validate() }
        #expect(throws: PoolError.self) { try RetryPolicy(multiplier: 0.5).validate() }
        #expect(throws: PoolError.self) { try RetryPolicy(jitter: 1.5).validate() }
    }

    @Test func retryShouldRetryPredicate() {
        #expect(RetryPolicy().shouldRetry(SampleError(message: "x")))
        let p = RetryPolicy().withRetryOn { ($0 as? SampleError)?.message == "retry" }
        #expect(p.shouldRetry(SampleError(message: "retry")))
        #expect(!p.shouldRetry(SampleError(message: "stop")))
    }

    @Test func retryDelayBackoffAndJitterBounds() {
        let rng = SystemRng(seed: 7)
        let p = RetryPolicy()
        for _ in 0..<1000 {
            let d = p.delay(failedAttempts: 1, rng: rng)
            #expect(d >= 0.05 && d <= 0.1)
        }
        let d2 = p.delay(failedAttempts: 2, rng: rng)
        #expect(d2 >= 0.1 && d2 <= 0.2)
        let capped = RetryPolicy(baseDelay: 10.0, maxDelay: 1.0, jitter: 0.0)
        #expect(capped.delay(failedAttempts: 5, rng: rng) == 1.0)
        let det = RetryPolicy(jitter: 0.0)
        #expect(det.delay(failedAttempts: 1, rng: rng) == 0.1)
    }

    @Test func retryDelayZeroBaseNeverNaN() {
        let rng = SystemRng(seed: 7)
        let p = RetryPolicy(baseDelay: 0.0, multiplier: 2.0)
        let d = p.delay(failedAttempts: 10_000, rng: rng)
        #expect(d.isFinite)
        #expect(d == 0.0)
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

/// A tiny thread-safe counter for the breaker callback.
final class Box: @unchecked Sendable {
    private let lock = NSLock()
    private var v: Int
    init(_ v: Int) { self.v = v }
    func bump() { lock.lock(); v += 1; lock.unlock() }
    var value: Int { lock.lock(); defer { lock.unlock() }; return v }
}
