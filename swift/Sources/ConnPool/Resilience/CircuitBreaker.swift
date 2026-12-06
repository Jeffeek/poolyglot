import Foundation

/// The circuit breaker's state-machine position.
///
/// ```text
/// CLOSED --(N consecutive failures)--> OPEN --(recoveryTimeout)--> HALF_OPEN
///    ^                                   ^                              |
///    |                                   +------ any probe fails -------+
///    +------------ enough probes succeed ---------------------------------+
/// ```
///
/// The raw values are **wire values** identical across every poolyglot language. ``value`` is the
/// sibling languages' `as_str()`.
public enum BreakerState: String, Sendable, Hashable {
    /// Calls flow normally.
    case closed
    /// Calls are rejected to protect a failing backend.
    case open
    /// A limited number of probe calls are allowed to test recovery.
    case halfOpen = "half_open"

    /// The snake_case wire string for this state.
    public var value: String { rawValue }
}

/// Configuration for a ``CircuitBreaker``.
public struct BreakerConfig: Sendable, Equatable {
    /// Consecutive failures that trip the breaker.
    public var failureThreshold: UInt32
    /// Seconds to stay `open` before probing.
    public var recoveryTimeout: Double
    /// Concurrent probe calls allowed while `halfOpen`.
    public var halfOpenMaxCalls: UInt32
    /// Probe successes needed to close again.
    public var successThreshold: UInt32

    /// Builds a config; defaults match every sibling implementation (5 / 30 / 1 / 1).
    public init(
        failureThreshold: UInt32 = 5,
        recoveryTimeout: Double = 30.0,
        halfOpenMaxCalls: UInt32 = 1,
        successThreshold: UInt32 = 1
    ) {
        self.failureThreshold = failureThreshold
        self.recoveryTimeout = recoveryTimeout
        self.halfOpenMaxCalls = halfOpenMaxCalls
        self.successThreshold = successThreshold
    }

    /// Checks the configuration is well-formed.
    public func validate() throws {
        if failureThreshold < 1 || halfOpenMaxCalls < 1 || successThreshold < 1 {
            throw PoolError.config("breaker thresholds must be >= 1")
        }
        if recoveryTimeout < 0.0 {
            throw PoolError.config("breaker.recovery_timeout must be >= 0")
        }
    }
}

/// A callback invoked (outside the lock) whenever the breaker changes state.
public typealias OnStateChange = @Sendable (BreakerState, BreakerState) -> Void

/// A thread-safe circuit breaker. Usage: ``beforeCall()`` → do work → ``recordSuccess()`` /
/// ``recordFailure()`` / ``recordAbort()``.
public final class CircuitBreaker: @unchecked Sendable {
    private let cfg: BreakerConfig
    private let clock: any Clock
    private let onChange: OnStateChange?

    private let lock = NSLock()
    private var stateValue: BreakerState = .closed
    private var failures: UInt32 = 0
    private var openedAt: Double = 0.0
    private var probesInflight: UInt32 = 0
    private var probeSuccesses: UInt32 = 0

    /// Builds a breaker. `clock` defaults to ``SystemClock`` when `nil`.
    public init(config: BreakerConfig, clock: (any Clock)?, onStateChange: OnStateChange?) {
        self.cfg = config
        self.clock = clock ?? SystemClock()
        self.onChange = onStateChange
    }

    /// The current state, refreshing `open → halfOpen` if the recovery timeout elapsed.
    public func state() -> BreakerState {
        lock.lock()
        let transition = refreshLocked()
        let s = stateValue
        lock.unlock()
        emit(transition)
        return s
    }

    /// Throws ``PoolError/circuitOpen(retryAfter:)`` if the call must not be attempted.
    public func beforeCall() throws {
        var callErr: PoolError?
        lock.lock()
        let transition = refreshLocked()
        switch stateValue {
        case .open:
            // refresh already moved us out of OPEN once recovery elapsed, so wait > 0.
            let wait = max(0.0, cfg.recoveryTimeout - (clock.monotonic() - openedAt))
            callErr = .circuitOpen(retryAfter: wait)
        case .halfOpen:
            if probesInflight >= cfg.halfOpenMaxCalls {
                callErr = .circuitOpen(retryAfter: 0.0)
            } else {
                probesInflight += 1
            }
        case .closed:
            break
        }
        lock.unlock()
        emit(transition)
        if let e = callErr { throw e }
    }

    /// Records a successful call.
    public func recordSuccess() {
        var transition: (BreakerState, BreakerState)?
        lock.lock()
        switch stateValue {
        case .closed:
            failures = 0
        case .halfOpen:
            probesInflight = probesInflight > 0 ? probesInflight - 1 : 0
            probeSuccesses += 1
            if probeSuccesses >= cfg.successThreshold {
                transition = setStateLocked(.closed)
            }
        case .open:
            break
        }
        lock.unlock()
        emit(transition)
    }

    /// Records a failed call.
    public func recordFailure() {
        var transition: (BreakerState, BreakerState)?
        lock.lock()
        switch stateValue {
        case .closed:
            failures += 1
            if failures >= cfg.failureThreshold {
                transition = setStateLocked(.open)
            }
        case .halfOpen:
            transition = setStateLocked(.open)
        case .open:
            // A late failure from a call started before tripping; ignore.
            break
        }
        lock.unlock()
        emit(transition)
    }

    /// Releases a half-open probe slot without counting it either way (the call was cancelled or
    /// timed out before the backend answered).
    public func recordAbort() {
        lock.lock()
        if stateValue == .halfOpen {
            probesInflight = probesInflight > 0 ? probesInflight - 1 : 0
        }
        lock.unlock()
    }

    /// Forces the breaker back to `closed`.
    public func reset() {
        lock.lock()
        let transition = setStateLocked(.closed)
        lock.unlock()
        emit(transition)
    }

    // -- internals (call with the lock held) --------------------------------

    private func refreshLocked() -> (BreakerState, BreakerState)? {
        if stateValue == .open, clock.monotonic() - openedAt >= cfg.recoveryTimeout {
            return setStateLocked(.halfOpen)
        }
        return nil
    }

    private func setStateLocked(_ new: BreakerState) -> (BreakerState, BreakerState)? {
        let old = stateValue
        if old == new { return nil }
        stateValue = new
        failures = 0
        probesInflight = 0
        probeSuccesses = 0
        if new == .open {
            openedAt = clock.monotonic()
        }
        return (old, new)
    }

    private func emit(_ transition: (BreakerState, BreakerState)?) {
        // Fired after the lock is released so callbacks may safely re-enter the breaker.
        if let (old, new) = transition, let cb = onChange {
            cb(old, new)
        }
    }
}
