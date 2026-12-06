import Foundation

@testable import ConnPool

/// A cheap connection handle: identity is the object reference (the pool tracks by reference
/// identity). `id` mirrors the sibling ports' value-identity id for assertions.
final class Conn: @unchecked Sendable {
    let id: UInt64
    init(_ id: UInt64) { self.id = id }
}

/// Shared, mutable factory behavior so tests can steer create/validate/reset/close outcomes.
final class FactoryState: @unchecked Sendable {
    private let lock = NSLock()
    private var nextId: UInt64 = 1
    private(set) var created: UInt64 = 0
    private var closedIdsValue: [UInt64] = []
    private var resetIds: [UInt64] = []
    private var validatedIds: [UInt64] = []
    private var validateOk = true
    private var resetOk = true
    private var fatal = false
    private var failCreates: UInt64 = 0
    private var forcedId: UInt64?
    private var forcedConn: Conn?
    // Async-only delay knobs (milliseconds).
    private var createDelayMs: UInt64 = 0
    private var validateDelayMs: UInt64 = 0
    private var closeDelayMs: UInt64 = 0
    private var closeErr = false

    func setValidateOk(_ ok: Bool) { withLock { validateOk = ok } }
    func setResetOk(_ ok: Bool) { withLock { resetOk = ok } }
    func setFatal(_ f: Bool) { withLock { fatal = f } }
    func failNextCreates(_ n: UInt64) { withLock { failCreates = n } }
    func forceId(_ id: UInt64?) { withLock { forcedId = id } }
    func setCreateDelayMs(_ ms: UInt64) { withLock { createDelayMs = ms } }
    func setValidateDelayMs(_ ms: UInt64) { withLock { validateDelayMs = ms } }
    func setCloseDelayMs(_ ms: UInt64) { withLock { closeDelayMs = ms } }
    func setCloseErr(_ e: Bool) { withLock { closeErr = e } }
    func closedIds() -> [UInt64] { withLock { closedIdsValue } }
    func createdCount() -> UInt64 { withLock { created } }

    private func withLock<R>(_ body: () -> R) -> R {
        lock.lock()
        defer { lock.unlock() }
        return body()
    }

    // -- factory operations (shared by the sync and async wrappers) --

    struct CreateFailed: Error {}
    struct ResetFailed: Error {}
    struct CloseFailed: Error {}

    /// The configured create delay in ms (0 = none). The caller applies it (sync sleeps, async
    /// awaits) before committing the create.
    func createDelay() -> UInt64 { withLock { createDelayMs } }

    /// Commits a create: throws if this create should fail, else bumps `created` and returns a new
    /// connection (honoring a forced id).
    func finishCreate() throws -> Conn {
        lock.lock()
        defer { lock.unlock() }
        if failCreates > 0 {
            failCreates -= 1
            throw CreateFailed()
        }
        created += 1
        // A forced id returns the SAME object every time, so the pool's reference-identity dedup
        // sees a factory handing back an already-managed connection (the duplicate-rejection test).
        if let fid = forcedId {
            if let existing = forcedConn { return existing }
            let c = Conn(fid)
            forcedConn = c
            return c
        }
        let id = { let v = nextId; nextId += 1; return v }()
        return Conn(id)
    }

    func validateDelay() -> UInt64 { withLock { validateDelayMs } }
    func recordValidate(_ id: UInt64) -> Bool {
        withLock {
            validatedIds.append(id)
            return validateOk
        }
    }

    func doReset(_ id: UInt64) throws {
        let ok = withLock { () -> Bool in
            resetIds.append(id)
            return resetOk
        }
        if !ok { throw ResetFailed() }
    }

    func closeDelay() -> UInt64 { withLock { closeDelayMs } }
    func doClose(_ id: UInt64) throws {
        let err = withLock { () -> Bool in
            closedIdsValue.append(id)
            return closeErr
        }
        if err { throw CloseFailed() }
    }

    func isFatal() -> Bool { withLock { fatal } }
}

/// A listener that records every event for assertions.
final class Recorder: PoolListener, @unchecked Sendable {
    typealias Connection = Conn
    private let lock = NSLock()
    private(set) var created = 0
    private(set) var closed = 0
    private(set) var createFailed = 0
    private(set) var acquired = 0
    private(set) var released = 0
    private(set) var timeouts = 0
    private(set) var leaks = 0
    private(set) var breakerChanges: [(BreakerState, BreakerState)] = []

    func onConnectionCreated(_ conn: PooledConnection<Conn>, duration: Double) { bump { created += 1 } }
    func onConnectionClosed(_ conn: PooledConnection<Conn>, reason: CloseReason) { bump { closed += 1 } }
    func onCreateFailed(_ error: any Error) { bump { createFailed += 1 } }
    func onAcquired(_ conn: PooledConnection<Conn>, waitTime: Double) { bump { acquired += 1 } }
    func onReleased(_ conn: PooledConnection<Conn>, holdTime: Double) { bump { released += 1 } }
    func onAcquireTimeout(_ waited: Double) { bump { timeouts += 1 } }
    func onConnectionLeak(_ conn: PooledConnection<Conn>, heldFor: Double) { bump { leaks += 1 } }
    func onBreakerStateChange(_ old: BreakerState, _ new: BreakerState) {
        bump { breakerChanges.append((old, new)) }
    }

    func breakerChangeCount() -> Int { lock.lock(); defer { lock.unlock() }; return breakerChanges.count }
    func leakCount() -> Int { lock.lock(); defer { lock.unlock() }; return leaks }
    func createdCount() -> Int { lock.lock(); defer { lock.unlock() }; return created }
    func closedCount() -> Int { lock.lock(); defer { lock.unlock() }; return closed }

    private func bump(_ body: () -> Void) { lock.lock(); body(); lock.unlock() }
}

/// A plain error for `releaseWithError` tests.
struct SampleError: Error { let message: String }
