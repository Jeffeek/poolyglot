import Foundation

@testable import ConnPool

/// An ``AsyncConnectionFactory`` over a shared ``FactoryState`` (reuses the sync fakes, honoring
/// the async delay knobs).
final class AsyncTestFactory: AsyncConnectionFactory, @unchecked Sendable {
    typealias Connection = Conn
    let state: FactoryState
    init(_ state: FactoryState) { self.state = state }

    func create() async throws -> Conn {
        let delay = state.createDelay()
        if delay > 0 {
            try? await Task.sleep(nanoseconds: delay * 1_000_000)
        }
        return try state.finishCreate()
    }

    func validate(_ conn: Conn) async -> Bool {
        let delay = state.validateDelay()
        if delay > 0 {
            try? await Task.sleep(nanoseconds: delay * 1_000_000)
        }
        return state.recordValidate(conn.id)
    }

    func reset(_ conn: Conn) async throws {
        try state.doReset(conn.id)
    }

    func close(_ conn: Conn) async throws {
        let delay = state.closeDelay()
        if delay > 0 {
            try? await Task.sleep(nanoseconds: delay * 1_000_000)
        }
        try state.doClose(conn.id)
    }

    func isFatalError(_ err: any Error) -> Bool {
        state.isFatal()
    }
}

/// Wires an async pool to a controllable clock and shared factory state.
final class AsyncHarness: @unchecked Sendable {
    let clock: ManualClock
    let fac: FactoryState
    private let system: Bool

    init(systemClock: Bool = false) {
        self.clock = ManualClock(1000.0)
        self.fac = FactoryState()
        self.system = systemClock
    }

    static func withSystemClock() -> AsyncHarness { AsyncHarness(systemClock: true) }

    func factory() -> AsyncTestFactory { AsyncTestFactory(fac) }

    private func options(_ listeners: [any PoolListener<Conn>]) -> PoolOptions<Conn> {
        PoolOptions(
            name: "test",
            clock: system ? SystemClock() : clock,
            rng: SystemRng(seed: 1),
            listeners: listeners)
    }

    func pool(_ cfg: PoolConfig) -> AsyncConnectionPool<AsyncTestFactory> {
        try! AsyncConnectionPool(factory: factory(), config: cfg, options: options([]))
    }

    func poolWith(_ cfg: PoolConfig, _ listeners: [any PoolListener<Conn>]) -> AsyncConnectionPool<AsyncTestFactory> {
        try! AsyncConnectionPool(factory: factory(), config: cfg, options: options(listeners))
    }
}
