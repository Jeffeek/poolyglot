import Foundation

@testable import ConnPool

/// A ``ConnectionFactory`` over a shared ``FactoryState``. `create`/`validate` can panic-free
/// fail per the state's knobs.
final class TestFactory: ConnectionFactory, @unchecked Sendable {
    typealias Connection = Conn
    let state: FactoryState
    init(_ state: FactoryState) { self.state = state }

    func create() throws -> Conn {
        let delay = state.createDelay()
        if delay > 0 { Thread.sleep(forTimeInterval: Double(delay) / 1000.0) }
        return try state.finishCreate()
    }

    func validate(_ conn: Conn) -> Bool {
        state.recordValidate(conn.id)
    }

    func reset(_ conn: Conn) throws {
        try state.doReset(conn.id)
    }

    func close(_ conn: Conn) throws {
        try state.doClose(conn.id)
    }

    func isFatalError(_ err: any Error) -> Bool {
        state.isFatal()
    }
}

/// Wires a sync pool to a controllable clock, seeded RNG and shared factory state.
final class Harness: @unchecked Sendable {
    let clock: ManualClock
    let fac: FactoryState
    private let system: Bool

    init(systemClock: Bool = false) {
        self.clock = ManualClock(1000.0)
        self.fac = FactoryState()
        self.system = systemClock
    }

    func factory() -> TestFactory { TestFactory(fac) }

    private func options(_ listeners: [any PoolListener<Conn>]) -> PoolOptions<Conn> {
        PoolOptions(
            name: "test",
            clock: system ? SystemClock() : clock,
            rng: SystemRng(seed: 1),
            listeners: listeners)
    }

    func pool(_ cfg: PoolConfig) -> ConnectionPool<Conn> {
        try! ConnectionPool(factory: factory(), config: cfg, options: options([]))
    }

    func poolWith(_ cfg: PoolConfig, _ listeners: [any PoolListener<Conn>]) -> ConnectionPool<Conn> {
        try! ConnectionPool(factory: factory(), config: cfg, options: options(listeners))
    }
}
