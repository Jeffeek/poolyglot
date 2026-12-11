import Foundation
import Testing

@testable import ConnPool

@Suite struct RegistryTests {
    private func registryConfig() -> PoolConfig {
        var c = PoolConfig()
        c.maintenanceInterval = nil
        c.breaker = nil
        return c
    }

    @Test func syncPoolCreatedOncePerKey() throws {
        let h = Harness()
        let fac = h.fac
        let clock = h.clock
        let reg = PoolRegistry<String, Conn>(
            factoryFor: { _ in TestFactory(fac) },
            config: registryConfig(),
            clock: clock,
            listeners: [Recorder()])
        let p1 = try reg.pool("a")
        let p2 = try reg.pool("a")
        #expect(p1 === p2)
        #expect(p1.name == "a")
        _ = try reg.pool("b")
        let id = try reg.withConnection("a") { $0.id }
        #expect(id >= 1)
    }

    @Test func syncCloseRejectsFurtherUse() throws {
        let h = Harness()
        let fac = h.fac
        let reg = PoolRegistry<String, Conn>(
            factoryFor: { _ in TestFactory(fac) },
            config: registryConfig(),
            clock: h.clock)
        let p = try reg.pool("a")
        reg.close()
        #expect(p.isClosed)
        #expect(throws: PoolError.self) { _ = try reg.pool("a") }
    }

    @Test func asyncPoolPerKeyAndWithConnection() async throws {
        let h = AsyncHarness()
        let fac = h.fac
        let reg = AsyncPoolRegistry<String, AsyncTestFactory>(
            factoryFor: { _ in AsyncTestFactory(fac) },
            config: registryConfig(),
            clock: h.clock,
            listeners: [Recorder()])
        let a1 = try reg.pool("a")
        let a2 = try reg.pool("a")
        #expect(a1 === a2)
        #expect(a1.name == "a")
        _ = try reg.pool("b")
        let id = try await reg.withConnection("a") { $0.id }
        #expect(id >= 1)
    }

    @Test func asyncCloseRejectsFurtherUse() async throws {
        let h = AsyncHarness()
        let fac = h.fac
        let reg = AsyncPoolRegistry<String, AsyncTestFactory>(
            factoryFor: { _ in AsyncTestFactory(fac) },
            config: registryConfig(),
            clock: h.clock)
        let p = try reg.pool("a")
        await reg.close()
        #expect(p.isClosed)
        #expect(throws: PoolError.self) { _ = try reg.pool("a") }
        let err = await captureError { _ = try await reg.withConnection("a") { _ in () } }
        #expect(err is PoolError)
    }

    // MARK: - async registry withConnection throwing body

    @Test func asyncRegistryWithConnectionReleasesWhenBodyThrows() async throws {
        let h = AsyncHarness()
        let fac = h.fac
        var cfg = PoolConfig(maxSize: 2)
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
}

/// The real guard that Swift stays a drop-in replacement: every wire string and every default
/// equals the shared poolyglot spec.
@Suite struct ParityTests {
    @Test func statsDictionaryKeysAndWireValues() {
        let collector = StatsCollector<Conn>()
        var g = StatsGauges(
            name: "p", maxSize: 10, size: 0, idle: 0, inUse: 0, waiting: 0, breakerState: "closed")
        let dict = collector.snapshot(g).toDictionary()
        let expected: Set<String> = [
            "name", "max_size", "size", "idle", "in_use", "waiting", "created", "create_failures",
            "acquired", "released", "timeouts", "closed", "leaks", "closed_by_reason",
            "avg_acquire_wait", "p50_acquire_wait", "p95_acquire_wait", "p99_acquire_wait",
            "avg_create_latency", "p50_create_latency", "p95_create_latency", "p99_create_latency",
            "breaker_state",
        ]
        #expect(Set(dict.keys) == expected)
        g.breakerState = nil
        #expect(collector.snapshot(g).toDictionary()["breaker_state"] == .null)
    }

    @Test func enumWireValuesMatchSpec() {
        #expect(CloseReason.expired.value == "expired")
        #expect(CloseReason.maxUses.value == "max_uses")
        #expect(CloseReason.idle.value == "idle")
        #expect(CloseReason.unhealthy.value == "unhealthy")
        #expect(CloseReason.error.value == "error")
        #expect(CloseReason.resetFailed.value == "reset_failed")
        #expect(CloseReason.discarded.value == "discarded")
        #expect(CloseReason.poolClosed.value == "pool_closed")
        #expect(BreakerState.closed.value == "closed")
        #expect(BreakerState.open.value == "open")
        #expect(BreakerState.halfOpen.value == "half_open")
        #expect(IdleStrategy.lifo.value == "lifo")
        #expect(IdleStrategy.fifo.value == "fifo")
    }

    @Test func defaultsMatchSpec() {
        let c = PoolConfig()
        #expect(c.minSize == 0)
        #expect(c.maxSize == 10)
        #expect(c.acquireTimeout == 30.0)
        #expect(c.createTimeout == 10.0)
        #expect(c.maxLifetime == 1800.0)
        #expect(c.lifetimeJitter == 0.1)
        #expect(c.maxIdleTime == 600.0)
        #expect(c.idleStrategy == .lifo)
        #expect(c.validateAfterIdle == 30.0)
        #expect(c.maintenanceInterval == 30.0)
        let r = RetryPolicy()
        #expect(r.maxAttempts == 3)
        #expect(r.baseDelay == 0.1)
        #expect(r.maxDelay == 5.0)
        #expect(r.multiplier == 2.0)
        #expect(r.jitter == 0.5)
        let b = BreakerConfig()
        #expect(b.failureThreshold == 5)
        #expect(b.recoveryTimeout == 30.0)
        #expect(b.halfOpenMaxCalls == 1)
        #expect(b.successThreshold == 1)
        #expect(ConnPool.version == "1.0.20")
    }
}
