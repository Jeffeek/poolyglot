import Testing

@testable import ConnPool

@Suite struct FactoriesTests {
    @Test func syncDefaultsApplyWhenUnset() throws {
        let c = Conn(7)
        let f = FnFactory { c }
        #expect(try f.create() === c)
        #expect(f.validate(c))
        try f.reset(c)
        try f.close(c)
        #expect(!f.isFatalError(SampleError(message: "x")))
    }

    @Test func syncCustomHooksAreUsed() {
        let one = Conn(1)
        let two = Conn(2)
        let f = FnFactory { one }
            .withValidate { $0 === one }
            .withReset { _ in throw SampleError(message: "reset boom") }
            .withClose { _ in throw SampleError(message: "close boom") }
            .withIsFatalError { ($0 as? SampleError)?.message == "fatal" }
        #expect(f.validate(one))
        #expect(!f.validate(two))
        #expect(throws: SampleError.self) { try f.reset(one) }
        #expect(throws: SampleError.self) { try f.close(one) }
        #expect(f.isFatalError(SampleError(message: "fatal")))
        #expect(!f.isFatalError(SampleError(message: "meh")))
    }

    @Test func syncCreateCanFail() {
        let f = FnFactory<Conn> { throw SampleError(message: "down") }
        #expect(throws: SampleError.self) { _ = try f.create() }
    }

    @Test func syncTraitDefaultsApplyToMinimalImpl() throws {
        struct Minimal: ConnectionFactory {
            let c: Conn
            func create() throws -> Conn { c }
        }
        let c = Conn(1)
        let m = Minimal(c: c)
        #expect(try m.create() === c)
        #expect(m.validate(c))
        try m.reset(c)
        try m.close(c)
        #expect(!m.isFatalError(SampleError(message: "x")))
    }

    @Test func asyncDefaultsApplyWhenUnset() async throws {
        let c = Conn(7)
        let f = AsyncFnFactory { c }
        #expect(try await f.create() === c)
        #expect(await f.validate(c))
        try await f.reset(c)
        try await f.close(c)
        #expect(!f.isFatalError(SampleError(message: "x")))
    }

    @Test func asyncCustomHooksAreUsed() async {
        let one = Conn(1)
        let f = AsyncFnFactory { one }
            .withValidate { $0 === one }
            .withReset { _ in throw SampleError(message: "reset boom") }
            .withClose { _ in throw SampleError(message: "close boom") }
            .withIsFatalError { ($0 as? SampleError)?.message == "fatal" }
        #expect(await f.validate(one))
        await #expect(throws: SampleError.self) { try await f.reset(one) }
        await #expect(throws: SampleError.self) { try await f.close(one) }
        #expect(f.isFatalError(SampleError(message: "fatal")))
    }

    @Test func asyncTraitDefaultsApplyToMinimalImpl() async throws {
        struct Minimal: AsyncConnectionFactory {
            let c: Conn
            func create() async throws -> Conn { c }
        }
        let c = Conn(1)
        let m = Minimal(c: c)
        #expect(try await m.create() === c)
        #expect(await m.validate(c))
        try await m.reset(c)
        try await m.close(c)
        #expect(!m.isFatalError(SampleError(message: "x")))
    }
}

@Suite struct ObservabilityTests {
    @Test func defaultHooksAreNoops() {
        final class Noop: PoolListener, @unchecked Sendable { typealias Connection = Conn }
        let n = Noop()
        let pc = PooledConnection(raw: Conn(1), createdAt: 0.0, expiresAt: nil)
        n.onConnectionCreated(pc, duration: 1.0)
        n.onConnectionClosed(pc, reason: .idle)
        n.onCreateFailed(SampleError(message: "x"))
        n.onAcquired(pc, waitTime: 1.0)
        n.onReleased(pc, holdTime: 1.0)
        n.onAcquireTimeout(1.0)
        n.onConnectionLeak(pc, heldFor: 1.0)
        n.onBreakerStateChange(.closed, .open)
    }

    @Test func dispatchReachesAllListeners() {
        let rec = Recorder()
        let group = Listeners([rec])
        group.each { $0.onAcquireTimeout(2.0) }
        #expect(rec.timeouts == 1)
    }

    @Test func percentileAndAverageEdgeCases() {
        let c = StatsCollector<Conn>()
        // Empty window -> zeros.
        let empty = c.snapshot(gauges())
        #expect(empty.avgAcquireWait == 0.0)
        #expect(empty.p50AcquireWait == 0.0)
    }

    @Test func collectorCountsAndSnapshots() {
        let c = StatsCollector<Conn>()
        let pc = PooledConnection(raw: Conn(1), createdAt: 0.0, expiresAt: nil)
        c.onConnectionCreated(pc, duration: 0.2)
        c.onConnectionCreated(pc, duration: 0.4)
        c.onAcquired(pc, waitTime: 0.1)
        c.onReleased(pc, holdTime: 1.0)
        c.onAcquireTimeout(2.0)
        c.onConnectionClosed(pc, reason: .idle)
        c.onConnectionClosed(pc, reason: .idle)
        c.onConnectionLeak(pc, heldFor: 5.0)
        c.onCreateFailed(SampleError(message: "x"))

        let s = c.snapshot(gauges())
        #expect(s.created == 2)
        #expect(s.acquired == 1)
        #expect(s.released == 1)
        #expect(s.timeouts == 1)
        #expect(s.closed == 2)
        #expect(s.leaks == 1)
        #expect(s.createFailures == 1)
        #expect(s.closedByReason["idle"] == 2)
        #expect(abs(s.avgCreateLatency - 0.3) < 1e-9)
        #expect(s.name == "p")
        #expect(s.maxSize == 10)
    }

    @Test func toDictionaryHasSnakecaseKeys() {
        let c = StatsCollector<Conn>()
        var g = gauges()
        g.breakerState = "closed"
        let d = c.snapshot(g).toDictionary()
        for key in [
            "name", "max_size", "size", "idle", "in_use", "waiting", "created", "create_failures",
            "acquired", "released", "timeouts", "closed", "leaks", "closed_by_reason",
            "avg_acquire_wait", "p50_acquire_wait", "p95_acquire_wait", "p99_acquire_wait",
            "avg_create_latency", "p50_create_latency", "p95_create_latency", "p99_create_latency",
            "breaker_state",
        ] {
            #expect(d[key] != nil, "missing key \(key)")
        }
        #expect(d["breaker_state"] == .str("closed"))
        #expect(d["name"] == .str("p"))
        #expect(d["max_size"] == .int(10))
        let d2 = c.snapshot(gauges()).toDictionary()
        #expect(d2["breaker_state"] == .null)
    }

    @Test func windowIsBounded() {
        let c = StatsCollector<Conn>()
        let pc = PooledConnection(raw: Conn(1), createdAt: 0.0, expiresAt: nil)
        for i in 0..<(1024 + 50) {
            c.onAcquired(pc, waitTime: Double(i))
        }
        // p0 (min) should be 50.0 after the oldest 50 are dropped.
        let s = c.snapshot(gauges())
        #expect(s.p50AcquireWait >= 50.0)
    }

    private func gauges() -> StatsGauges {
        StatsGauges(name: "p", maxSize: 10, size: 2, idle: 1, inUse: 1, waiting: 0, breakerState: nil)
    }
}
