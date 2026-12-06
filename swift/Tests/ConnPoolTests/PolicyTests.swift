import Testing

@testable import ConnPool

@Suite struct PolicyTests {
    @Test func idleStrategyWireValues() {
        #expect(IdleStrategy.lifo.value == "lifo")
        #expect(IdleStrategy.fifo.value == "fifo")
    }

    @Test func defaultsMatchSpec() throws {
        let c = PoolConfig()
        #expect(c.minSize == 0)
        #expect(c.maxSize == 10)
        #expect(c.acquireTimeout == 30.0)
        #expect(c.createTimeout == 10.0)
        #expect(c.maxWaiters == nil)
        #expect(c.maxLifetime == 1800.0)
        #expect(c.lifetimeJitter == 0.1)
        #expect(c.maxIdleTime == 600.0)
        #expect(c.maxUses == nil)
        #expect(c.idleStrategy == .lifo)
        #expect(c.validateAfterIdle == 30.0)
        #expect(c.maintenanceInterval == 30.0)
        #expect(c.leakDetectionTimeout == nil)
        #expect(!c.validateIdle)
        #expect(c.breaker != nil)
        try c.validate()
    }

    @Test func validationRejectsBadValues() {
        func msg(_ build: () -> PoolConfig) -> String {
            do {
                try build().validate()
                return ""
            } catch let e as PoolError {
                return e.description
            } catch {
                return "\(error)"
            }
        }
        #expect(msg { PoolConfig(maxSize: 0) } == "max_size must be >= 1")
        #expect(msg { PoolConfig(minSize: 5, maxSize: 4) } == "min_size must be within [0, max_size]")
        #expect(msg { PoolConfig(acquireTimeout: -1.0) } == "acquire_timeout must be >= 0")
        #expect(msg { PoolConfig(createTimeout: 0.0) } == "create_timeout must be > 0 or None")
        #expect(msg { PoolConfig(maxLifetime: -2.0) } == "max_lifetime must be > 0 or None")
        #expect(msg { PoolConfig(validateAfterIdle: -1.0) } == "validate_after_idle must be >= 0 or None")
        #expect(msg { PoolConfig(lifetimeJitter: 1.5) } == "lifetime_jitter must be within [0, 1]")
        #expect(msg { PoolConfig(maxUses: 0) } == "max_uses must be >= 1 or None")
        #expect(throws: PoolError.self) {
            try PoolConfig(retry: RetryPolicy(maxAttempts: 0)).validate()
        }
        #expect(throws: PoolError.self) {
            try PoolConfig(breaker: BreakerConfig(failureThreshold: 0)).validate()
        }
    }

    @Test func noneValuedOptionalsAccepted() throws {
        try PoolConfig(
            acquireTimeout: nil, createTimeout: nil, maxLifetime: nil, maxIdleTime: nil,
            validateAfterIdle: nil, maintenanceInterval: nil, leakDetectionTimeout: nil,
            breaker: nil
        ).validate()
    }

    // --- lifecycle rules ---

    private func cfg(_ build: (inout PoolConfig) -> Void = { _ in }) -> PoolConfig {
        var c = PoolConfig()
        build(&c)
        return c
    }

    @Test func newConnectionAppliesLifetimeJitter() {
        let rng = SystemRng(seed: 1)
        let c = cfg {
            $0.maxLifetime = 100.0
            $0.lifetimeJitter = 0.1
        }
        for _ in 0..<200 {
            let pc = Lifecycle.newConnection(raw: Conn(1), cfg: c, now: 1000.0, rng: rng)
            let exp = pc.expiresAt!
            #expect(exp >= 1090.0 && exp <= 1100.0)
        }
        let c2 = cfg { $0.maxLifetime = nil }
        #expect(Lifecycle.newConnection(raw: Conn(1), cfg: c2, now: 0.0, rng: rng).expiresAt == nil)
    }

    @Test func popIdleLifoAndFifo() {
        var v = [
            PooledConnection(raw: Conn(1), createdAt: 0.0, expiresAt: nil),
            PooledConnection(raw: Conn(2), createdAt: 0.0, expiresAt: nil),
        ]
        #expect(Lifecycle.popIdle(&v, strategy: .lifo)!.raw.id == 2)
        #expect(Lifecycle.popIdle(&v, strategy: .fifo)!.raw.id == 1)
        #expect(Lifecycle.popIdle(&v, strategy: .lifo) == nil)
    }

    @Test func rotationReasonChecksExpiryThenUses() {
        let c = cfg { $0.maxUses = 3 }
        let pc = PooledConnection(raw: Conn(1), createdAt: 0.0, expiresAt: 50.0)
        #expect(Lifecycle.rotationReason(pc, cfg: c, now: 40.0) == nil)
        #expect(Lifecycle.rotationReason(pc, cfg: c, now: 50.0) == .expired)
        let pc2 = PooledConnection(raw: Conn(2), createdAt: 0.0, expiresAt: 100.0)
        pc2.useCountValue = 3
        #expect(Lifecycle.rotationReason(pc2, cfg: c, now: 40.0) == .maxUses)
        pc.expiresAt = nil
        let c2 = cfg { $0.maxUses = nil }
        #expect(Lifecycle.rotationReason(pc, cfg: c2, now: 9999.0) == nil)
    }

    @Test func idleAndValidationThresholds() {
        let c = cfg {
            $0.maxIdleTime = 10.0
            $0.validateAfterIdle = 5.0
        }
        let pc = PooledConnection(raw: Conn(1), createdAt: 0.0, expiresAt: nil)
        #expect(!Lifecycle.idleTooLong(pc, cfg: c, now: 9.0))
        #expect(Lifecycle.idleTooLong(pc, cfg: c, now: 10.0))
        #expect(!Lifecycle.needsValidation(pc, cfg: c, now: 4.0))
        #expect(Lifecycle.needsValidation(pc, cfg: c, now: 5.0))
        let c2 = cfg {
            $0.maxIdleTime = nil
            $0.validateAfterIdle = nil
        }
        #expect(!Lifecycle.idleTooLong(pc, cfg: c2, now: 1e9))
        #expect(!Lifecycle.needsValidation(pc, cfg: c2, now: 1e9))
    }

    @Test func borrowReasonPrecedence() {
        let c = cfg {
            $0.maxIdleTime = 10.0
            $0.maxUses = 1
        }
        let pc = PooledConnection(raw: Conn(1), createdAt: 0.0, expiresAt: nil)
        pc.useCountValue = 1
        #expect(Lifecycle.borrowReason(pc, cfg: c, now: 100.0) == .maxUses)
        let pc2 = PooledConnection(raw: Conn(2), createdAt: 0.0, expiresAt: nil)
        #expect(Lifecycle.borrowReason(pc2, cfg: c, now: 20.0) == .idle)
        #expect(Lifecycle.borrowReason(pc2, cfg: c, now: 1.0) == nil)
    }

    @Test func sweepEvictsRotationAlwaysAndIdleAboveMin() {
        let c = cfg {
            $0.minSize = 1
            $0.maxIdleTime = 10.0
            $0.maxLifetime = 100.0
        }
        let expired = PooledConnection(raw: Conn(0), createdAt: 0.0, expiresAt: 1.0)
        let idleA = PooledConnection(raw: Conn(1), createdAt: 0.0, expiresAt: 1000.0)
        let idleB = PooledConnection(raw: Conn(2), createdAt: 0.0, expiresAt: 1000.0)
        let (keep, doomed) = Lifecycle.sweep([expired, idleA, idleB], totalSize: 3, cfg: c, now: 50.0)
        let reasons = doomed.map { $0.1 }
        #expect(reasons.contains(.expired))
        #expect(reasons.contains(.idle))
        #expect(keep.count == 1)
        #expect(doomed.count == 2)
    }
}
