/// The pure "functional core": every rule about *when a connection must go away*.
///
/// No locks, no I/O, no clocks of its own — just functions of `(connection, config, now)`. Both
/// the sync and async pools call these, so the rules live in exactly one place.
enum Lifecycle {
    /// Builds a connection wrapper, setting `expiresAt` from `maxLifetime` with per-connection
    /// jitter so a whole pool never expires at the same instant.
    static func newConnection<T: AnyObject>(
        raw: T, cfg: PoolConfig, now: Double, rng: any Rng
    ) -> PooledConnection<T> {
        let expiresAt = cfg.maxLifetime.map { life in
            now + life * (1.0 - cfg.lifetimeJitter * rng.nextDouble())
        }
        return PooledConnection(raw: raw, createdAt: now, expiresAt: expiresAt)
    }

    /// Pops one idle connection per the strategy (LIFO = hottest/last, FIFO = oldest/first),
    /// mutating `idle` in place. Returns `nil` when empty.
    static func popIdle<T: AnyObject>(
        _ idle: inout [PooledConnection<T>], strategy: IdleStrategy
    ) -> PooledConnection<T>? {
        if idle.isEmpty { return nil }
        switch strategy {
        case .lifo: return idle.removeLast()
        case .fifo: return idle.removeFirst()
        }
    }

    /// Connections that must be retired no matter what (lifetime / use-count rotation).
    static func rotationReason<T: AnyObject>(
        _ c: PooledConnection<T>, cfg: PoolConfig, now: Double
    ) -> CloseReason? {
        if let exp = c.expiresAt, now >= exp {
            return .expired
        }
        if let max = cfg.maxUses, c.useCountValue >= max {
            return .maxUses
        }
        return nil
    }

    /// Whether the connection has sat idle at least `maxIdleTime`.
    static func idleTooLong<T: AnyObject>(
        _ c: PooledConnection<T>, cfg: PoolConfig, now: Double
    ) -> Bool {
        if let limit = cfg.maxIdleTime { return c.idleTime(now) >= limit }
        return false
    }

    /// Whether the connection should be validated before handing it out.
    static func needsValidation<T: AnyObject>(
        _ c: PooledConnection<T>, cfg: PoolConfig, now: Double
    ) -> Bool {
        if let limit = cfg.validateAfterIdle { return c.idleTime(now) >= limit }
        return false
    }

    /// The static checks applied to an idle connection about to be handed out (validation, which
    /// needs I/O, is done by the pool afterwards).
    static func borrowReason<T: AnyObject>(
        _ c: PooledConnection<T>, cfg: PoolConfig, now: Double
    ) -> CloseReason? {
        if let r = rotationReason(c, cfg: cfg, now: now) { return r }
        if idleTooLong(c, cfg: cfg, now: now) { return .idle }
        return nil
    }

    /// Splits idle connections into `(keep, doomed)`. Rotation victims always go; idle-timeout
    /// victims go only while the pool stays at or above `cfg.minSize`.
    static func sweep<T: AnyObject>(
        _ idle: [PooledConnection<T>], totalSize: Int, cfg: PoolConfig, now: Double
    ) -> (keep: [PooledConnection<T>], doomed: [(PooledConnection<T>, CloseReason)]) {
        var keep: [PooledConnection<T>] = []
        keep.reserveCapacity(idle.count)
        var doomed: [(PooledConnection<T>, CloseReason)] = []
        var remaining = totalSize
        for c in idle {
            var reason = rotationReason(c, cfg: cfg, now: now)
            if reason == nil, idleTooLong(c, cfg: cfg, now: now), remaining > cfg.minSize {
                reason = .idle
            }
            if let r = reason {
                doomed.append((c, r))
                remaining -= 1
            } else {
                keep.append(c)
            }
        }
        return (keep, doomed)
    }
}
