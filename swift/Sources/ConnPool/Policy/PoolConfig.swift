/// Which idle connection is reused first. The raw values are **wire values** identical across
/// every poolyglot language. ``value`` is the sibling languages' `as_str()`.
public enum IdleStrategy: String, Sendable, Hashable {
    /// Reuse the hottest connection; cold ones age out and get evicted.
    case lifo
    /// Reuse the oldest idle connection; spreads load / rotates evenly.
    case fifo

    /// The snake_case wire string for this strategy.
    public var value: String { rawValue }
}

/// An immutable, validated pool configuration. Build one from ``init()`` (all defaults), mutate
/// the value, then hand it to a pool — which re-validates it.
///
/// Defaults match every sibling implementation exactly.
public struct PoolConfig: Sendable {
    // --- sizing ---
    /// Minimum connections kept warm by `open()` and the maintenance pass.
    public var minSize: Int
    /// Hard cap on total connections (idle + in use + being created).
    public var maxSize: Int

    // --- timeouts (seconds; nil = no limit) ---
    /// Default wait in `acquire()`.
    public var acquireTimeout: Double?
    /// Enforced by the async pool only; blocking factories must enforce their own connect timeout.
    public var createTimeout: Double?
    /// Backpressure: cap callers blocked in `acquire()` (nil = unlimited; 0 = never wait when full).
    public var maxWaiters: Int?

    // --- rotation / recycling ---
    /// Retire connections after this age.
    public var maxLifetime: Double?
    /// Shave up to this fraction off each lifetime so a whole pool never expires at once.
    public var lifetimeJitter: Double
    /// Evict idle connections (down to `minSize`).
    public var maxIdleTime: Double?
    /// Retire after N checkouts.
    public var maxUses: UInt64?
    /// LIFO or FIFO idle reuse.
    public var idleStrategy: IdleStrategy

    // --- health ---
    /// Validate on checkout if idle >= this (0 = always, nil = never).
    public var validateAfterIdle: Double?
    /// Background sweep period (nil = off).
    public var maintenanceInterval: Double?
    /// Warn when a borrowed connection is held longer than this (nil = off); needs `open()`.
    public var leakDetectionTimeout: Double?
    /// Validate idle connections during the maintenance sweep and evict dead ones (needs `open()`).
    public var validateIdle: Bool

    // --- resilience ---
    /// Retry policy for `factory.create()`.
    public var retry: RetryPolicy
    /// Circuit breaker config (nil = off).
    public var breaker: BreakerConfig?

    /// Builds a config with every field defaulting to the shared poolyglot spec.
    public init(
        minSize: Int = 0,
        maxSize: Int = 10,
        acquireTimeout: Double? = 30.0,
        createTimeout: Double? = 10.0,
        maxWaiters: Int? = nil,
        maxLifetime: Double? = 1800.0,
        lifetimeJitter: Double = 0.1,
        maxIdleTime: Double? = 600.0,
        maxUses: UInt64? = nil,
        idleStrategy: IdleStrategy = .lifo,
        validateAfterIdle: Double? = 30.0,
        maintenanceInterval: Double? = 30.0,
        leakDetectionTimeout: Double? = nil,
        validateIdle: Bool = false,
        retry: RetryPolicy = RetryPolicy(),
        breaker: BreakerConfig? = BreakerConfig()
    ) {
        self.minSize = minSize
        self.maxSize = maxSize
        self.acquireTimeout = acquireTimeout
        self.createTimeout = createTimeout
        self.maxWaiters = maxWaiters
        self.maxLifetime = maxLifetime
        self.lifetimeJitter = lifetimeJitter
        self.maxIdleTime = maxIdleTime
        self.maxUses = maxUses
        self.idleStrategy = idleStrategy
        self.validateAfterIdle = validateAfterIdle
        self.maintenanceInterval = maintenanceInterval
        self.leakDetectionTimeout = leakDetectionTimeout
        self.validateIdle = validateIdle
        self.retry = retry
        self.breaker = breaker
    }

    /// Checks the config's invariants, throwing ``PoolError/config(_:)`` on the first violation.
    public func validate() throws {
        func need(_ ok: Bool, _ msg: String) throws {
            if !ok { throw PoolError.config(msg) }
        }

        try need(maxSize >= 1, "max_size must be >= 1")
        try need(minSize >= 0 && minSize <= maxSize, "min_size must be within [0, max_size]")
        try need(acquireTimeout.map { $0 >= 0.0 } ?? true, "acquire_timeout must be >= 0")
        for (value, name) in [
            (createTimeout, "create_timeout"),
            (maxLifetime, "max_lifetime"),
            (maxIdleTime, "max_idle_time"),
            (maintenanceInterval, "maintenance_interval"),
            (leakDetectionTimeout, "leak_detection_timeout"),
        ] {
            try need(value.map { $0 > 0.0 } ?? true, "\(name) must be > 0 or None")
        }
        try need(
            validateAfterIdle.map { $0 >= 0.0 } ?? true,
            "validate_after_idle must be >= 0 or None")
        try need(lifetimeJitter >= 0.0 && lifetimeJitter <= 1.0, "lifetime_jitter must be within [0, 1]")
        try need(maxUses.map { $0 >= 1 } ?? true, "max_uses must be >= 1 or None")
        if let m = maxWaiters {
            try need(m >= 0, "max_waiters must be >= 0 or None")
        }

        try retry.validate()
        try breaker?.validate()
    }
}
