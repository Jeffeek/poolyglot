/// Options for constructing a pool. All fields are optional.
public struct PoolOptions<Connection: AnyObject>: Sendable {
    /// Pool name (defaults to `"pool"`).
    public var name: String?
    /// Time source (defaults to ``SystemClock``).
    public var clock: (any Clock)?
    /// Jitter RNG (defaults to ``SystemRng``).
    public var rng: (any Rng)?
    /// Listeners added in addition to the built-in stats collector.
    public var listeners: [any PoolListener<Connection>]

    /// Builds options; every field is optional and falls back to the pool's default.
    public init(
        name: String? = nil,
        clock: (any Clock)? = nil,
        rng: (any Rng)? = nil,
        listeners: [any PoolListener<Connection>] = []
    ) {
        self.name = name
        self.clock = clock
        self.rng = rng
        self.listeners = listeners
    }
}
