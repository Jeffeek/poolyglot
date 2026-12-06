/// The per-call acquire timeout. One of three things:
///
/// - ``unset`` — use the pool's configured `acquireTimeout` default.
/// - ``infinite`` — wait forever.
/// - ``of(_:)`` — wait that many seconds (`0.0` = don't wait).
public enum Timeout: Sendable, Equatable {
    /// Use the configured default (`config.acquireTimeout`).
    case unset
    /// Wait forever.
    case infinite
    /// Wait this many seconds (`0.0` = don't wait).
    case of(Double)

    /// Maps `nil` → ``infinite`` and `.some(s)` → ``of(_:)``.
    public static func from(_ seconds: Double?) -> Timeout {
        switch seconds {
        case .none: return .infinite
        case let .some(s): return .of(s)
        }
    }

    /// Resolves this timeout against a default (`nil` = forever) at time `now`, returning the
    /// absolute deadline (`nil` = no deadline / wait forever).
    func computeDeadline(default def: Double?, now: Double) -> Double? {
        switch self {
        case .unset: return def.map { now + $0 }
        case .infinite: return nil
        case let .of(s): return now + s
        }
    }
}

/// Seconds left until `deadline` (`nil` = no deadline).
func remaining(_ deadline: Double?, now: Double) -> Double? {
    deadline.map { $0 - now }
}
