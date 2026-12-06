import Foundation

/// How to retry `factory.create()`: exponential backoff with jitter.
///
/// `jitter` in `[0, 1]`: `0` = deterministic delays, `1` = "full jitter" (uniform in
/// `[0, delay]`). `retryOn` narrows what is retryable (e.g. don't retry auth failures); `nil`
/// means retry everything.
public struct RetryPolicy: Sendable {
    /// Maximum attempts (including the first). `1` = no retries.
    public var maxAttempts: UInt32
    /// Base delay in seconds for the first retry.
    public var baseDelay: Double
    /// Upper bound on any single delay, in seconds.
    public var maxDelay: Double
    /// Exponential growth factor between attempts.
    public var multiplier: Double
    /// Jitter fraction in `[0, 1]`.
    public var jitter: Double
    /// Optional predicate: retry only when it returns `true`. `nil` = retry everything.
    public var retryOn: (@Sendable (any Error) -> Bool)?

    /// Builds a policy; defaults match every sibling implementation (3 / 0.1 / 5 / 2 / 0.5).
    public init(
        maxAttempts: UInt32 = 3,
        baseDelay: Double = 0.1,
        maxDelay: Double = 5.0,
        multiplier: Double = 2.0,
        jitter: Double = 0.5,
        retryOn: (@Sendable (any Error) -> Bool)? = nil
    ) {
        self.maxAttempts = maxAttempts
        self.baseDelay = baseDelay
        self.maxDelay = maxDelay
        self.multiplier = multiplier
        self.jitter = jitter
        self.retryOn = retryOn
    }

    /// A policy that never retries (one attempt only).
    public static func noRetry() -> RetryPolicy {
        RetryPolicy(maxAttempts: 1)
    }

    /// Returns a copy with `retryOn` set to `predicate`.
    public func withRetryOn(_ predicate: @escaping @Sendable (any Error) -> Bool) -> RetryPolicy {
        var copy = self
        copy.retryOn = predicate
        return copy
    }

    /// Checks the policy's invariants.
    public func validate() throws {
        if maxAttempts < 1 {
            throw PoolError.config("retry.max_attempts must be >= 1")
        }
        if baseDelay < 0.0 || maxDelay < 0.0 || multiplier < 1.0 {
            throw PoolError.config("retry delays must be >= 0 and multiplier >= 1")
        }
        if jitter < 0.0 || jitter > 1.0 {
            throw PoolError.config("retry.jitter must be within [0, 1]")
        }
    }

    /// Reports whether `err` is retryable under this policy.
    public func shouldRetry(_ err: any Error) -> Bool {
        guard let p = retryOn else { return true }
        return p(err)
    }

    /// The delay before the next attempt, given how many attempts have failed so far
    /// (`failedAttempts` is 1-based: pass `1` after the first failure).
    public func delay(failedAttempts: UInt32, rng: any Rng) -> Double {
        // baseDelay == 0 means no backoff configured; guard separately so a large pow() overflow
        // to +Inf can't turn `0.0 * Inf` into NaN.
        let ceiling: Double
        if baseDelay == 0.0 {
            ceiling = 0.0
        } else {
            let grown = baseDelay * pow(multiplier, Double(Int(failedAttempts) - 1))
            ceiling = min(maxDelay, grown)
        }
        return ceiling * (1.0 - jitter + jitter * rng.nextDouble())
    }
}
