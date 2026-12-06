import Testing

@testable import ConnPool

// swift-testing has no trailing-closure error-predicate form, so case-specific error checks capture
// the thrown error and assert on it with a plain `#expect`. These helpers + matchers are shared by
// the pool test suites.

/// Runs `body`, returning the error it throws (or `nil` if it returns normally).
func captureError<T>(_ body: () throws -> T) -> (any Error)? {
    do {
        _ = try body()
        return nil
    } catch {
        return error
    }
}

/// Async twin of ``captureError(_:)``.
func captureError<T>(_ body: () async throws -> T) async -> (any Error)? {
    do {
        _ = try await body()
        return nil
    } catch {
        return error
    }
}

func isConnectionCreate(_ e: (any Error)?) -> Bool {
    if case .connectionCreate = e as? PoolError { return true }
    return false
}
func isTimeout(_ e: (any Error)?) -> Bool {
    if case .timeout = e as? PoolError { return true }
    return false
}
func isCircuitOpen(_ e: (any Error)?) -> Bool {
    if case .circuitOpen = e as? PoolError { return true }
    return false
}
func isClosed(_ e: (any Error)?) -> Bool {
    if case .closed = e as? PoolError { return true }
    return false
}
func isExhausted(_ e: (any Error)?) -> Bool {
    if case .exhausted = e as? PoolError { return true }
    return false
}
func isInvalidRelease(_ e: (any Error)?) -> Bool {
    if case .invalidRelease = e as? PoolError { return true }
    return false
}
