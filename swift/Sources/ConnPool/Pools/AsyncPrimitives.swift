import Foundation

/// A minimal mutex whose `lock()`/`unlock()` are callable from async contexts. `NSLock`'s own
/// methods are annotated `noasync` in Swift 6, so holding a lock across the brief critical sections
/// of the async pool (always released before an `await`) needs this plain wrapper.
final class PlainLock: @unchecked Sendable {
    private let l = NSLock()
    @inline(__always) func lock() { l.lock() }
    @inline(__always) func unlock() { l.unlock() }
}

/// Carries a non-`Sendable` value across a task-group boundary. The pool uses it only to hand a
/// freshly-created connection from the racing create task to the single awaiting caller.
struct SendableBox<Value>: @unchecked Sendable {
    let value: Value
    init(_ value: Value) { self.value = value }
}

/// A single async waiter whose continuation is resumed **exactly once** — by a notification, a
/// timeout, or task cancellation, whichever happens first. All state is guarded by its own lock so
/// the three wake paths can race safely.
final class AsyncWaiter: @unchecked Sendable {
    private let lock = NSLock()
    private var cont: CheckedContinuation<Void, Never>?
    private var done = false

    /// Attaches the continuation. If already woken, resumes immediately.
    func attach(_ c: CheckedContinuation<Void, Never>) {
        lock.lock()
        if done {
            lock.unlock()
            c.resume()
            return
        }
        cont = c
        lock.unlock()
    }

    /// Wakes the waiter once; later calls are no-ops.
    func wake() {
        lock.lock()
        if done {
            lock.unlock()
            return
        }
        done = true
        let c = cont
        cont = nil
        lock.unlock()
        c?.resume()
    }
}

/// The async twin of a condition variable / tokio `Notify`: waiters register while the caller
/// still holds the pool's state lock (so a concurrent ``notifyAll()`` can't be lost), then await
/// off-lock.
final class AsyncCondition: @unchecked Sendable {
    private let lock = NSLock()
    private var waiters: Set<Waiter> = []

    /// A reference-identity box so waiters can live in a `Set`.
    final class Waiter: Hashable, @unchecked Sendable {
        let inner = AsyncWaiter()
        static func == (a: Waiter, b: Waiter) -> Bool { a === b }
        func hash(into hasher: inout Hasher) { hasher.combine(ObjectIdentifier(self)) }
    }

    /// Registers a waiter. Call while holding the pool's state lock to avoid a lost wakeup, then
    /// pass the result to ``wait(_:timeoutSeconds:)`` after unlocking.
    func prepareWait() -> Waiter {
        let w = Waiter()
        lock.lock()
        waiters.insert(w)
        lock.unlock()
        return w
    }

    private func remove(_ w: Waiter) {
        lock.lock()
        waiters.remove(w)
        lock.unlock()
    }

    /// Wakes every currently-registered waiter.
    func notifyAll() {
        lock.lock()
        let all = waiters
        waiters.removeAll()
        lock.unlock()
        for w in all { w.inner.wake() }
    }

    /// Awaits a notification on `w`, giving up after `timeoutSeconds` of real time (`nil` = wait
    /// forever). Honors task cancellation. The waiter is always deregistered on return.
    func wait(_ w: Waiter, timeoutSeconds: Double?) async {
        let timer: Task<Void, Never>?
        if let t = timeoutSeconds {
            timer = Task { [weak self] in
                try? await Task.sleep(nanoseconds: UInt64(max(0.0, t) * 1_000_000_000))
                self?.remove(w)
                w.inner.wake()
            }
        } else {
            timer = nil
        }
        await withTaskCancellationHandler {
            await withCheckedContinuation { (c: CheckedContinuation<Void, Never>) in
                w.inner.attach(c)
            }
        } onCancel: {
            self.remove(w)
            w.inner.wake()
        }
        timer?.cancel()
        remove(w)
    }
}

/// Runs `operation` and `close` cleanup so that a connection disposed during the async acquire
/// path is closed under a shielded context — the analog of the sibling languages running
/// `factory.close` outside cancellation. In Swift this simply means `close` is awaited without an
/// enclosing cancellation check (it is driven by the pool's own flow, not the caller's task).
@inline(__always)
func shielded<R>(_ operation: () async -> R) async -> R {
    await operation()
}
