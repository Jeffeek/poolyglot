import ConnPool
import Foundation

// A runnable demo: pool a fake "connection" (a boxed id), exercise the blocking and async pools,
// and print stats. Run with `swift run ConnPoolExample`.

/// A toy connection: just a unique id. Real code would hold a socket, DB handle, etc.
final class DemoConnection: @unchecked Sendable {
    let id: Int
    init(_ id: Int) { self.id = id }
}

/// A factory that hands out DemoConnections with increasing ids (blocking).
final class DemoFactory: ConnectionFactory, @unchecked Sendable {
    typealias Connection = DemoConnection
    private let lock = NSLock()
    private var next = 0

    func create() throws -> DemoConnection {
        lock.lock()
        next += 1
        let id = next
        lock.unlock()
        return DemoConnection(id)
    }

    func validate(_ conn: DemoConnection) -> Bool { true }
}

/// The async twin of ``DemoFactory``.
final class AsyncDemoFactory: AsyncConnectionFactory, @unchecked Sendable {
    typealias Connection = DemoConnection
    private let lock = NSLock()
    private var next = 0

    func create() async throws -> DemoConnection {
        DemoConnection(bump())
    }

    private func bump() -> Int {
        lock.lock()
        next += 1
        let id = next
        lock.unlock()
        return id
    }

    func validate(_ conn: DemoConnection) async -> Bool { true }
}

func runBlockingDemo() throws {
    print("=== blocking pool ===")
    var cfg = PoolConfig(maxSize: 4)
    cfg.maintenanceInterval = nil
    let pool = try ConnectionPool(factory: DemoFactory(), config: cfg)

    for _ in 0..<6 {
        let conn = try pool.acquire()
        print("  used connection #\(conn.id)")
        try pool.release(conn)
    }
    let s = pool.stats()
    print("  created=\(s.created) acquired=\(s.acquired) released=\(s.released) idle=\(s.idle)")
}

func runAsyncDemo() async throws {
    print("=== async pool ===")
    var cfg = PoolConfig(maxSize: 4)
    cfg.maintenanceInterval = nil
    let pool = try AsyncConnectionPool(factory: AsyncDemoFactory(), config: cfg)

    try await withThrowingTaskGroup(of: Int.self) { group in
        for _ in 0..<6 {
            group.addTask {
                let conn = try await pool.acquire()
                try await Task.sleep(nanoseconds: 5_000_000)
                let id = conn.id
                try await pool.release(conn)
                return id
            }
        }
        for try await id in group {
            print("  used connection #\(id)")
        }
    }
    let s = pool.stats()
    print("  created=\(s.created) acquired=\(s.acquired) released=\(s.released) idle=\(s.idle)")
    await pool.close()
}

try runBlockingDemo()
try await runAsyncDemo()
print("connpool \(version) demo done.")
