// A runnable demonstration of the connection pool: a blocking pool and an async pool over a
// toy "connection" factory. This is client code, excluded from the coverage run — it exists so
// `cmake --build build --target connpool_demo && ./connpool_demo` shows the library working end
// to end. Run via: cmake -S . -B build -DCONNPOOL_BUILD_EXAMPLES=ON && cmake --build build.
#include <cstdio>
#include <memory>
#include <string>

#include "connpool/connpool.hpp"

using namespace connpool;

namespace {

// A toy connection: an id plus a trivial "query". Pooled by value identity via shared_ptr.
struct FakeDb {
    int id;
    std::string query(const std::string& sql) const {
        return "conn#" + std::to_string(id) + " -> " + sql;
    }
};

using Handle = std::shared_ptr<FakeDb>;

// A blocking factory that hands out sequential connections.
class SyncFactory : public ConnectionFactory<Handle> {
public:
    Handle create() override { return std::make_shared<FakeDb>(FakeDb{next_++}); }

private:
    int next_ = 1;
};

// The async twin.
class AsyncFactory : public AsyncConnectionFactory<Handle> {
public:
    Task<Handle> create() override { co_return std::make_shared<FakeDb>(FakeDb{next_++}); }

private:
    int next_ = 1;
};

void sync_demo() {
    std::puts("== blocking pool ==");
    PoolConfig cfg;
    cfg.max_size = 4;
    cfg.min_size = 1;
    ConnectionPool<Handle> pool(std::make_shared<SyncFactory>(), cfg);
    pool.open();

    for (int i = 0; i < 3; ++i) {
        Handle h = pool.acquire();
        std::printf("  %s\n", h->query("SELECT 1").c_str());
        pool.release(h);
    }
    auto s = pool.stats();
    std::printf("  created=%llu acquired=%llu released=%llu idle=%zu\n",
                static_cast<unsigned long long>(s.created),
                static_cast<unsigned long long>(s.acquired),
                static_cast<unsigned long long>(s.released), s.idle);
    pool.close();
}

Task<void> async_body() {
    std::puts("== async pool ==");
    PoolConfig cfg;
    cfg.max_size = 4;
    AsyncConnectionPool<Handle> pool(std::make_shared<AsyncFactory>(), cfg);

    for (int i = 0; i < 3; ++i) {
        Handle h = co_await pool.acquire();
        std::printf("  %s\n", h->query("SELECT 2").c_str());
        co_await pool.release(h);
    }
    auto s = pool.stats();
    std::printf("  created=%llu acquired=%llu released=%llu idle=%zu\n",
                static_cast<unsigned long long>(s.created),
                static_cast<unsigned long long>(s.acquired),
                static_cast<unsigned long long>(s.released), s.idle);
    co_await pool.close();
    co_return;
}

}  // namespace

int main() {
    sync_demo();
    sync_wait(async_body());
    std::puts("done.");
    return 0;
}
