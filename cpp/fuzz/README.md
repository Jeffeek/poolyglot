# connpool-fuzz (C++)

Clang libFuzzer harness for the async primitives in
`include/connpool/pools/async_pool.hpp` — `AsyncCondition` waiter coordination
and the Drop-guard-style cancellation path (`SlotGuard` / `BorrowGuard` /
`WaiterGuard`) — driven through `AsyncConnectionPool::acquire` / `release` by
destroying an in-flight `Task` mid-suspend. It is a standalone CMake project
(not referenced from `../CMakeLists.txt`), so configuring/building the library,
`run_tests.sh`, and `lint.sh` from `cpp/` never build it and the published
library stays zero-runtime-deps.

## Requirements

Clang with libFuzzer support (`-fsanitize=fuzzer`) — the toolchain CI uses
(Clang 19) has it.

## Build & run

```bash
cmake -S cpp/fuzz -B cpp/fuzz/build -DCMAKE_CXX_COMPILER=clang++
cmake --build cpp/fuzz/build -j
./cpp/fuzz/build/async_pool_fuzz -max_total_time=60
```

### No local Clang (e.g. Windows)?

Use the same pinned toolchain CI uses (`cpp/Dockerfile`, `silkeh/clang:19` by digest); on
Git Bash prefix docker commands with `MSYS_NO_PATHCONV=1` so the mount paths
aren't rewritten:

```bash
MSYS_NO_PATHCONV=1 docker build -t connpool-cpp cpp
MSYS_NO_PATHCONV=1 docker run --rm -v "$PWD/cpp":/pkg -w /pkg connpool-cpp bash -c \
  "cmake -S fuzz -B fuzz/build -DCMAKE_CXX_COMPILER=clang++ && cmake --build fuzz/build -j && ./fuzz/build/async_pool_fuzz -max_total_time=60"
```

A crash is any assertion/sanitizer failure the harness doesn't treat as an
expected pool error, or its `idle + in_use == size` assertion failing — a `Task`
destroyed mid-flight that leaked a reserved slot or a briefly-borrowed
connection.
