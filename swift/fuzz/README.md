# ConnPool async fuzzer

A seeded-PRNG, op-sequence fuzz harness for `AsyncConnectionPool`, modeled on `go/fuzz_test.go`'s
`FuzzAsyncPoolSequence` and `rust/fuzz/fuzz_targets/async_pool_cancel.rs`. Swift's libFuzzer story
is fragile on Linux (no stable swiftpm-fuzz driver across toolchains), so instead of byte-stream
fuzzing this drives the same idea deterministically: a local SplitMix64 PRNG decodes a bounded
op sequence (acquire / release / release-discard / advance-clock / cancel-mid-flight-acquire) per
seed against a tiny 1-2 slot pool, checking the pool's accounting invariant
(`idle + inUse == size`, from `PoolStats`) after every settled op and after draining. Seeds run
`0..N`, so a failure is reproducible by seed number alone.

This is a plain **executable target** (`ConnPoolFuzz`), not a test target, so `swift test` /
`run_tests.sh`'s 100%-line-coverage gate never builds or runs it.

## Run locally

```bash
swift run ConnPoolFuzz                   # default: 200 seeds
FUZZ_SECONDS=30 swift run -c release ConnPoolFuzz   # scale the seed count to ~30s of work
```

No local Swift toolchain (e.g. Windows)? Use the pinned container from `swift/README.md`:

```bash
MSYS_NO_PATHCONV=1 docker build -t connpool-swift swift
MSYS_NO_PATHCONV=1 docker run --rm -v "$PWD/swift":/pkg -w /pkg connpool-swift swift run ConnPoolFuzz
```

A failure prints the seed and the invariant that broke, and exits non-zero (deadlocked ops are
also caught: each op is raced against a 2s watchdog).
