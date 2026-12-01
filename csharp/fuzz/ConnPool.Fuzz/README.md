# ConnPool.Fuzz

SharpFuzz (libFuzzer) harness for the async primitives in `src/ConnPool/Pools/AsyncPrimitives.cs`
— `AsyncCondition` and `AwaitShielded` — driven through `AsyncConnectionPool<T>.AcquireAsync` /
`ReleaseAsync` with a `CancellationToken` cancelled mid-acquire. It lives outside `ConnPool.slnx`, so
the test/coverage gate never builds it and `src/ConnPool` stays dependency-free.

## Requirements

A libFuzzer toolchain (clang) — i.e. Linux or WSL — plus the SharpFuzz CLI:

```bash
dotnet tool install --global SharpFuzz.CommandLine
```

`Fuzzer.LibFuzzer.Run` does not run libFuzzer itself; it talks to the native `libfuzzer-dotnet`
loader. Build that loader once (its source is tiny and stable):

```bash
curl -fsSL -o libfuzzer-dotnet.cc \
  https://raw.githubusercontent.com/Metalnem/libfuzzer-dotnet/master/libfuzzer-dotnet.cc
clang -fsanitize=fuzzer libfuzzer-dotnet.cc -o libfuzzer-dotnet
```

## Build & run

```bash
dotnet build fuzz/ConnPool.Fuzz/ConnPool.Fuzz.csproj -c Release
sharpfuzz fuzz/ConnPool.Fuzz/bin/Release/net11.0/ConnPool.dll          # instrument the library
mkdir -p fuzz/corpus
./libfuzzer-dotnet \
  --target_path="$(command -v dotnet)" \
  --target_arg="$PWD/fuzz/ConnPool.Fuzz/bin/Release/net11.0/ConnPool.Fuzz.dll" \
  fuzz/corpus -max_total_time=60
```

A crash is any unhandled exception other than `OperationCanceledException`, `PoolTimeoutError`, or
`InvalidReleaseError` (the expected outcomes of racing cancellation against acquire/release), or the
harness's own `idle + in_use != size` assertion — a cancelled `AcquireAsync` that leaked a reserved slot.

## Reproduce a single input (any OS, no libFuzzer)

When `Fuzzer.LibFuzzer.Run` is *not* launched by the libFuzzer loader, SharpFuzz runs the harness
once over a file you pass as the first argument — the way to replay a crash case (e.g. one found on
Linux/WSL) on any host, including Windows:

```bash
dotnet run --project fuzz/ConnPool.Fuzz/ConnPool.Fuzz.csproj -c Release -- <input-file>
```

Running with **no** argument throws `IndexOutOfRangeException` ("You must specify the input path as
the first command line argument when not running under libFuzzer") — SharpFuzz requires the input
path in this mode. That is expected, not a bug in the harness.
