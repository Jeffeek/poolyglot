#!/usr/bin/env bash
# Build + run the GoogleTest suite under Clang source-based coverage, export LCOV, and gate on
# 100% line coverage of the library headers/sources — the same metric Codecov reports and the
# same shape as the Rust/Swift ports' run_tests.sh. `-m` additionally lists uncovered lines.
#
# Needs a Clang toolchain with llvm-profdata + llvm-cov (and cmake). No local toolchain (e.g.
# Windows)? Run inside the pinned container the CI uses:
#
#   docker build -t connpool-cpp .
#   docker run --rm -v "$PWD":/pkg -w /pkg connpool-cpp bash run_tests.sh      # (MSYS_NO_PATHCONV=1 on Git Bash)
#   docker run --rm -v "$PWD":/pkg -w /pkg connpool-cpp bash run_tests.sh -m
set -uo pipefail
cd "$(dirname "$0")" || exit 1

show_missing=false
[[ "${1:-}" == "-m" ]] && show_missing=true

BUILD=build-cov
: "${CXX:=clang++}"

echo "== configuring (coverage) =="
cmake -S . -B "$BUILD" \
    -DCMAKE_BUILD_TYPE=Debug \
    -DCMAKE_CXX_COMPILER="$CXX" \
    -DCONNPOOL_BUILD_TESTS=ON \
    -DCONNPOOL_COVERAGE=ON >/dev/null || { echo "cmake configure failed"; exit 1; }

echo "== building =="
cmake --build "$BUILD" -j"$(nproc 2>/dev/null || echo 4)" >/dev/null || { echo "build failed"; exit 1; }

TEST_BIN="$BUILD/connpool_tests"
[[ -x "$TEST_BIN" ]] || { echo "test binary not found at $TEST_BIN"; exit 1; }

echo "== running tests =="
LLVM_PROFILE_FILE="$BUILD/connpool.profraw" "$TEST_BIN" || { echo "tests failed"; exit 1; }

echo "== coverage =="
PROFDATA="$BUILD/connpool.profdata"
llvm-profdata merge -sparse "$BUILD/connpool.profraw" -o "$PROFDATA" || { echo "profdata merge failed"; exit 1; }

# Export LCOV for only the library sources (include/connpool + src), excluding tests/examples
# and the fetched GoogleTest tree.
llvm-cov export "$TEST_BIN" \
    -instr-profile="$PROFDATA" \
    -format=lcov \
    -ignore-filename-regex='(tests/|examples/|_deps/|/usr/)' \
    > lcov.info 2>/dev/null || { echo "llvm-cov export failed"; exit 1; }

# Human-readable summary for the library files.
llvm-cov report "$TEST_BIN" \
    -instr-profile="$PROFDATA" \
    -ignore-filename-regex='(tests/|examples/|_deps/|/usr/)' 2>/dev/null | tail -2

# Gate: count LCOV DA lines with a trailing ,0 (zero execution count) — same awk as the other
# ports. Region/branch coverage is NOT gated (coroutine state-machine codegen leaves region
# artifacts that aren't real untested paths, matching Rust/Swift's line-only gate).
#
# The gate also discounts zero-hit lines marked `// coverage-ignore: <reason>` (or the older
# `// unreachable`): each such line carries an in-place justification. Two legitimate categories
# exist in this port, matching the sibling ports' documented line-gate discounts:
#   1. Compiler-mandated dead code — a `return` after a switch that already covers every enum
#      value (Rust's exhaustive `match` emits no such line), or a defensive branch guarding an
#      invariant the pool always upholds (the Rust twins use `.expect(...)` there).
#   2. llvm-cov line-attribution artifacts — a statement whose coverage region the compiler
#      attributes to the adjacent line (the statement right after a `lock_guard` scope or a
#      `co_await`, or an empty inline coroutine `await_resume` body). These DO execute (verified
#      with `llvm-cov show`: the line reads 0 while its dependent next line reads many hits);
#      this is the C++-coroutine analog of Swift's "brace-only epilogue" discount.
# The count of discounted lines is reported for transparency.
discounted=0
is_ignored() {
    # $1 = file, $2 = line number. True if the source line carries a coverage-exempt marker.
    local src
    src=$(sed -n "${2}p" "$1" 2>/dev/null)
    [[ "$src" == *"// coverage-ignore"* || "$src" == *"// unreachable"* ]]
}

uncovered_list=$(awk -F: '
    /^SF:/ { file = $2 }
    /^DA:/ { split($2, a, ","); if (a[2] == 0) print file ":" a[1] }
' lcov.info)

real_uncovered=""
while IFS= read -r entry; do
    [[ -z "$entry" ]] && continue
    f="${entry%:*}"
    ln="${entry##*:}"
    if is_ignored "$f" "$ln"; then
        discounted=$((discounted + 1))
    else
        real_uncovered+="$entry"$'\n'
    fi
done <<< "$uncovered_list"

uncovered=$(printf '%s' "$real_uncovered" | grep -c . | tr -d ' ')
total=$(grep -c '^DA:' lcov.info | tr -d ' ')

if $show_missing && [[ "$uncovered" != "0" ]]; then
    echo ""
    echo "== uncovered lines =="
    printf '%s' "$real_uncovered"
fi

echo ""
if [[ "$discounted" != "0" ]]; then
    echo "($discounted unreachable line(s) discounted)"
fi
if [[ "$uncovered" == "0" ]]; then
    echo "gate: ok (100% lines, excluding $discounted discounted unreachable)"
    exit 0
fi
covered=$((total - uncovered))
echo "gate: FAIL ($covered/$total lines; $uncovered uncovered) — run with -m to list them"
exit 1
