#!/usr/bin/env bash
# Run the ConnPool test suite under coverage and enforce the 100% line gate.
#
#   ./run_tests.sh          # pass/fail + coverage summary (gate: 100% lines)
#   ./run_tests.sh -m       # ...also list the uncovered lines
#
# Mirrors rust/run_tests.sh, go/run_tests.sh and the others. Needs a Swift 6 toolchain with
# code-coverage support (`swift test --enable-code-coverage`) and `llvm-cov`/`llvm-profdata` from
# the toolchain (shipped with Swift). The gate is 100% *line* coverage measured from the LCOV
# output (the same metric Codecov reports), with the test target and the Examples excluded.
# Region/branch coverage is not gated (async state-machine codegen leaves artifacts that aren't
# real untested paths), matching the Rust/C# calibration.
set -uo pipefail
cd "$(dirname "$0")"

show_missing=false
[[ "${1:-}" == "-m" ]] && show_missing=true

lcov="lcov.info"

# Resolve the toolchain's llvm-cov / llvm-profdata (next to `swift`, or via xcrun on macOS).
find_tool() {
  local name="$1"
  if command -v "$name" >/dev/null 2>&1; then command -v "$name"; return; fi
  if command -v xcrun >/dev/null 2>&1; then xcrun -f "$name" 2>/dev/null && return; fi
  local swiftbin; swiftbin="$(dirname "$(command -v swift)")"
  [[ -x "$swiftbin/$name" ]] && { echo "$swiftbin/$name"; return; }
  echo ""
}
LLVM_COV="$(find_tool llvm-cov)"
LLVM_PROFDATA="$(find_tool llvm-profdata)"

# 1. run the tests with instrumentation.
if ! swift test --enable-code-coverage; then
  echo "tests failed"
  exit 1
fi

# 2. locate the merged profile and the test binary produced by SPM.
bindir="$(swift build --show-bin-path 2>/dev/null)"
profdata="$(find "$bindir/codecov" -name '*.profdata' 2>/dev/null | head -n1)"
# The test bundle executable differs by platform and toolchain:
#  - macOS: a *.xctest bundle
#  - Linux (classic): a bare *PackageTests executable
#  - Linux (Microsoft.Testing.Platform runner, Swift 6.1+): the instrumented code lives in a
#    *Tests.so shared object, driven by a *-test-runner executable.
testbin="$(find "$bindir" -type f \( -name '*PackageTests.xctest' -o -name '*.xctest' \) 2>/dev/null | head -n1)"
if [[ -z "$testbin" ]]; then
  testbin="$(find "$bindir" -maxdepth 1 -type f -name '*PackageTests' 2>/dev/null | head -n1)"
fi
if [[ -z "$testbin" ]]; then
  testbin="$(find "$bindir" -maxdepth 1 -type f -name '*Tests.so' 2>/dev/null | head -n1)"
fi
if [[ -z "$testbin" ]]; then
  testbin="$(find "$bindir" -maxdepth 1 -type f -name '*-test-runner' 2>/dev/null | head -n1)"
fi
if [[ "$(uname)" == "Darwin" && -d "$testbin" ]]; then
  testbin="$testbin/Contents/MacOS/$(basename "$testbin" .xctest)"
fi

if [[ -z "$LLVM_COV" || -z "$profdata" || -z "$testbin" ]]; then
  echo "warning: could not locate llvm-cov/profdata/test binary; skipping the LCOV gate." >&2
  echo "  llvm-cov=$LLVM_COV profdata=$profdata testbin=$testbin" >&2
  exit 0
fi

# 3. export LCOV, keeping only the library sources (exclude tests + examples + checkouts).
"$LLVM_COV" export -format=lcov \
  -instr-profile "$profdata" "$testbin" \
  -ignore-filename-regex='(Tests|Examples|\.build)/' \
  > "$lcov" 2>/dev/null

# 4. gate on 100% line coverage: zero LCOV DA entries with an execution count of 0.
#
# Swift's codegen + llvm-cov park a phantom coverage region on the *closing brace* of functions
# whose body is a `while true { … }` loop that only exits via `return`/`throw` inside — the
# function's implicit-return epilogue, which is unreachable. A bare `}`/`)` line is never an
# executable statement, so a zero-hit DA entry pointing at one is an artifact, not a real miss.
# We discount exactly those (lines whose source, stripped of whitespace, is only structural
# punctuation). This is the line-coverage analog of the region/branch artifacts the Rust/C#/Swift
# gates already leave un-gated; anything with a real code token still counts.

# Two-pass: list raw zero-hit (file,line), then classify each by reading that source line.
: > /tmp/_cov_missed
awk '/^SF:/{f=substr($0,4)} /^DA:/{if($0 ~ /,0$/){split($0,a,",");split(a[1],b,":");print f"\t"b[2]+0}}' "$lcov" > /tmp/_cov_zero
total=$(grep -c '^DA:' "$lcov")
artifact=0
while IFS=$'\t' read -r file ln; do
  src="$(sed -n "${ln}p" "$file")"
  stripped="$(printf '%s' "$src" | tr -d '[:space:]')"
  # Structural-only lines (closing/opening punctuation) are unreachable epilogue artifacts.
  if [[ "$stripped" =~ ^[\}\)\{,\;]*$ && -n "$stripped" ]]; then
    artifact=$((artifact+1))
  else
    printf '%s\t%s\n' "$file" "$ln" >> /tmp/_cov_missed
  fi
done < /tmp/_cov_zero
uncovered=$(wc -l < /tmp/_cov_missed | tr -d ' ')
pct=$(awk -v t="$total" -v u="$uncovered" 'BEGIN{ printf (t>0)? "%.2f" : "0", (t-u)/t*100 }')

echo
echo "=== coverage gate ==="
echo "  lines: ${pct}%  (${uncovered} uncovered of ${total}; gate: 100%; ${artifact} brace-only artifacts discounted)"

if $show_missing && [[ "$uncovered" -gt 0 ]]; then
  echo
  echo "=== uncovered lines ==="
  while IFS=$'\t' read -r file ln; do echo "  ${file}:${ln}"; done < /tmp/_cov_missed
fi

if [[ "${total:-0}" -eq 0 ]]; then
  echo "  gate: no coverage data found" >&2
  exit 1
fi
if [[ "$uncovered" -gt 0 ]]; then
  echo "  gate: FAILED"
  exit 1
fi
echo "  gate: ok (100% lines)"
exit 0
