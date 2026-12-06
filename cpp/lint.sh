#!/usr/bin/env bash
# Static analysis for the C++ port, mirroring the sibling ports' lint.sh: the GATE is clang-tidy
# (high-signal bug / dead-code checks, warnings-as-errors; config in .clang-tidy), and the
# FORMATTER (clang-format, config in .clang-format) is WARN-ONLY — reported, never blocking.
# This matches the repo-wide calibration (gate on bugs, keep style advisory).
#
#   ./lint.sh       run the gate (+ format report)
#   ./lint.sh -f    auto-fix: clang-format -i, then clang-tidy --fix
#
# Needs clang-tidy + clang-format. No local toolchain? Run inside the pinned container:
#   docker run --rm -v "$PWD":/pkg -w /pkg connpool-cpp bash lint.sh
set -uo pipefail
cd "$(dirname "$0")" || exit 1

fix=false
[[ "${1:-}" == "-f" ]] && fix=true

# The headers + sources that make up the library (examples/tests are client code / dev-only).
mapfile -t SOURCES < <(find include src -name '*.hpp' -o -name '*.cpp' 2>/dev/null | sort)

if $fix; then
    echo "== clang-format -i =="
    clang-format -i "${SOURCES[@]}"
    echo "== clang-tidy --fix =="
    printf '#include "connpool/connpool.hpp"\nint main() { return 0; }\n' > lint_all.cpp
    clang-tidy --fix lint_all.cpp -- -std=c++20 -Iinclude 2>/dev/null || true
    rm -f lint_all.cpp
    echo "done."
    exit 0
fi

# Gate: clang-tidy over a single TU that includes the whole public facade, so every header is
# analyzed (HeaderFilterRegex in .clang-tidy limits findings to our headers). This is the robust
# way to lint a header-only template library — analyzing the facade instantiates nothing, but
# clang-tidy's AST checks (bugprone/performance/analyzer) still fire on the header bodies.
echo "== lint gate: clang-tidy =="
printf '#include "connpool/connpool.hpp"\nint main() { return 0; }\n' > lint_all.cpp
tidy_out=$(clang-tidy --warnings-as-errors='*' lint_all.cpp -- -std=c++20 -Iinclude 2>&1)
tidy_status=$?
rm -f lint_all.cpp
if [[ "$tidy_status" != "0" ]]; then
    printf '%s\n' "$tidy_out" | grep -E 'warning:|error:' | grep 'connpool/' | head -50
    echo "lint gate: FAIL"
    exit 1
fi
echo "lint gate: ok"

# Formatter report (warn-only).
echo ""
echo "== format report (warn-only): clang-format --dry-run =="
clang-format --dry-run --Werror "${SOURCES[@]}" 2>&1 | head -40 || true
echo "(formatting is advisory; run ./lint.sh -f to apply)"
exit 0
