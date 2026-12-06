#!/usr/bin/env bash
# Lint & format the package with SwiftLint + swift-format.
#
#   ./lint.sh          # gate: SwiftLint (what CI blocks on)
#   ./lint.sh -f       # auto-fix: swift-format in place + swiftlint --fix
#
# Mirrors the lint.sh in the sibling languages: the linter (SwiftLint) is the gate; the formatter
# (swift-format) is report-only. SwiftLint config is in .swiftlint.yml, tuned so the deliberate
# cross-language design passes. Needs `swiftlint` on PATH; `swift-format` ships with the toolchain
# (Swift 6) or installs via `brew install swift-format`.
set -uo pipefail
cd "$(dirname "$0")" || exit 1

have() { command -v "$1" >/dev/null 2>&1; }

if [[ "${1:-}" == "-f" || "${1:-}" == "--fix" ]]; then
  if have swift-format; then
    swift-format -i -r -p --configuration .swift-format Sources Tests Examples || true
  elif swift format --help >/dev/null 2>&1; then
    swift format -i -r --configuration .swift-format Sources Tests Examples || true
  fi
  if have swiftlint; then
    swiftlint --fix || true
  fi
  exit 0
fi

# Gate: SwiftLint.
if have swiftlint; then
  swiftlint lint --strict
else
  echo "warning: swiftlint not installed; skipping the lint gate." >&2
fi

# Report-only: formatting (never fails the gate on style).
echo "--- swift-format (report-only) ---"
if have swift-format; then
  swift-format lint -r --configuration .swift-format Sources Tests Examples || true
elif swift format --help >/dev/null 2>&1; then
  swift format lint -r --configuration .swift-format Sources Tests Examples || true
else
  echo "swift-format not available; skipping format report." >&2
fi
