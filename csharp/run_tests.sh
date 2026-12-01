#!/usr/bin/env bash
# Run the ConnPool test suite under coverage and enforce the 100% line gate.
#
#   ./run_tests.sh          # pass/fail + coverage summary (gate: 100% line)
#   ./run_tests.sh -m       # ...also list the uncovered lines
#
# Mirrors python/run_tests.sh. Needs the .NET SDK (see global.json). The tests run under
# Microsoft.Testing.Platform (xUnit.net v3); Microsoft.Testing.Extensions.CodeCoverage
# collects coverage and emits the cobertura this script gates on (python3 parses it, already
# present in this polyglot repo).
#
# Only LINE coverage is gated. Microsoft's coverage counts branches off the async/await
# state-machine codegen that aren't real untested paths (the same reason rust/ doesn't gate
# branch), so a branch gate would be noise - the library is still exercised to 100% of lines.
set -euo pipefail
cd "$(dirname "$0")"

show_missing=false
[[ "${1:-}" == "-m" ]] && show_missing=true

out_dir="$PWD/tests/ConnPool.Tests/coverage"
out="$out_dir/coverage.cobertura.xml"
rm -rf "$out_dir"
mkdir -p "$out_dir"

# MTP forwards everything after `--` to the test app: the Microsoft coverage collector.
# An absolute --coverage-output makes every target framework write the same file (library
# coverage is identical across TFMs), so the gate reads one report.
dotnet test tests/ConnPool.Tests/ConnPool.Tests.csproj -c Release -- \
  --coverage --coverage-output-format cobertura --coverage-output "$out"

python3 - "$out" "$show_missing" <<'PY'
import sys, xml.etree.ElementTree as ET, collections
report, show_missing = sys.argv[1], sys.argv[2] == "true"
root = ET.parse(report).getroot()
covered = int(root.get("lines-covered")); valid = int(root.get("lines-valid"))
pct = 100.0 * covered / valid if valid else 100.0
print(f"\nline coverage: {covered}/{valid} ({pct:.2f}%)")

if show_missing:
    print("\n=== uncovered lines ===")
    miss = collections.defaultdict(list)
    for cls in root.iter("class"):
        fn = (cls.get("filename") or "").replace("\\", "/")
        rel = "src/ConnPool" + fn.split("/ConnPool", 1)[-1] if "/ConnPool" in fn else fn
        for ln in cls.iter("line"):
            if ln.get("hits") == "0":
                miss[rel].append(int(ln.get("number")))
    if any(miss.values()):
        for rel in sorted(miss):
            if miss[rel]:
                print("  " + rel)
                print("    lines : " + ", ".join(map(str, sorted(miss[rel]))))
    else:
        print("  none - 100% line")

# Gate: every line must be covered.
sys.exit(0 if covered == valid else 1)
PY
