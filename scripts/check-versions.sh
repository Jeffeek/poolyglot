#!/usr/bin/env bash
# Single source of truth for "every manifest carries the release version".
# Used by release.sh (right after bumping) and by release.yml's prepare job (against the tag).
#
#   bash scripts/check-versions.sh          # every manifest must match the root VERSION file
#   bash scripts/check-versions.sh 2.1.0    # ...and VERSION itself must be 2.1.0 (e.g. the tag)
set -euo pipefail
cd "$(dirname "$0")/.."

# tr -d '\r': tolerate CRLF checkouts (core.autocrlf on Windows), which an exact match would reject.
FILE_VERSION="$(tr -d '\r' < VERSION)"
VERSION="${1:-$FILE_VERSION}"
[[ "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "error: expected X.Y.Z, got '${VERSION}'" >&2; exit 1; }

fail=0
bad() { echo "error: $*" >&2; fail=1; }

# first <file> <sed -E regex with one capture>: the FIRST match must equal VERSION exactly.
first() {
    local got
    got="$(tr -d '\r' < "$1" | sed -nE "s|$2|\1|p" | head -1)"
    [[ "$got" == "$VERSION" ]] || bad "$1 has '${got:-<none>}', expected ${VERSION}"
}

[[ "$FILE_VERSION" == "$VERSION" ]] || bad "VERSION has '${FILE_VERSION}', expected ${VERSION}"
first python/pyproject.toml                               '^version = "(.*)"'
first csharp/src/ConnPool/ConnPool.csproj                 '.*<Version>([^<]*)</Version>.*'
first java/pom.xml                                        '.*<version>([^<]*)</version>.*'
first go/doc.go                                           '^const Version = "(.*)"'
first typescript/package.json                             '.*"version": "([^"]*)".*'
first rust/Cargo.toml                                     '^version = "(.*)"'
first swift/Sources/ConnPool/Version.swift                '^public let version = "(.*)"'
first swift/Tests/ConnPoolTests/RegistryParityTests.swift '.*ConnPool\.version == "([^"]*)".*'
first cpp/include/connpool/connpool.hpp                   '^#define CONNPOOL_VERSION "(.*)"'

# The npm lockfile carries the package's own version as its FIRST two "version" keys (root +
# packages[""]) - the two release.sh bumps. Check exactly those, not any dependency's version.
lock="$(tr -d '\r' < typescript/package-lock.json | grep -m2 '"version":' | sed -nE 's|.*"version": "([^"]*)".*|\1|p' | tr '\n' ' ')"
[[ "$lock" == "$VERSION $VERSION " ]] || bad "typescript/package-lock.json root/packages[\"\"] have '${lock% }', expected ${VERSION} twice"

[[ "$fail" == 0 ]] && echo "ok: all manifests at ${VERSION}"
exit "$fail"
