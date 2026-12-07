#!/usr/bin/env bash
# Cut a release: bump the root VERSION, tag it v<version>, push the release branch
# and tag. The tag push is what the release pipeline (.github/workflows/release.yml)
# reacts to — it builds, tests, verifies and publishes each language's package.
#
#   ./release.sh 2.1.0      # -> branch release/2.1.x, tag v2.1.0
#
# This bumps the root VERSION *and* each language's package manifest (so the committed
# sources always carry the release version); CI re-verifies they match the tag before
# building and publishing.
set -euo pipefail
cd "$(dirname "$0")"

die() { echo "error: $*" >&2; exit 1; }
confirm() { read -r -p "$1 [Y/n] " a; [[ -z "$a" || "$a" =~ ^[Yy]$ ]]; }

VERSION="${1:-}"
[[ "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "usage: $0 X.Y.Z   (got: '${VERSION:-<none>}')"

IFS='.' read -r MAJOR MINOR _PATCH <<< "$VERSION"
BRANCH="release/${MAJOR}.${MINOR}.x"
TAG="v${VERSION}"

# Go modules carry no version in a manifest — the version lives in the git tag, and for a module
# in a subdirectory that tag must be prefixed with the dir: go/v<version>. We additionally push
# GOTAG (what the module proxy resolves for github.com/Jeffeek/poolyglot/go).
GOTAG="go/${TAG}"

# Per-language manifests that carry the version (keep in sync with CI's verify steps).
PYPROJECT="python/pyproject.toml"
CSPROJ="csharp/src/ConnPool/ConnPool.csproj"
POM="java/pom.xml"
GODOC="go/doc.go"
NPMPKG="typescript/package.json"
NPMLOCK="typescript/package-lock.json"
CARGO="rust/Cargo.toml"
SWIFTVER="swift/Sources/ConnPool/Version.swift"
SWIFTTEST="swift/Tests/ConnPoolTests/RegistryParityTests.swift"
CPPVER="cpp/include/connpool/connpool.hpp"

# 1. clean working tree (nothing modified, staged, or untracked).
[[ -z "$(git status --porcelain)" ]] || die "working tree not clean — commit or stash first."

# 2. tags must not already exist.
git rev-parse -q --verify "refs/tags/${TAG}" >/dev/null && die "tag ${TAG} already exists."
git rev-parse -q --verify "refs/tags/${GOTAG}" >/dev/null && die "tag ${GOTAG} already exists."

# 3. make sure we are on the right release branch, offer to create/switch otherwise.
current="$(git rev-parse --abbrev-ref HEAD)"
if [[ "$current" != "$BRANCH" ]]; then
    echo "on '${current}', release of ${VERSION} belongs on '${BRANCH}'."
    confirm "switch to ${BRANCH} (creating it if needed)?" || die "aborted."
    if git show-ref --verify --quiet "refs/heads/${BRANCH}"; then
        git checkout "$BRANCH"
    else
        git checkout -b "$BRANCH"
    fi
fi

# 4. bump the version in the root file and every language manifest.
echo "$VERSION" > VERSION
sed -i -E "s/^version = \".*\"/version = \"${VERSION}\"/" "$PYPROJECT"
sed -i -E "s|<Version>[^<]*</Version>|<Version>${VERSION}</Version>|" "$CSPROJ"
sed -i -E "0,/<version>[^<]*<\/version>/s||<version>${VERSION}</version>|" "$POM"
sed -i -E "s/^const Version = \".*\"/const Version = \"${VERSION}\"/" "$GODOC"
sed -i -E "0,/\"version\": \"[^\"]*\"/s//\"version\": \"${VERSION}\"/" "$NPMPKG"
# The lockfile carries the package's own version twice (root + packages[""]) — the first two
# `"version":` lines, before any dependency entry. Bump exactly those so `npm ci` stays in sync;
# every dependency pin below is left untouched.
awk -v v="$VERSION" '/"version":/ && c<2 { sub(/"version": "[^"]*"/, "\"version\": \"" v "\""); c++ } { print }' "$NPMLOCK" > "$NPMLOCK.tmp" && mv "$NPMLOCK.tmp" "$NPMLOCK"
# Only the first `^version = "..."` (the [package] version) matches; dep versions are inline tables.
sed -i -E "0,/^version = \".*\"/s//version = \"${VERSION}\"/" "$CARGO"
# Swift carries no manifest version (SwiftPM resolves from the git tag); the version lives in a
# `public let version = "..."` constant, bumped like Go's doc.go.
sed -i -E "s/^public let version = \".*\"/public let version = \"${VERSION}\"/" "$SWIFTVER"
# The parity test pins the version to prove Version.swift matches the shared spec.
sed -i -E "s/(ConnPool\.version == )\"[^\"]*\"/\1\"${VERSION}\"/" "$SWIFTTEST"
sed -i -E "s/^#define CONNPOOL_VERSION \".*\"/#define CONNPOOL_VERSION \"${VERSION}\"/" "$CPPVER"

# Guard against a manifest whose line didn't match the expected pattern (silent no-op).
grep -q "^version = \"${VERSION}\"" "$PYPROJECT" || die "failed to set version in ${PYPROJECT}"
grep -q "<Version>${VERSION}</Version>" "$CSPROJ" || die "failed to set version in ${CSPROJ}"
grep -q "<version>${VERSION}</version>" "$POM" || die "failed to set version in ${POM}"
grep -q "^const Version = \"${VERSION}\"" "$GODOC" || die "failed to set version in ${GODOC}"
grep -q "\"version\": \"${VERSION}\"" "$NPMPKG" || die "failed to set version in ${NPMPKG}"
[[ "$(grep -c "\"version\": \"${VERSION}\"" "$NPMLOCK")" -ge 2 ]] || die "failed to set version in ${NPMLOCK}"
grep -q "^version = \"${VERSION}\"" "$CARGO" || die "failed to set version in ${CARGO}"
grep -q "^public let version = \"${VERSION}\"" "$SWIFTVER" || die "failed to set version in ${SWIFTVER}"
grep -q "ConnPool.version == \"${VERSION}\"" "$SWIFTTEST" || die "failed to set version in ${SWIFTTEST}"
grep -q "^#define CONNPOOL_VERSION \"${VERSION}\"" "$CPPVER" || die "failed to set version in ${CPPVER}"

# 5. show what's about to happen and confirm before anything leaves this machine.
git add VERSION "$PYPROJECT" "$CSPROJ" "$POM" "$GODOC" "$NPMPKG" "$NPMLOCK" "$CARGO" "$SWIFTVER" "$SWIFTTEST" "$CPPVER"
git status
echo
echo "release:  ${VERSION}"
echo "branch:   ${BRANCH}"
echo "tag:      ${TAG}"
echo "remote:   $(git remote get-url origin 2>/dev/null || echo '<no origin>')"
echo
confirm "commit, tag and push the above?" || die "aborted — VERSION staged but nothing pushed."

# 6. commit (only if the version changed), tag, push branch + tag.
if git diff --cached --quiet; then
    echo "VERSION already ${VERSION}; tagging the current commit without a new bump."
else
    git commit -m "release: ${TAG}"
fi
git tag -a "$TAG" -m "release ${TAG}"    # -a -m => annotated with a message, never opens an editor
git tag -a "$GOTAG" -m "release ${GOTAG}"  # Go module version tag (go/v<version>)
git push origin "$BRANCH"
git push origin "$TAG"
git push origin "$GOTAG"

echo "pushed ${BRANCH}, ${TAG} and ${GOTAG} — release pipeline will take it from here."
