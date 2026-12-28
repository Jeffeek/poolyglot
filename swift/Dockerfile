# Why this Dockerfile exists
# ===========================
# The reference Swift toolchain for this port is Linux (that is what CI runs, and what the
# `swift:6.4.3-slim` image ships). On some developer machines — notably Windows, where the Swift 6.x
# toolchain currently crashes on `swift build` with a VCTools layout assertion — there is no
# working local toolchain to compile or test against. This image gives every contributor the exact
# same Linux Swift toolchain CI uses, so `swift build` / `swift test` / `./run_tests.sh` behave
# identically everywhere and the 100% coverage gate is reproducible off-CI.
#
# It is a DEV/CI convenience only: the library itself has zero runtime dependencies and is not
# shipped as a container. `llvm` is added because `run_tests.sh` drives `llvm-cov` to export LCOV
# for the coverage gate (the base image has `llvm-cov` via the toolchain, but installing the distro
# `llvm` package guarantees it is on PATH).
#
# Usage (from the `swift/` directory):
#
#   docker build -t connpool-swift .
#   docker run --rm -v "$PWD":/pkg -w /pkg connpool-swift swift test
#   docker run --rm -v "$PWD":/pkg -w /pkg connpool-swift bash run_tests.sh -m
#   docker run --rm -v "$PWD":/pkg -w /pkg connpool-swift swift run ConnPoolExample
#
# (On Git Bash / MSYS set `MSYS_NO_PATHCONV=1` so the `-v`/`-w` paths are not mangled.)

FROM swift:6.4.4-slim@sha256:0449fa8a9fde1b06d1db58c76bdf9bc0e843e4d61ef32ef1a56bce47c899dc6b

# llvm-cov / llvm-profdata for the LCOV coverage gate in run_tests.sh.
RUN apt-get update \
    && apt-get install -y --no-install-recommends llvm \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /pkg

# No COPY: the package is bind-mounted at /pkg at run time (see the usage note above), so the same
# image serves any checkout without a rebuild. Default to building the library.
CMD ["swift", "build"]
