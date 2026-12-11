# Why this Dockerfile exists
# ===========================
# The reference C++ toolchain for this port is Clang on Linux (what CI runs). On developer
# machines without a local C++20 toolchain — notably Windows — there is nothing to compile or
# test against. This image gives every contributor the exact Clang toolchain CI uses, so
# `cmake`/`ctest`/`./run_tests.sh` behave identically everywhere and the 100% coverage gate is
# reproducible off-CI. It also carries `llvm-cov`/`llvm-profdata` (the LCOV coverage gate) and
# `clang-tidy`/`clang-format` (the lint gate).
#
# It is a DEV/CI convenience only: the library itself has zero runtime dependencies and is not
# shipped as a container.
#
# Usage (from the `cpp/` directory):
#
#   docker build -t connpool-cpp .
#   docker run --rm -v "$PWD":/pkg -w /pkg connpool-cpp bash run_tests.sh
#   docker run --rm -v "$PWD":/pkg -w /pkg connpool-cpp bash run_tests.sh -m
#   docker run --rm -v "$PWD":/pkg -w /pkg connpool-cpp bash lint.sh
#
# (On Git Bash / MSYS set `MSYS_NO_PATHCONV=1` so the `-v`/`-w` paths are not mangled.)

FROM silkeh/clang:20@sha256:10854c9a1b4b8fa550b7c2261d298d9d078f5b89aebd50e7576d8599419cbbfd

# cmake + git (FetchContent pulls GoogleTest) + the llvm coverage/format tooling the scripts use.
# The silkeh/clang image already ships clang/clang-tidy/clang-format/llvm-cov/llvm-profdata/cmake;
# this just guarantees git and make are present for the FetchContent build.
RUN apt-get update \
    && apt-get install -y --no-install-recommends git make ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /pkg

# No COPY: the package is bind-mounted at /pkg at run time (see the usage note above), so the
# same image serves any checkout without a rebuild.
CMD ["bash", "run_tests.sh"]
