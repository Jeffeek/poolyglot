# Standalone libFuzzer harness project for connpool's async pool. Deliberately NOT referenced
# from ../CMakeLists.txt (no add_subdirectory, no target), so the main library configure/build
# (cmake -S cpp -B build), run_tests.sh and lint.sh never touch it, and the 100% coverage gate
# and zero-runtime-deps library are unaffected. See README.md for manual run steps.
#
# libFuzzer (-fsanitize=fuzzer) is a Clang-only driver, so this project requires Clang.
cmake_minimum_required(VERSION 3.20)
project(connpool_fuzz CXX)

if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(FATAL_ERROR "cpp/fuzz requires Clang (libFuzzer's -fsanitize=fuzzer is Clang-only); got ${CMAKE_CXX_COMPILER_ID}")
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_executable(async_pool_fuzz
    async_pool_fuzz.cpp
    ../src/errors.cpp
)

target_include_directories(async_pool_fuzz PRIVATE ../include)

target_compile_options(async_pool_fuzz PRIVATE -fsanitize=fuzzer,address -g)
target_link_options(async_pool_fuzz PRIVATE -fsanitize=fuzzer,address)
