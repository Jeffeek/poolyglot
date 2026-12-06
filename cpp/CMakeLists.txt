cmake_minimum_required(VERSION 3.20)
project(connpool VERSION 1.0.17 LANGUAGES CXX)

# ---------------------------------------------------------------------------------------------
# Options
# ---------------------------------------------------------------------------------------------
option(CONNPOOL_BUILD_TESTS "Build the GoogleTest suite" OFF)
option(CONNPOOL_BUILD_EXAMPLES "Build the runnable example" OFF)
option(CONNPOOL_COVERAGE "Instrument for llvm-cov source-based coverage" OFF)

# ---------------------------------------------------------------------------------------------
# The library. Mostly header-only (templates on T); a few non-template pieces live in src/.
# Zero runtime dependencies — standard library only.
# ---------------------------------------------------------------------------------------------
add_library(connpool STATIC src/errors.cpp)
add_library(connpool::connpool ALIAS connpool)
target_include_directories(connpool PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>)
target_compile_features(connpool PUBLIC cxx_std_20)
set_target_properties(connpool PROPERTIES CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)
target_link_libraries(connpool PUBLIC Threads::Threads)

if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(connpool PRIVATE -Wall -Wextra -Wpedantic)
endif()

# Source-based coverage (Clang). Applied to the whole build so test binaries emit profiles.
if(CONNPOOL_COVERAGE)
    add_compile_options(-fprofile-instr-generate -fcoverage-mapping -O0 -g)
    add_link_options(-fprofile-instr-generate -fcoverage-mapping)
endif()

# ---------------------------------------------------------------------------------------------
# Tests (dev-only; GoogleTest fetched at configure time so the library stays zero-dep).
# ---------------------------------------------------------------------------------------------
if(CONNPOOL_BUILD_TESTS)
    include(FetchContent)
    FetchContent_Declare(
        googletest
        URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz
        URL_HASH SHA256=7b42b4d6ed48810c5362c265a17faebe90dc2373c885e5216439d37927f02926)
    set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)

    enable_testing()
    file(GLOB TEST_SOURCES CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/tests/*_test.cpp")
    add_executable(connpool_tests ${TEST_SOURCES})
    target_include_directories(connpool_tests PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/tests")
    target_link_libraries(connpool_tests PRIVATE connpool GTest::gtest GTest::gtest_main)
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
        target_compile_options(connpool_tests PRIVATE -Wall -Wextra)
    endif()

    include(GoogleTest)
    gtest_discover_tests(connpool_tests)
endif()

# ---------------------------------------------------------------------------------------------
# Examples (dev-only; client code, excluded from the coverage run).
# ---------------------------------------------------------------------------------------------
if(CONNPOOL_BUILD_EXAMPLES)
    add_executable(connpool_demo examples/demo.cpp)
    target_link_libraries(connpool_demo PRIVATE connpool)
endif()
