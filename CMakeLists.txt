# Copyright (C) 2026 EloqData Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

cmake_minimum_required(VERSION 3.20)

project(bycorf VERSION 0.1.0 LANGUAGES C CXX)

find_package(OpenSSL REQUIRED)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(BYCORF_BUILD_EXAMPLES "Build example applications" ON)
# Standalone builds expose CTest by default. Embedders own their test graph
# and opt in explicitly, so adding Bycorf does not register tests for the parent.
set(BYCORF_BUILD_TESTS_DEFAULT OFF)
if (CMAKE_SOURCE_DIR STREQUAL PROJECT_SOURCE_DIR)
  include(CTest)
  set(BYCORF_BUILD_TESTS_DEFAULT "${BUILD_TESTING}")
endif()
option(BYCORF_BUILD_TESTS "Build Bycorf regression tests"
  ${BYCORF_BUILD_TESTS_DEFAULT})
option(BYCORF_ENABLE_WERROR "Treat warnings as errors" OFF)
# One dependency boundary includes both accelerators; applications still select
# network and storage independently at startup. DPDK uses private FreeBSD TCP.
option(BYCORF_KERNEL_BYPASS
  "Include DPDK networking and SPDK storage (selected independently at startup)"
  OFF)
option(BYCORF_DPDK_STATIC_DEPS
  "Link NUMA, UUID and selected DPDK verbs providers from static archives" ON)
option(BYCORF_ENABLE_RDMA "Include RDMA facade and memory registration" OFF)
option(BYCORF_ENABLE_CROSS_CORE_LATENCY_TRACE
  "Enable detailed cross-core queue and wake latency tracing" OFF)

set(BYCORF_CLANG_FORMAT_REQUIRED_VERSION "23.1.1")
string(REPLACE "." "\\." BYCORF_CLANG_FORMAT_VERSION_REGEX
  "${BYCORF_CLANG_FORMAT_REQUIRED_VERSION}")
find_program(BYCORF_CLANG_FORMAT NAMES clang-format-23 clang-format)
if (BYCORF_CLANG_FORMAT)
  execute_process(
    COMMAND ${BYCORF_CLANG_FORMAT} --version
    RESULT_VARIABLE BYCORF_CLANG_FORMAT_VERSION_RESULT
    OUTPUT_VARIABLE BYCORF_CLANG_FORMAT_VERSION_OUTPUT
    ERROR_VARIABLE BYCORF_CLANG_FORMAT_VERSION_OUTPUT
    OUTPUT_STRIP_TRAILING_WHITESPACE
    ERROR_STRIP_TRAILING_WHITESPACE
  )
  # Repository-wide formatting must be deterministic across developer
  # machines; other releases remain unavailable to the format targets.
  if (NOT BYCORF_CLANG_FORMAT_VERSION_RESULT EQUAL 0 OR
      NOT BYCORF_CLANG_FORMAT_VERSION_OUTPUT MATCHES
        "clang-format version ${BYCORF_CLANG_FORMAT_VERSION_REGEX}([^0-9.]|$)")
    unset(BYCORF_CLANG_FORMAT CACHE)
    set(BYCORF_CLANG_FORMAT "")
  endif()
endif()
file(GLOB_RECURSE BYCORF_FORMAT_FILES CONFIGURE_DEPENDS
  ${CMAKE_CURRENT_SOURCE_DIR}/src/*.c
  ${CMAKE_CURRENT_SOURCE_DIR}/example/*.cpp
  ${CMAKE_CURRENT_SOURCE_DIR}/include/bycorf/*.h
  ${CMAKE_CURRENT_SOURCE_DIR}/src/*.cpp
  ${CMAKE_CURRENT_SOURCE_DIR}/src/*.h
  ${CMAKE_CURRENT_SOURCE_DIR}/tests/*.cpp
  ${CMAKE_CURRENT_SOURCE_DIR}/tests/*.h
)
list(FILTER BYCORF_FORMAT_FILES EXCLUDE REGEX "/runtime/concurrentqueue\\.h$")
if (BYCORF_CLANG_FORMAT)
  add_custom_target(bycorf-format
    COMMAND ${BYCORF_CLANG_FORMAT} -i ${BYCORF_FORMAT_FILES}
    COMMENT "Formatting bycorf sources"
    VERBATIM
  )
  add_custom_target(bycorf-format-check
    COMMAND ${BYCORF_CLANG_FORMAT} --dry-run --Werror ${BYCORF_FORMAT_FILES}
    COMMENT "Checking bycorf source formatting"
    VERBATIM
  )
  if (CMAKE_SOURCE_DIR STREQUAL PROJECT_SOURCE_DIR)
    add_custom_target(format DEPENDS bycorf-format)
    add_custom_target(format-check DEPENDS bycorf-format-check)
  endif()
else()
  message(STATUS
    "clang-format ${BYCORF_CLANG_FORMAT_REQUIRED_VERSION} not found; "
    "bycorf format targets are disabled")
endif()

set(ABSL_PROPAGATE_CXX_STD ON CACHE BOOL "" FORCE)
set(ABSL_BUILD_TESTING OFF CACHE BOOL "" FORCE)
set(BYCORF_ABSEIL_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/third_party/abseil")
if (NOT EXISTS "${BYCORF_ABSEIL_SOURCE_DIR}/CMakeLists.txt")
  message(FATAL_ERROR
    "Abseil submodule not found; run git submodule update --init --recursive")
endif()
if (NOT TARGET absl::base)
  add_subdirectory(
    "${BYCORF_ABSEIL_SOURCE_DIR}"
    "${CMAKE_CURRENT_BINARY_DIR}/third_party/abseil"
    EXCLUDE_FROM_ALL
  )
endif()

set(BYCORF_LIBURING_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/third_party/liburing")
if (NOT EXISTS "${BYCORF_LIBURING_SOURCE_DIR}/configure")
  message(FATAL_ERROR
    "liburing submodule not found; run git submodule update --init --recursive")
endif()

include(ExternalProject)
find_program(BYCORF_MAKE_EXECUTABLE NAMES gmake make REQUIRED)

set(BYCORF_LIBURING_JOBSERVER_ARGS)
if (CMAKE_VERSION VERSION_GREATER_EQUAL "3.28")
  list(APPEND BYCORF_LIBURING_JOBSERVER_ARGS BUILD_JOB_SERVER_AWARE TRUE)
endif()

set(BYCORF_LIBURING_BINARY_DIR "${CMAKE_CURRENT_BINARY_DIR}/liburing")
set(BYCORF_LIBURING_ARCHIVE "${BYCORF_LIBURING_BINARY_DIR}/src/liburing.a")
# CMake validates imported include paths during generation, before liburing's
# configure script has created its generated-header directory.
file(MAKE_DIRECTORY "${BYCORF_LIBURING_BINARY_DIR}/src/include")

ExternalProject_Add(bycorf_liburing_build
  SOURCE_DIR "${BYCORF_LIBURING_SOURCE_DIR}"
  BINARY_DIR "${BYCORF_LIBURING_BINARY_DIR}"
  DOWNLOAD_COMMAND ""
  UPDATE_COMMAND ""
  PATCH_COMMAND ""
  CONFIGURE_COMMAND
    "${BYCORF_LIBURING_SOURCE_DIR}/configure"
      "--cc=${CMAKE_C_COMPILER}"
      "--cxx=${CMAKE_CXX_COMPILER}"
  BUILD_COMMAND
    "${BYCORF_MAKE_EXECUTABLE}" -C "${BYCORF_LIBURING_BINARY_DIR}/src"
      liburing.a ENABLE_SHARED=0
  INSTALL_COMMAND ""
  BUILD_BYPRODUCTS "${BYCORF_LIBURING_ARCHIVE}"
  ${BYCORF_LIBURING_JOBSERVER_ARGS}
)

add_library(bycorf_liburing STATIC IMPORTED GLOBAL)
set_target_properties(bycorf_liburing PROPERTIES
  IMPORTED_LOCATION "${BYCORF_LIBURING_ARCHIVE}"
  INTERFACE_INCLUDE_DIRECTORIES
    "${BYCORF_LIBURING_BINARY_DIR}/src/include;${BYCORF_LIBURING_SOURCE_DIR}/src/include"
)
add_dependencies(bycorf_liburing bycorf_liburing_build)

set(BYCORF_CORE_SOURCES
  src/io/io.cpp
  src/io/storage.cpp
  src/io/backend_options.cpp
  src/io/io_uring_backend.cpp
  src/net/server.cpp
  src/net/http_service.cpp
  src/net/tcp_service.cpp
  src/runtime/foreign_executor.cpp
  src/runtime/coroutine_frame_pool.cpp
  src/runtime/worker.cpp
  src/runtime/runtime.cpp
  src/net/tcp_listener.cpp
  src/net/tcp_stream.cpp
  src/net/tls.cpp
)

# RDMA is an independent capability: do not discover its libraries when off.
if (BYCORF_ENABLE_RDMA)
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(BYCORF_IBVERBS REQUIRED IMPORTED_TARGET libibverbs)
  pkg_check_modules(BYCORF_RDMACM REQUIRED IMPORTED_TARGET librdmacm)
  list(APPEND BYCORF_CORE_SOURCES src/io/rdma_memory.cpp src/rdma/rc.cpp
    src/rdma/rc_engine.cpp)
endif()

add_library(bycorf ${BYCORF_CORE_SOURCES})

# Embedders use this list for attribution. Clear it even on a reconfigure
# that disables bypass or selects system linkage.
set(BYCORF_DPDK_STATIC_ARCHIVES "" CACHE INTERNAL "Static bypass system dependencies")
if (BYCORF_KERNEL_BYPASS)
  include(cmake/Dpdk.cmake)
  set(BYCORF_SPDK_SOURCE_DIR
    "${CMAKE_CURRENT_SOURCE_DIR}/third_party/spdk")
  if (NOT EXISTS "${BYCORF_SPDK_SOURCE_DIR}/configure")
    message(FATAL_ERROR
      "SPDK submodules are missing; run git submodule update --init --recursive")
  endif()
  find_program(BYCORF_PKG_CONFIG_EXECUTABLE NAMES pkg-config REQUIRED)
  find_package(OpenSSL REQUIRED)
  # SPDK's nested assembly libraries may need a different compiler from the
  # application. Pass it explicitly to both configure and make, since CMake
  # can replace the inherited CC/CXX environment during compiler detection.
  set(BYCORF_SPDK_C_COMPILER "${CMAKE_C_COMPILER}" CACHE FILEPATH
    "C compiler for SPDK and its nested dependencies")
  set(BYCORF_SPDK_CXX_COMPILER "${CMAKE_CXX_COMPILER}" CACHE FILEPATH
    "C++ compiler for SPDK and its nested dependencies")
  set(BYCORF_SPDK_COMPILER_ENV
    "CC=${BYCORF_SPDK_C_COMPILER}" "CXX=${BYCORF_SPDK_CXX_COMPILER}")
  set(BYCORF_SPDK_CONFIGURED_COMPILERS "")
  if (EXISTS "${BYCORF_SPDK_SOURCE_DIR}/mk/cc.mk")
    file(STRINGS "${BYCORF_SPDK_SOURCE_DIR}/mk/cc.mk"
      BYCORF_SPDK_CONFIGURED_COMPILERS REGEX "^DEFAULT_(CC|CXX)=")
  endif()
  set(BYCORF_SPDK_EXPECTED_COMPILERS
    "DEFAULT_CC=${BYCORF_SPDK_C_COMPILER};DEFAULT_CXX=${BYCORF_SPDK_CXX_COMPILER}")
  set(BYCORF_SPDK_CONFIGURED_DPDK "")
  set(BYCORF_SPDK_CONFIGURED_LCORES "")
  if (EXISTS "${BYCORF_SPDK_SOURCE_DIR}/mk/config.mk")
    file(STRINGS "${BYCORF_SPDK_SOURCE_DIR}/mk/config.mk" BYCORF_SPDK_CONFIGURED_DPDK
      REGEX "^CONFIG_DPDK_DIR")
    string(REGEX REPLACE "^[^=]*=" "" BYCORF_SPDK_CONFIGURED_DPDK "${BYCORF_SPDK_CONFIGURED_DPDK}")
    file(STRINGS "${BYCORF_SPDK_SOURCE_DIR}/mk/config.mk" BYCORF_SPDK_CONFIGURED_LCORES
      REGEX "^CONFIG_MAX_LCORES")
    string(REGEX REPLACE "^[^=]*=" "" BYCORF_SPDK_CONFIGURED_LCORES "${BYCORF_SPDK_CONFIGURED_LCORES}")
  endif()
  # A capacity change can rebuild DPDK at the same prefix. Reconfigure SPDK
  # too, so its own capacity and all rebuilt consumers use compatible headers.
  if (NOT BYCORF_SPDK_CONFIGURED_DPDK STREQUAL BYCORF_DPDK_PREFIX OR
      NOT BYCORF_SPDK_CONFIGURED_LCORES STREQUAL BYCORF_DPDK_LCORE_CAPACITY OR
      NOT BYCORF_SPDK_CONFIGURED_COMPILERS STREQUAL BYCORF_SPDK_EXPECTED_COMPILERS)
    execute_process(
      COMMAND "${CMAKE_COMMAND}" -E env ${BYCORF_SPDK_COMPILER_ENV}
        "${BYCORF_SPDK_SOURCE_DIR}/configure"
        --disable-tests --disable-unit-tests --disable-examples --disable-apps
        --without-crypto --without-vhost --without-virtio --without-nvme-cuse
        --without-fsdev --without-shared
        "--max-lcores=${BYCORF_DPDK_LCORE_CAPACITY}"
        "--with-dpdk=${BYCORF_DPDK_PREFIX}"
      WORKING_DIRECTORY "${BYCORF_SPDK_SOURCE_DIR}"
      RESULT_VARIABLE BYCORF_SPDK_CONFIGURE_RESULT
    )
    if (NOT BYCORF_SPDK_CONFIGURE_RESULT EQUAL 0)
      message(FATAL_ERROR "SPDK configure failed")
    endif()
  endif()
  execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env ${BYCORF_SPDK_COMPILER_ENV}
      "${BYCORF_MAKE_EXECUTABLE}" -j8
    WORKING_DIRECTORY "${BYCORF_SPDK_SOURCE_DIR}"
    RESULT_VARIABLE BYCORF_SPDK_BUILD_RESULT
  )
  if (NOT BYCORF_SPDK_BUILD_RESULT EQUAL 0)
    message(FATAL_ERROR
      "SPDK build failed; run third_party/spdk/scripts/pkgdep.sh or install its documented dependencies")
  endif()
  set(BYCORF_SPDK_PKG_CONFIG_PATH
    "${BYCORF_SPDK_SOURCE_DIR}/build/lib/pkgconfig:${BYCORF_DPDK_PREFIX}/lib/pkgconfig")
  # DPDK's inline headers require the CPU features of its build (for example
  # SSSE3 on x86). Include paths alone are insufficient when the application
  # does not add native/aggressive optimization flags of its own.
  execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env
      "PKG_CONFIG_PATH=${BYCORF_SPDK_PKG_CONFIG_PATH}"
      "${BYCORF_PKG_CONFIG_EXECUTABLE}" --cflags-only-other libdpdk
    OUTPUT_VARIABLE BYCORF_DPDK_COMPILE_FLAGS_RAW OUTPUT_STRIP_TRAILING_WHITESPACE
    COMMAND_ERROR_IS_FATAL ANY
  )
  separate_arguments(BYCORF_DPDK_COMPILE_FLAGS NATIVE_COMMAND
    "${BYCORF_DPDK_COMPILE_FLAGS_RAW}")
  target_compile_options(bycorf PRIVATE ${BYCORF_DPDK_COMPILE_FLAGS})
  execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env
      "PKG_CONFIG_PATH=${BYCORF_SPDK_PKG_CONFIG_PATH}"
      "${BYCORF_PKG_CONFIG_EXECUTABLE}" --libs --static
      spdk_nvme spdk_env_dpdk
    OUTPUT_VARIABLE BYCORF_SPDK_LINK_FLAGS_RAW
    OUTPUT_STRIP_TRAILING_WHITESPACE
    RESULT_VARIABLE BYCORF_SPDK_PKG_CONFIG_RESULT
  )
  if (NOT BYCORF_SPDK_PKG_CONFIG_RESULT EQUAL 0)
    message(FATAL_ERROR "pkg-config could not resolve static SPDK libraries")
  endif()
  separate_arguments(BYCORF_SPDK_LINK_FLAGS NATIVE_COMMAND
    "${BYCORF_SPDK_LINK_FLAGS_RAW}")
  list(FILTER BYCORF_SPDK_LINK_FLAGS EXCLUDE REGEX
    "^(-pthread|-lm|-ldl|-lnuma)$")
  # SPDK's pkg-config selects only its EAL/storage dependencies, omitting
  # network PMD constructors. Replace that subset with one complete DPDK
  # archive list; linking both under whole-archive duplicates EAL symbols.
  execute_process(COMMAND "${CMAKE_COMMAND}" -E env
    "PKG_CONFIG_PATH=${BYCORF_SPDK_PKG_CONFIG_PATH}"
    "${BYCORF_PKG_CONFIG_EXECUTABLE}" --libs --static libdpdk
    OUTPUT_VARIABLE BYCORF_DPDK_FLAGS_RAW OUTPUT_STRIP_TRAILING_WHITESPACE
    COMMAND_ERROR_IS_FATAL ANY)
  separate_arguments(BYCORF_DPDK_FLAGS NATIVE_COMMAND "${BYCORF_DPDK_FLAGS_RAW}")
  list(FILTER BYCORF_SPDK_LINK_FLAGS EXCLUDE REGEX "^-lrte_")
  set(BYCORF_DPDK_SYSTEM_FLAGS ${BYCORF_DPDK_FLAGS})
  list(FILTER BYCORF_DPDK_FLAGS INCLUDE REGEX "^-l:librte_.*\\.a$")
  list(FILTER BYCORF_DPDK_SYSTEM_FLAGS EXCLUDE REGEX "^(-l:?lib?rte_|-lrte_|-Wl,|-L)")
  list(APPEND BYCORF_SPDK_LINK_FLAGS ${BYCORF_DPDK_FLAGS})
  list(APPEND BYCORF_DPDK_SYSTEM_FLAGS uuid numa)
  if (BYCORF_DPDK_STATIC_DEPS)
    bycorf_static_dpdk_dependencies()
  endif()
  # spdk_nvme/spdk_env_dpdk do not propagate the ISA-L archives from
  # spdk_syslibs.pc. They provide CRC/XOR symbols used by libspdk_util, so
  # retain the non-`-l` archive entries without pulling OpenSSL and other
  # system libraries into --whole-archive.
  execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env
      "PKG_CONFIG_PATH=${BYCORF_SPDK_PKG_CONFIG_PATH}"
      "${BYCORF_PKG_CONFIG_EXECUTABLE}" --libs-only-other --static
      spdk_syslibs
    OUTPUT_VARIABLE BYCORF_SPDK_SYSTEM_ARCHIVES_RAW
    OUTPUT_STRIP_TRAILING_WHITESPACE
    RESULT_VARIABLE BYCORF_SPDK_SYSTEM_ARCHIVES_RESULT
  )
  if (NOT BYCORF_SPDK_SYSTEM_ARCHIVES_RESULT EQUAL 0)
    message(FATAL_ERROR "pkg-config could not resolve SPDK system archives")
  endif()
  separate_arguments(BYCORF_SPDK_SYSTEM_ARCHIVES NATIVE_COMMAND
    "${BYCORF_SPDK_SYSTEM_ARCHIVES_RAW}")
  list(FILTER BYCORF_SPDK_SYSTEM_ARCHIVES EXCLUDE REGEX "^-pthread$")
  include(cmake/Freebsd.cmake)
  target_sources(bycorf PRIVATE
    src/io/dpdk_environment.cpp src/io/dpdk_memory_budget.cpp src/io/spdk_storage.cpp
    src/io/dpdk_backend.cpp src/net/socket_ops.cpp)
  target_include_directories(bycorf SYSTEM PUBLIC
    "${BYCORF_SPDK_SOURCE_DIR}/include"
    "${BYCORF_SPDK_SOURCE_DIR}/build/include"
    "${BYCORF_DPDK_PREFIX}/include"
  )
  target_link_libraries(bycorf PUBLIC
    # SPDK and DPDK discover transports and bus drivers through static
    # constructors.  Keep every object from these archives; otherwise the
    # linker drops the PCIe transport because no ordinary symbol references it.
    "-Wl,--whole-archive"
    "-Wl,-Bstatic"
    ${BYCORF_SPDK_LINK_FLAGS}
    "-Wl,--no-whole-archive"
    # ISA-L exports a generic gf_mul symbol that OpenSSL also defines. Keep
    # these archives outside --whole-archive so only SPDK's referenced CRC/XOR
    # objects are selected.
    ${BYCORF_SPDK_SYSTEM_ARCHIVES}
    "-Wl,-Bdynamic"
    ${BYCORF_DPDK_SYSTEM_FLAGS}
    # CMake de-duplicates imported targets in a final consumer's link line.
    # Keep this explicit archive scan after SPDK: spdk_sock_posix can introduce
    # TLS references after an earlier OpenSSL::SSL occurrence was discarded.
    "-Wl,${OPENSSL_SSL_LIBRARY},${OPENSSL_CRYPTO_LIBRARY}"
    OpenSSL::SSL
    OpenSSL::Crypto
    dl
    m
  )
endif()

add_library(bycorf::bycorf ALIAS bycorf)
add_library(bycorf::core ALIAS bycorf)
add_library(bycorf::io ALIAS bycorf)

function(bycorf_configure_core target bypass)
  # Worker and backend layouts differ. Reject graphs that pull both runtimes
  # into one consumer, even through intermediate static libraries.
  set_property(TARGET ${target} PROPERTY INTERFACE_BYCORF_KERNEL_BYPASS "${bypass}")
  set_property(TARGET ${target} APPEND PROPERTY
    COMPATIBLE_INTERFACE_BOOL BYCORF_KERNEL_BYPASS)
  target_compile_definitions(${target} PUBLIC
    # Public headers and consumers must agree on the backend-dependent layouts.
    # Export numeric capability switches, including zero when disabled.
    BYCORF_KERNEL_BYPASS=$<BOOL:${bypass}>
    BYCORF_ENABLE_RDMA=$<BOOL:${BYCORF_ENABLE_RDMA}>
    BYCORF_ENABLE_CROSS_CORE_LATENCY_TRACE=$<BOOL:${BYCORF_ENABLE_CROSS_CORE_LATENCY_TRACE}>
  )

  if (BYCORF_ENABLE_RDMA)
    target_link_libraries(${target} PUBLIC
      PkgConfig::BYCORF_IBVERBS PkgConfig::BYCORF_RDMACM)
  endif()

  target_include_directories(${target}
    PUBLIC
      ${CMAKE_CURRENT_SOURCE_DIR}/include
      ${CMAKE_CURRENT_SOURCE_DIR}/third_party  # vendored header-only spdlog
  )
  target_include_directories(${target} SYSTEM PUBLIC
    ${BYCORF_ABSEIL_SOURCE_DIR}
  )

  target_compile_features(${target} PUBLIC cxx_std_23)
  target_link_libraries(${target} PUBLIC
    bycorf_liburing
    absl::base
    absl::cleanup
    absl::flat_hash_map
    absl::status
    absl::statusor
  )
  target_link_libraries(${target} PRIVATE OpenSSL::SSL OpenSSL::Crypto absl::inlined_vector)

  # GCC lowers symmetric coroutine transfers to growing native calls unless
  # sibling-call optimization is enabled, including at -O0. Task is a public
  # header: consumers must compile their own coroutine bodies with this option.
  # Keep other Debug optimizations, assertions and debug information unchanged.
  target_compile_options(${target} PUBLIC
    $<$<COMPILE_LANG_AND_ID:CXX,GNU>:-foptimize-sibling-calls>)

  if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
    if (BYCORF_ENABLE_WERROR)
      target_compile_options(${target} PRIVATE -Werror)
    endif()
  endif()
endfunction()

bycorf_configure_core(bycorf "${BYCORF_KERNEL_BYPASS}")
if (BYCORF_KERNEL_BYPASS)
  # Build this second runtime only for consumers that explicitly request it.
  add_library(bycorf_kernel EXCLUDE_FROM_ALL ${BYCORF_CORE_SOURCES})
  bycorf_configure_core(bycorf_kernel OFF)
  add_library(bycorf::kernel ALIAS bycorf_kernel)
else()
  add_library(bycorf::kernel ALIAS bycorf)
endif()

# Optional RPC framework (built on bycorf's public net primitives). Separate target
# so apps that don't need RPC don't link it.
add_library(bycorf_rpc
  src/rpc/rpc.cpp
)
add_library(bycorf::rpc ALIAS bycorf_rpc)
target_link_libraries(bycorf_rpc PUBLIC bycorf::core)

if (BYCORF_BUILD_EXAMPLES)
  add_executable(bycorf_echo
    example/echo_server.cpp
  )
  target_link_libraries(bycorf_echo PRIVATE bycorf::core)

  add_executable(rpc_echo_server
    example/rpc_echo_server.cpp
  )
  target_link_libraries(rpc_echo_server PRIVATE bycorf::rpc)

  add_executable(rpc_bench
    example/rpc_bench.cpp
  )
  target_link_libraries(rpc_bench PRIVATE bycorf::rpc)

  if (BYCORF_ENABLE_RDMA)
    add_executable(bycorf_rdma_demo
      example/rdma_demo.cpp example/rdma_demo_session.cpp)
    target_link_libraries(bycorf_rdma_demo PRIVATE bycorf::core)
    if (CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
      target_compile_options(bycorf_rdma_demo PRIVATE -Wall -Wextra -Wpedantic)
      if (BYCORF_ENABLE_WERROR)
        target_compile_options(bycorf_rdma_demo PRIVATE -Werror)
      endif()
    endif()
  endif()
endif()

# Command-line probes keep their explicit environment/argument contracts. They
# are separate from automatic software regressions and never discovered by GTest.
if (BYCORF_BUILD_EXAMPLES OR BYCORF_BUILD_TESTS)
  add_executable(bycorf_backend_startup_check example/backend_startup_check.cpp)
  target_link_libraries(bycorf_backend_startup_check PRIVATE bycorf::core)

  if (BYCORF_KERNEL_BYPASS)
    add_executable(bycorf_backend_worker_check example/backend_worker_check.cpp)
    target_link_libraries(bycorf_backend_worker_check PRIVATE bycorf::core)

    find_package(Threads REQUIRED)
    add_executable(bycorf_freebsd_port_check tests/freebsd_port_check.cpp)
    target_link_libraries(bycorf_freebsd_port_check PRIVATE
      bycorf_freebsd Threads::Threads)
    add_executable(bycorf_freebsd_tcp_sequence_check tests/freebsd_tcp_sequence_check.cpp)
    target_link_libraries(bycorf_freebsd_tcp_sequence_check PRIVATE bycorf_freebsd)
  endif()
endif()

if (BYCORF_BUILD_TESTS)
  # Reuse a parent's GoogleTest targets when available. The pinned fallback
  # matches Lavik and is fetched only for test builds, never for library users.
  if (NOT TARGET GTest::gtest_main)
    include(FetchContent)
    FetchContent_Declare(googletest
      GIT_REPOSITORY https://github.com/google/googletest.git
      GIT_TAG 52eb8108c5bdec04579160ae17225d66034bd723 # v1.17.0
    )
    set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)
  endif()
  include(GoogleTest)
  enable_testing()

  function(bycorf_discover_tests target timeout labels)
    gtest_discover_tests(${target}
      TEST_PREFIX "bycorf_" NO_PRETTY_TYPES NO_PRETTY_VALUES
      PROPERTIES TIMEOUT ${timeout} ${ARGN})
    # GoogleTest's discovery helper flattens list-valued properties. Apply
    # labels after discovery, retaining every label and keeping the generated
    # CTest metadata self-contained for copied CI build bundles.
    set(labels_file "${CMAKE_CURRENT_BINARY_DIR}/${target}_labels.cmake")
    file(WRITE "${labels_file}"
      "if(DEFINED ${target}_TESTS)\n"
      "  set_tests_properties(\${${target}_TESTS} PROPERTIES LABELS \"${labels}\")\n"
      "endif()\n")
    set_property(DIRECTORY APPEND PROPERTY TEST_INCLUDE_FILES "${labels_file}")
  endfunction()

  add_executable(bycorf_unit_tests
    tests/cross_core_drain_test.cpp
    tests/worker_scheduler_test.cpp
    tests/received_buffer_queue_test.cpp
    tests/local_shared_ptr_test.cpp
    tests/backend_selection_test.cpp)
  target_link_libraries(bycorf_unit_tests PRIVATE bycorf::core GTest::gtest_main)
  bycorf_discover_tests(bycorf_unit_tests 30 "runtime;unit")

  if (BYCORF_KERNEL_BYPASS)
    # Exercise both implementations in separate processes in the same build.
    add_executable(bycorf_kernel_tests tests/backend_selection_test.cpp)
    target_link_libraries(bycorf_kernel_tests PRIVATE bycorf::kernel GTest::gtest_main)
    set_property(TARGET bycorf_kernel_tests PROPERTY BYCORF_KERNEL_BYPASS OFF)
    gtest_discover_tests(bycorf_kernel_tests TEST_PREFIX "bycorf_kernel_"
      PROPERTIES TIMEOUT 30 LABELS runtime)
  endif()

  # Inject failures only in this binary. Linker wrapping cannot intercept
  # allocation calls inside a prelinked shared library.
  if (NOT BUILD_SHARED_LIBS AND CMAKE_SIZEOF_VOID_P EQUAL 8)
    add_executable(bycorf_spawn_tests tests/worker_spawn_test.cpp)
    target_link_libraries(bycorf_spawn_tests PRIVATE bycorf::core GTest::gtest_main)
    target_link_options(bycorf_spawn_tests PRIVATE
      "LINKER:--wrap=_Znwm" "LINKER:--wrap=_Znam")
    bycorf_discover_tests(bycorf_spawn_tests 30 "runtime;unit")
  endif()

  if (BYCORF_ENABLE_RDMA)
    add_executable(bycorf_rdma_memory_tests tests/rdma_memory_test.cpp)
    target_link_libraries(bycorf_rdma_memory_tests PRIVATE bycorf::core GTest::gtest_main)
    foreach(symbol IN ITEMS ibv_get_device_list ibv_free_device_list
        ibv_get_device_name ibv_open_device ibv_close_device ibv_alloc_pd
        ibv_dealloc_pd ibv_reg_mr ibv_reg_mr_iova2 ibv_dereg_mr)
      target_link_options(bycorf_rdma_memory_tests PRIVATE "LINKER:--wrap=${symbol}")
    endforeach()
    bycorf_discover_tests(bycorf_rdma_memory_tests 30 "runtime;rdma;unit")

    add_executable(bycorf_rdma_rc_fake_tests tests/rdma_rc_test.cpp tests/rdma_fake.cpp
      example/rdma_demo_session.cpp)
    target_compile_definitions(bycorf_rdma_rc_fake_tests PRIVATE BYCORF_RDMA_FAKE=1)
    target_link_libraries(bycorf_rdma_rc_fake_tests PRIVATE bycorf::core GTest::gtest_main)
    foreach(symbol IN ITEMS rdma_create_event_channel rdma_destroy_event_channel
        rdma_create_id rdma_destroy_id rdma_bind_addr rdma_listen rdma_resolve_addr
        rdma_resolve_route rdma_connect rdma_accept rdma_establish rdma_disconnect
        rdma_reject rdma_get_cm_event rdma_ack_cm_event rdma_init_qp_attr
        ibv_get_device_name ibv_open_device ibv_close_device ibv_query_device
        ibv_alloc_pd ibv_dealloc_pd ibv_create_comp_channel ibv_destroy_comp_channel
        ibv_create_cq ibv_destroy_cq ibv_create_qp ibv_modify_qp ibv_destroy_qp
        ibv_get_cq_event ibv_ack_cq_events ibv_get_async_event ibv_ack_async_event
        ibv_reg_mr ibv_reg_mr_iova2 ibv_dereg_mr)
      target_link_options(bycorf_rdma_rc_fake_tests PRIVATE "LINKER:--wrap=${symbol}")
    endforeach()
    bycorf_discover_tests(bycorf_rdma_rc_fake_tests 30 "runtime;rdma;stub")

    add_executable(bycorf_rdma_rc_tests tests/rdma_rc_test.cpp
      example/rdma_demo_session.cpp)
    target_link_libraries(bycorf_rdma_rc_tests PRIVATE bycorf::core GTest::gtest_main)
    bycorf_discover_tests(bycorf_rdma_rc_tests 30 "runtime;rdma;integration")

    add_executable(bycorf_rdma_registration_tests tests/rdma_registration_test.cpp)
    target_link_libraries(bycorf_rdma_registration_tests PRIVATE bycorf::core GTest::gtest_main)
    bycorf_discover_tests(bycorf_rdma_registration_tests 30 "runtime;rdma;integration")

    find_package(Python3 COMPONENTS Interpreter QUIET)
    if (Python3_Interpreter_FOUND)
      add_test(NAME bycorf_RdmaIntegrationRunner
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/rdma_integration_test.py)
      set_tests_properties(bycorf_RdmaIntegrationRunner PROPERTIES
        TIMEOUT 30 LABELS "rdma;unit")
    endif()
  endif()

  add_executable(bycorf_dpdk_memory_budget_tests
    tests/dpdk_memory_budget_test.cpp src/io/dpdk_memory_budget.cpp)
  target_link_libraries(bycorf_dpdk_memory_budget_tests PRIVATE
    absl::status absl::strings GTest::gtest_main)
  target_include_directories(bycorf_dpdk_memory_budget_tests PRIVATE src/io)
  bycorf_discover_tests(bycorf_dpdk_memory_budget_tests 30 "runtime;net;unit")

  add_executable(bycorf_dpdk_socket_table_tests tests/dpdk_socket_table_test.cpp)
  target_link_libraries(bycorf_dpdk_socket_table_tests PRIVATE GTest::gtest_main)
  target_include_directories(bycorf_dpdk_socket_table_tests PRIVATE src/io)
  bycorf_discover_tests(bycorf_dpdk_socket_table_tests 30 "runtime;net;unit")

  add_executable(bycorf_task_tests tests/task_transfer_test.cpp
    src/runtime/coroutine_frame_pool.cpp)
  target_link_libraries(bycorf_task_tests PRIVATE GTest::gtest)
  target_include_directories(bycorf_task_tests PRIVATE include)
  # Use this build's real optimization level and public coroutine compile
  # policy. The test supplies scheduler hooks, so it must not link Worker.
  target_compile_options(bycorf_task_tests PRIVATE
    $<TARGET_PROPERTY:bycorf,INTERFACE_COMPILE_OPTIONS>)
  bycorf_discover_tests(bycorf_task_tests 30 "runtime;task")

  add_executable(bycorf_runtime_tests
    tests/connect_timer_test.cpp
    tests/connection_storage_test.cpp
    tests/http_service_test.cpp
    tests/tcp_buffered_read_test.cpp
    tests/io_uring_backpressure_test.cpp
    tests/worker_wait_test.cpp)
  target_link_libraries(bycorf_runtime_tests PRIVATE bycorf::core GTest::gtest_main)
  bycorf_discover_tests(bycorf_runtime_tests 90 "runtime;net;io_uring")

  if (BYCORF_KERNEL_BYPASS)
    add_executable(bycorf_dpdk_handle_reuse_tests tests/dpdk_handle_reuse_test.cpp)
    target_link_libraries(bycorf_dpdk_handle_reuse_tests PRIVATE
      bycorf::core GTest::gtest_main)
    target_include_directories(bycorf_dpdk_handle_reuse_tests PRIVATE src/io)
    target_link_options(bycorf_dpdk_handle_reuse_tests PRIVATE
      "LINKER:--wrap=bycorf_bsd_send" "LINKER:--wrap=bycorf_bsd_sendv"
      "LINKER:--wrap=bycorf_bsd_connect")
    bycorf_discover_tests(bycorf_dpdk_handle_reuse_tests 30 "runtime;net;dpdk;stub")

    add_executable(bycorf_dpdk_memory_startup_tests
      tests/dpdk_memory_startup_test.cpp)
    target_link_libraries(bycorf_dpdk_memory_startup_tests PRIVATE
      bycorf::core GTest::gtest_main)
    target_compile_options(bycorf_dpdk_memory_startup_tests PRIVATE
      ${BYCORF_DPDK_COMPILE_FLAGS})
    foreach(symbol IN ITEMS rte_malloc_get_socket_stats rte_eth_dev_info_get)
      target_link_options(bycorf_dpdk_memory_startup_tests PRIVATE
        "LINKER:--wrap=${symbol}")
    endforeach()
    bycorf_discover_tests(bycorf_dpdk_memory_startup_tests 30 "runtime;net;dpdk;stub"
      RUN_SERIAL TRUE)

    add_executable(bycorf_dpdk_adaptive_tests tests/dpdk_adaptive_test.cpp)
    target_link_libraries(bycorf_dpdk_adaptive_tests PRIVATE bycorf::core GTest::gtest_main)
    target_include_directories(bycorf_dpdk_adaptive_tests PRIVATE
      "${BYCORF_DPDK_PREFIX}/include")
    target_compile_options(bycorf_dpdk_adaptive_tests PRIVATE
      ${BYCORF_DPDK_COMPILE_FLAGS})
    foreach(symbol IN ITEMS rte_eth_dev_configure rte_eth_dev_info_get
        rte_eth_dev_rx_intr_ctl_q_get_fd rte_eth_dev_rx_intr_enable
        rte_eth_dev_rx_intr_disable bycorf_bsd_deadline_ns
        io_uring_submit_and_get_events)
      target_link_options(bycorf_dpdk_adaptive_tests PRIVATE
        "LINKER:--wrap=${symbol}")
    endforeach()
    bycorf_discover_tests(bycorf_dpdk_adaptive_tests 30 "runtime;net;dpdk;stub"
      RUN_SERIAL TRUE)

    # Explicit hardware paths/allowlists are required; do not run in ctest.
    add_executable(bycorf_spdk_backpressure_check tests/spdk_backpressure_check.cpp)
    target_link_libraries(bycorf_spdk_backpressure_check PRIVATE bycorf::core)

    # Run the real backend against link-time NVMe stubs in hosted CI. Keep
    # device emulation out of the production request path and use SPDK's own
    # headers so API changes also type-check the stub signatures.
    add_executable(bycorf_spdk_backpressure_tests
      tests/spdk_backpressure_stub_test.cpp)
    target_link_libraries(bycorf_spdk_backpressure_tests PRIVATE bycorf::core GTest::gtest_main)
    target_include_directories(bycorf_spdk_backpressure_tests PRIVATE
      "${BYCORF_SPDK_SOURCE_DIR}/include")
    foreach(symbol IN ITEMS
        spdk_env_init spdk_nvme_probe spdk_nvme_ctrlr_get_ns
        spdk_nvme_ns_is_active spdk_nvme_ns_get_sector_size spdk_nvme_ns_get_size
        spdk_nvme_ctrlr_get_data spdk_nvme_ctrlr_alloc_io_qpair
        spdk_nvme_ctrlr_free_io_qpair spdk_nvme_qpair_get_num_outstanding_reqs
        spdk_nvme_qpair_process_completions spdk_nvme_ns_cmd_read
        spdk_nvme_ns_cmd_write spdk_nvme_ns_cmd_flush)
      target_link_options(bycorf_spdk_backpressure_tests PRIVATE
        "LINKER:--wrap=${symbol}")
    endforeach()
    bycorf_discover_tests(bycorf_spdk_backpressure_tests 30 "runtime;storage;spdk;stub")

    # Exercise callouts with a fake clock without exporting private symbols.
    add_custom_command(OUTPUT "${BYCORF_FREEBSD_DIR}/timer_test.o"
      COMMAND "${BYCORF_FREEBSD_CC}" "@${BYCORF_FREEBSD_DIR}/compile.rsp"
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/freebsd_timer_test.c"
        -o "${BYCORF_FREEBSD_DIR}/timer_test.o"
      DEPENDS "${BYCORF_FREEBSD_ARCHIVE}" tests/freebsd_timer_test.c VERBATIM)
    add_executable(bycorf_freebsd_timer_test "${BYCORF_FREEBSD_DIR}/timer_test.o"
      "${BYCORF_FREEBSD_DIR}/src_io_freebsd_timers.c.o")
    set_target_properties(bycorf_freebsd_timer_test PROPERTIES LINKER_LANGUAGE C)
    target_link_options(bycorf_freebsd_timer_test PRIVATE "LINKER:--gc-sections")
    add_test(NAME FreeBsd.CalloutWheel COMMAND bycorf_freebsd_timer_test)
    set_tests_properties(FreeBsd.CalloutWheel PROPERTIES TIMEOUT 15 LABELS "runtime;net;freebsd")

    add_executable(bycorf_freebsd_local_connect_tests
      tests/freebsd_local_connect_test.cpp)
    target_link_libraries(bycorf_freebsd_local_connect_tests PRIVATE bycorf_freebsd GTest::gtest_main)
    bycorf_discover_tests(bycorf_freebsd_local_connect_tests 15 "runtime;net;freebsd")
  endif()
endif()
