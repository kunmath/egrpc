cmake_minimum_required(VERSION 3.16)
project(egrpc VERSION 0.1.0 LANGUAGES CXX)

# ---------------------------------------------------------------------------
# Language standard: C++17, no compiler extensions.
# ---------------------------------------------------------------------------
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
include(CheckIPOSupported)

option(EGRPC_ENABLE_LTO "Enable Link-Time Optimization for libegrpc" OFF)

# ---------------------------------------------------------------------------
# Sanitizer knob (applied globally to compile AND link when non-empty).
# ---------------------------------------------------------------------------
set(EGRPC_SANITIZE "" CACHE STRING
  "Comma-separated sanitizers, e.g. address,undefined or thread")
if(EGRPC_SANITIZE)
  add_compile_options(-fsanitize=${EGRPC_SANITIZE} -fno-omit-frame-pointer)
  add_link_options(-fsanitize=${EGRPC_SANITIZE} -fno-omit-frame-pointer)
endif()

# ---------------------------------------------------------------------------
# Dependencies — SYSTEM ONLY. Fail hard if missing (no vendoring/FetchContent).
# libegrpc itself has zero protobuf linkage; consumers link protobuf-lite or
# full protobuf according to their generated .pb.{h,cc} files.
# ---------------------------------------------------------------------------
find_package(OpenSSL REQUIRED)
find_package(Nghttp2 REQUIRED)
set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

# ---------------------------------------------------------------------------
# Warnings-as-errors interface target (reusable by the test dir).
# ---------------------------------------------------------------------------
add_library(egrpc_warnings INTERFACE)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  target_compile_options(egrpc_warnings INTERFACE -Wall -Wextra -Werror)
endif()

# ---------------------------------------------------------------------------
# Sources (explicit — no globbing).
# ---------------------------------------------------------------------------
set(EGRPC_SOURCES
  src/transport/tls_socket.cc
  src/transport/dns_resolver.cc
  src/transport/http2_session.cc
  src/transport/timer_heap.cc
  src/transport/wakeup.cc
  src/core/event_thread.cc
  src/core/channel_impl.cc
  src/core/call_state.cc
  src/core/grpc_wire.cc
  src/core/backoff.cc
  src/api/channel.cc
  src/api/create_channel.cc
  src/api/credentials.cc
  src/api/log.cc
  src/api/channel_config.cc
)

# ---------------------------------------------------------------------------
# One object library, compiled once with PIC, feeding both static and shared.
# ---------------------------------------------------------------------------
add_library(egrpc_objects OBJECT ${EGRPC_SOURCES})
set_target_properties(egrpc_objects PROPERTIES POSITION_INDEPENDENT_CODE ON)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  target_compile_options(egrpc_objects PRIVATE -ffunction-sections -fdata-sections)
endif()
set(_egrpc_ipo_ok FALSE)
if(EGRPC_ENABLE_LTO AND NOT EGRPC_SANITIZE)
  check_ipo_supported(RESULT _egrpc_ipo_ok OUTPUT _egrpc_ipo_err)
  if(_egrpc_ipo_ok)
    set_target_properties(egrpc_objects PROPERTIES INTERPROCEDURAL_OPTIMIZATION ON)
  else()
    message(WARNING "EGRPC_ENABLE_LTO requested but IPO not supported: ${_egrpc_ipo_err}")
  endif()
endif()
# Internal headers live next to the sources (src/transport/..., src/core/...).
target_include_directories(egrpc_objects PRIVATE
  ${CMAKE_CURRENT_SOURCE_DIR}/include
  ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_link_libraries(egrpc_objects PRIVATE
  OpenSSL::SSL
  OpenSSL::Crypto
  nghttp2::nghttp2
  Threads::Threads
  egrpc_warnings
)

# Static and shared libraries built from the shared object set.
add_library(egrpc_static STATIC $<TARGET_OBJECTS:egrpc_objects>)
add_library(egrpc_shared SHARED $<TARGET_OBJECTS:egrpc_objects>)

foreach(_lib egrpc_static egrpc_shared)
  set_target_properties(${_lib} PROPERTIES OUTPUT_NAME egrpc)
  target_compile_features(${_lib} PUBLIC cxx_std_17)
  target_include_directories(${_lib} PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  )
endforeach()

# Shared library hides its private transport deps; static archives propagate them.
target_link_libraries(egrpc_shared PRIVATE
  OpenSSL::SSL
  OpenSSL::Crypto
  nghttp2::nghttp2
  Threads::Threads
)
target_link_libraries(egrpc_static PUBLIC
  OpenSSL::SSL
  OpenSSL::Crypto
  nghttp2::nghttp2
  Threads::Threads
)

set_target_properties(egrpc_shared PROPERTIES
  VERSION ${PROJECT_VERSION}
  SOVERSION 0
)
if(UNIX AND NOT APPLE AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  target_link_options(egrpc_shared PRIVATE
    -Wl,--gc-sections
    -Wl,-Bsymbolic-functions
    "-Wl,--version-script=${CMAKE_CURRENT_SOURCE_DIR}/cmake/libegrpc.map"
  )
  set_property(TARGET egrpc_shared APPEND PROPERTY
    LINK_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/cmake/libegrpc.map"
  )
endif()
if(EGRPC_ENABLE_LTO AND NOT EGRPC_SANITIZE AND _egrpc_ipo_ok)
  set_target_properties(egrpc_shared PROPERTIES INTERPROCEDURAL_OPTIMIZATION ON)
endif()

# Namespaced aliases matching the installed CMake package targets
# (enables add_subdirectory / FetchContent consumers to use egrpc::egrpc).
add_library(egrpc::egrpc_shared ALIAS egrpc_shared)
add_library(egrpc::egrpc_static ALIAS egrpc_static)
add_library(egrpc::egrpc ALIAS egrpc_shared)

# ---------------------------------------------------------------------------
# Tests & examples: default ON only when egrpc is the top-level project.
# ---------------------------------------------------------------------------
if(CMAKE_SOURCE_DIR STREQUAL PROJECT_SOURCE_DIR)
  set(_egrpc_is_top ON)
else()
  set(_egrpc_is_top OFF)
endif()
option(EGRPC_BUILD_TESTS "Build unit tests" ${_egrpc_is_top})
option(EGRPC_BUILD_EXAMPLES "Build examples (M4 shim acceptance)" ${_egrpc_is_top})

if(EGRPC_BUILD_TESTS OR EGRPC_BUILD_EXAMPLES)
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(ProtobufLite REQUIRED IMPORTED_TARGET protobuf-lite)
endif()

if(EGRPC_BUILD_TESTS)
  include(CTest)
  add_subdirectory(tests/unit)
  add_subdirectory(tests/integration)
  add_subdirectory(tests/interop)
endif()

if(EGRPC_BUILD_EXAMPLES)
  add_subdirectory(examples/route_guide)
  add_subdirectory(examples/resilient_subscribe)
endif()

# ---------------------------------------------------------------------------
# Install rules (libraries, headers, CMake package config, pkg-config).
# Export shared and static libraries separately so Yocto/Linux SDKs shipping
# only -dev (shared library, no -staticdev archive) can still find_package(egrpc).
# ---------------------------------------------------------------------------
install(TARGETS egrpc_shared
  EXPORT egrpcSharedTargets
  LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
  RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)
install(TARGETS egrpc_static
  EXPORT egrpcStaticTargets
  ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
)

install(DIRECTORY include/grpc include/grpcpp include/egrpc
  DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
)

set(_egrpc_cmake_dir "${CMAKE_INSTALL_LIBDIR}/cmake/egrpc")
install(EXPORT egrpcSharedTargets
  FILE egrpcSharedTargets.cmake
  NAMESPACE egrpc::
  DESTINATION "${_egrpc_cmake_dir}"
)
install(EXPORT egrpcStaticTargets
  FILE egrpcStaticTargets.cmake
  NAMESPACE egrpc::
  DESTINATION "${_egrpc_cmake_dir}"
)
configure_package_config_file(
  ${CMAKE_CURRENT_SOURCE_DIR}/cmake/egrpcConfig.cmake.in
  ${CMAKE_CURRENT_BINARY_DIR}/egrpcConfig.cmake
  INSTALL_DESTINATION "${_egrpc_cmake_dir}"
)
write_basic_package_version_file(
  ${CMAKE_CURRENT_BINARY_DIR}/egrpcConfigVersion.cmake
  VERSION ${PROJECT_VERSION}
  COMPATIBILITY SameMinorVersion
)
install(FILES
  ${CMAKE_CURRENT_BINARY_DIR}/egrpcConfig.cmake
  ${CMAKE_CURRENT_BINARY_DIR}/egrpcConfigVersion.cmake
  ${CMAKE_CURRENT_SOURCE_DIR}/cmake/FindNghttp2.cmake
  DESTINATION "${_egrpc_cmake_dir}"
)

if(IS_ABSOLUTE "${CMAKE_INSTALL_LIBDIR}")
  set(EGRPC_PC_LIBDIR "${CMAKE_INSTALL_LIBDIR}")
else()
  set(EGRPC_PC_LIBDIR "\${exec_prefix}/${CMAKE_INSTALL_LIBDIR}")
endif()
if(IS_ABSOLUTE "${CMAKE_INSTALL_INCLUDEDIR}")
  set(EGRPC_PC_INCLUDEDIR "${CMAKE_INSTALL_INCLUDEDIR}")
else()
  set(EGRPC_PC_INCLUDEDIR "\${prefix}/${CMAKE_INSTALL_INCLUDEDIR}")
endif()
configure_file(${CMAKE_CURRENT_SOURCE_DIR}/cmake/egrpc.pc.in
  ${CMAKE_CURRENT_BINARY_DIR}/egrpc.pc @ONLY)
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/egrpc.pc
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig
)
