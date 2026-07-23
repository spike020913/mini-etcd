cmake_minimum_required(VERSION 3.16)
project(mini-etcd CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo)
endif()
add_compile_options(-Wall -Wextra -Wno-unused-parameter)

find_package(Threads REQUIRED)

# ---------------------------------------------------------------------------
# Core library: LSM storage engine + raft consensus + state machine.
# Deliberately free of protobuf/gRPC — the consensus core talks through the
# Transport interface, so it unit-tests without any RPC stack.
# ---------------------------------------------------------------------------
add_library(minietcd_core STATIC
  src/common/crc32c.cc
  src/common/dirpack.cc
  src/storage/bloom.cc
  src/storage/memtable.cc
  src/storage/wal.cc
  src/storage/sstable.cc
  src/storage/manifest.cc
  src/storage/db.cc
  src/raft/raft_log.cc
  src/raft/raft.cc
  src/server/kv_state_machine.cc
)
target_include_directories(minietcd_core PUBLIC src ${CMAKE_SOURCE_DIR})
target_link_libraries(minietcd_core PUBLIC Threads::Threads)

# ---------------------------------------------------------------------------
# Tests that need no RPC stack (storage engine; raft with an in-process
# chaos transport doing partitions/crashes/snapshots).
# ---------------------------------------------------------------------------
enable_testing()
foreach(t storage_test raft_test)
  add_executable(${t} tests/${t}.cc)
  target_link_libraries(${t} PRIVATE minietcd_core)
  add_test(NAME ${t} COMMAND ${t})
endforeach()
set_tests_properties(storage_test PROPERTIES TIMEOUT 120)
set_tests_properties(raft_test PROPERTIES TIMEOUT 300)

# Core benchmarks (no RPC stack): engine-only and consensus-path.
add_executable(engine-bench bench/engine_bench.cc)
target_link_libraries(engine-bench PRIVATE minietcd_core)
add_executable(raft-bench bench/raft_bench.cc)
target_link_libraries(raft-bench PRIVATE minietcd_core)

# ---------------------------------------------------------------------------
# gRPC edge: server binaries, CLI, bench, e2e test.
# Path 1: CMake config packages (Homebrew macOS / grpc built from source).
# Path 2: pkg-config (Debian/Ubuntu: libgrpc++-dev protobuf-compiler-grpc).
# ---------------------------------------------------------------------------
find_package(gRPC CONFIG QUIET)
if(gRPC_FOUND)
  message(STATUS "gRPC: CMake config package")
  find_package(Protobuf CONFIG QUIET)
  if(NOT Protobuf_FOUND)
    find_package(Protobuf QUIET)
  endif()
  set(GRPC_LIBS gRPC::grpc++)
  if(TARGET protobuf::libprotobuf)
    list(APPEND GRPC_LIBS protobuf::libprotobuf)
  else()
    list(APPEND GRPC_LIBS ${Protobuf_LIBRARIES})
  endif()
  set(GRPC_INCLUDE_DIRS ${Protobuf_INCLUDE_DIRS})
  set(HAVE_GRPC TRUE)
else()
  find_package(PkgConfig QUIET)
  if(PkgConfig_FOUND)
    pkg_check_modules(GRPCPP grpc++)
    pkg_check_modules(PB protobuf)
  endif()
  if(GRPCPP_FOUND AND PB_FOUND)
    message(STATUS "gRPC: pkg-config")
    set(GRPC_LIBS ${GRPCPP_LINK_LIBRARIES} ${PB_LINK_LIBRARIES})
    set(GRPC_INCLUDE_DIRS ${GRPCPP_INCLUDE_DIRS} ${PB_INCLUDE_DIRS})
    set(HAVE_GRPC TRUE)
  else()
    set(HAVE_GRPC FALSE)
  endif()
endif()

find_program(PROTOC_EXECUTABLE protoc)
find_program(GRPC_CPP_PLUGIN grpc_cpp_plugin)
if(NOT PROTOC_EXECUTABLE OR NOT GRPC_CPP_PLUGIN)
  set(HAVE_GRPC FALSE)
endif()

if(NOT HAVE_GRPC)
  message(WARNING
    "gRPC/protobuf not found: building core library + storage/raft tests only.\n"
    "To build the server, CLI and bench:\n"
    "  macOS:  brew install grpc protobuf pkg-config\n"
    "  Ubuntu: apt install libgrpc++-dev libprotobuf-dev protobuf-compiler protobuf-compiler-grpc pkg-config")
  return()
endif()

# Generate protobuf + gRPC stubs.
set(GEN_DIR ${CMAKE_BINARY_DIR}/gen)
file(MAKE_DIRECTORY ${GEN_DIR})
set(PROTO_SRCS "")
foreach(proto_name kv raft)
  set(proto_file ${CMAKE_SOURCE_DIR}/proto/${proto_name}.proto)
  add_custom_command(
    OUTPUT ${GEN_DIR}/${proto_name}.pb.cc ${GEN_DIR}/${proto_name}.pb.h
           ${GEN_DIR}/${proto_name}.grpc.pb.cc ${GEN_DIR}/${proto_name}.grpc.pb.h
    COMMAND ${PROTOC_EXECUTABLE}
      --proto_path=${CMAKE_SOURCE_DIR}/proto
      --cpp_out=${GEN_DIR}
      --grpc_out=${GEN_DIR}
      --plugin=protoc-gen-grpc=${GRPC_CPP_PLUGIN}
      ${proto_file}
    DEPENDS ${proto_file}
    COMMENT "protoc ${proto_name}.proto")
  list(APPEND PROTO_SRCS ${GEN_DIR}/${proto_name}.pb.cc ${GEN_DIR}/${proto_name}.grpc.pb.cc)
endforeach()

add_library(minietcd_proto STATIC ${PROTO_SRCS})
target_include_directories(minietcd_proto PUBLIC ${GEN_DIR} ${GRPC_INCLUDE_DIRS})
target_link_libraries(minietcd_proto PUBLIC ${GRPC_LIBS})

add_library(minietcd_server STATIC
  src/server/grpc_transport.cc
  src/server/node.cc
)
target_link_libraries(minietcd_server PUBLIC minietcd_core minietcd_proto)

add_executable(mini-etcd src/server/main.cc)
target_link_libraries(mini-etcd PRIVATE minietcd_server)

add_executable(mini-etcd-cli src/client/cli_main.cc)
target_link_libraries(mini-etcd-cli PRIVATE minietcd_server)

add_executable(mini-etcd-bench bench/ycsb_bench.cc)
target_link_libraries(mini-etcd-bench PRIVATE minietcd_server)

add_executable(e2e_test tests/e2e_test.cc)
target_link_libraries(e2e_test PRIVATE minietcd_server)
add_test(NAME e2e_test COMMAND e2e_test)
set_tests_properties(e2e_test PROPERTIES TIMEOUT 300)
