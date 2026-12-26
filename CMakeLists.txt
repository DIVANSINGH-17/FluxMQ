cmake_minimum_required(VERSION 3.20)
project(FluxMQ VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)
add_library(fluxmq_core STATIC src/core/broker.cpp src/storage/segmented_log.cpp)
target_include_directories(fluxmq_core PUBLIC src)
target_compile_features(fluxmq_core PUBLIC cxx_std_20)
target_link_libraries(fluxmq_core PUBLIC Threads::Threads)

add_library(fluxmq_net STATIC src/net/protocol.cpp src/net/tcp.cpp src/net/replication.cpp
            src/net/replica_state.cpp)
target_link_libraries(fluxmq_net PUBLIC fluxmq_core)
add_executable(fluxmq src/main.cpp)
target_link_libraries(fluxmq PRIVATE fluxmq_net)
target_compile_definitions(fluxmq PRIVATE FLUXMQ_VERSION="${PROJECT_VERSION}")
if(CMAKE_CXX_COMPILER_ID MATCHES "^(AppleClang|Clang|GNU)$")
    target_compile_options(fluxmq_core PRIVATE -Wall -Wextra -Wpedantic)
    target_compile_options(fluxmq_net PRIVATE -Wall -Wextra -Wpedantic)
    target_compile_options(fluxmq PRIVATE -Wall -Wextra -Wpedantic)
endif()

# Load generator for bench/run.py. Build it in Release mode before measuring.
option(FLUXMQ_BENCHMARKS "Build the load generator" OFF)
if(FLUXMQ_BENCHMARKS)
    add_executable(fluxmq_load bench/load.cpp)
    target_link_libraries(fluxmq_load PRIVATE fluxmq_net)
endif()

include(CTest)
if(BUILD_TESTING)
    add_executable(broker_test tests/broker_test.cpp)
    target_link_libraries(broker_test PRIVATE fluxmq_core)
    add_test(NAME broker_contract COMMAND broker_test)

    add_test(NAME cli_version COMMAND fluxmq --version)
    set_tests_properties(cli_version PROPERTIES PASS_REGULAR_EXPRESSION "FluxMQ ${PROJECT_VERSION}")
    add_test(NAME cli_unknown_argument COMMAND fluxmq --unknown)
    set_tests_properties(cli_unknown_argument PROPERTIES WILL_FAIL TRUE)

    find_package(Python3 3.8 COMPONENTS Interpreter)
    if(Python3_Interpreter_FOUND)
        add_test(NAME tcp_protocol
                 COMMAND Python3::Interpreter -B ${CMAKE_CURRENT_SOURCE_DIR}/tests/tcp_test.py $<TARGET_FILE:fluxmq>)
        add_test(NAME replication
                 COMMAND Python3::Interpreter -B ${CMAKE_CURRENT_SOURCE_DIR}/tests/replication_test.py $<TARGET_FILE:fluxmq> ReplicationTest)
        add_test(NAME catch_up
                 COMMAND Python3::Interpreter -B ${CMAKE_CURRENT_SOURCE_DIR}/tests/replication_test.py $<TARGET_FILE:fluxmq> CatchUpTest)
        add_test(NAME failover
                 COMMAND Python3::Interpreter -B ${CMAKE_CURRENT_SOURCE_DIR}/tests/replication_test.py $<TARGET_FILE:fluxmq> FailoverTest)
        set_tests_properties(tcp_protocol replication catch_up failover PROPERTIES TIMEOUT 45)
    endif()
endif()
