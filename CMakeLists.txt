cmake_minimum_required(VERSION 3.20)
project(FluxMQ VERSION 0.1.0 LANGUAGES CXX)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)
add_library(fluxmq_core STATIC src/core/broker.cpp src/storage/segmented_log.cpp)
target_include_directories(fluxmq_core PUBLIC src)
target_compile_features(fluxmq_core PUBLIC cxx_std_20)
target_link_libraries(fluxmq_core PUBLIC Threads::Threads)

add_library(fluxmq_net STATIC src/net/replica_state.cpp src/net/protocol.cpp src/net/replication.cpp src/net/tcp.cpp)
target_link_libraries(fluxmq_net PUBLIC fluxmq_core)

add_executable(fluxmq src/main.cpp)
target_link_libraries(fluxmq PRIVATE fluxmq_net)
target_compile_definitions(fluxmq PRIVATE FLUXMQ_VERSION="${PROJECT_VERSION}")

include(CTest)
if(BUILD_TESTING)
    add_executable(broker_test tests/broker_test.cpp)
    target_link_libraries(broker_test PRIVATE fluxmq_core)
    add_test(NAME broker_contract COMMAND broker_test)
endif()

find_package(Python3 3.8 COMPONENTS Interpreter)
if(BUILD_TESTING AND Python3_Interpreter_FOUND)
    add_test(NAME tcp_protocol COMMAND Python3::Interpreter -B ${CMAKE_CURRENT_SOURCE_DIR}/tests/tcp_test.py $<TARGET_FILE:fluxmq> )
    set_tests_properties(tcp_protocol PROPERTIES TIMEOUT 45)
endif()
