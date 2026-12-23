cmake_minimum_required(VERSION 3.20)
project(FluxMQ VERSION 0.1.0 LANGUAGES CXX)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)
add_library(fluxmq_core STATIC src/core/broker.cpp src/storage/segmented_log.cpp)
target_include_directories(fluxmq_core PUBLIC src)
target_compile_features(fluxmq_core PUBLIC cxx_std_20)
target_link_libraries(fluxmq_core PUBLIC Threads::Threads)
