cmake_minimum_required(VERSION 3.20)
project(Tachyon LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

set(SOURCES
    src/scheduler.cpp
)

add_library(Tachyon STATIC ${SOURCES})

find_package(TBB CONFIG REQUIRED)
find_package(GTest CONFIG REQUIRED)

target_link_libraries(Tachyon PRIVATE
    GTest::gtest 
    GTest::gtest_main 
    GTest::gmock 
    GTest::gmock_main

    TBB::tbb
)
