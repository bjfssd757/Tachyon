cmake_minimum_required(VERSION 3.20)
project(TachyonTest LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

set(SOURCES
    main.cpp
)

add_executable(TachyonTest ${SOURCES})

find_package(GTest CONFIG REQUIRED)

target_link_libraries(TachyonTest PRIVATE
    Tachyon
    GTest::gtest 
    GTest::gtest_main 
    GTest::gmock 
    GTest::gmock_main
)

include(GoogleTest)
gtest_discover_tests(TachyonTest)