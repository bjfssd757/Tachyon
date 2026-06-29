cmake_minimum_required(VERSION 3.20)
project(Tachyon LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

set(SOURCES
    src/Tachyon.cpp
)

add_library(Tachyon STATIC ${SOURCES})

target_include_directories(Tachyon PUBLIC 
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
)

# find_package(TBB CONFIG REQUIRED)

# target_link_libraries(Tachyon PUBLIC
#     TBB::tbb
# )

enable_testing()

if(NOT CMAKE_BUILD_TYPE STREQUAL "Release")
    add_subdirectory(test)
endif()
