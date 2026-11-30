cmake_minimum_required(VERSION 3.16)
project(TelemetryPipeline CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
add_compile_options(-Wall -Wextra -Werror -Wpedantic)

find_package(Threads REQUIRED)

include(FetchContent)
FetchContent_Declare(googletest
  URL https://github.com/google/googletest/archive/refs/tags/v1.14.0.zip)
FetchContent_MakeAvailable(googletest)

add_executable(pipeline src/main.cpp)
target_include_directories(pipeline PRIVATE include)
target_link_libraries(pipeline Threads::Threads)

enable_testing()
add_executable(unit_tests tests/tests_queue.cpp)
target_include_directories(unit_tests PRIVATE include)
target_link_libraries(unit_tests GTest::gtest_main Threads::Threads)
add_test(NAME unit COMMAND unit_tests)