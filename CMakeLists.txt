cmake_minimum_required(VERSION 3.16)
project(cache_server CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
add_compile_options(-Wall -Wextra)

find_package(Threads REQUIRED)

# Everything except main.cpp goes in a library so tests can link against it.
add_library(cache_core
  src/RedisDatabase.cpp
  src/RedisCommandHandler.cpp
  src/RedisServer.cpp
  src/Runtime.cpp)
target_include_directories(cache_core PUBLIC include)
target_link_libraries(cache_core PUBLIC Threads::Threads)

add_executable(my_redis_server src/main.cpp)
target_link_libraries(my_redis_server PRIVATE cache_core)

option(BUILD_TESTS "Build unit tests" ON)
if(BUILD_TESTS)
  include(FetchContent)
  FetchContent_Declare(googletest
    URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE)
  FetchContent_MakeAvailable(googletest)
  enable_testing()
  add_executable(unit_tests
    tests/database_test.cpp
    tests/protocol_test.cpp)
  target_link_libraries(unit_tests PRIVATE cache_core GTest::gtest_main)
  include(GoogleTest)
  gtest_discover_tests(unit_tests)
endif()
