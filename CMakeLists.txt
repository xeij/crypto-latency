cmake_minimum_required(VERSION 3.24)
project(crypto_latency CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo)
endif()
cmake_policy(SET CMP0135 NEW)

# Homebrew's OpenSSL on macOS (Apple ships LibreSSL headers only).
list(APPEND CMAKE_PREFIX_PATH /opt/homebrew/opt/openssl@3 /usr/local/opt/openssl@3)
find_package(OpenSSL 3 REQUIRED)
find_package(CURL REQUIRED)
find_package(Threads REQUIRED)

include(FetchContent)
FetchContent_Declare(simdjson
  URL https://github.com/simdjson/simdjson/archive/refs/tags/v4.6.6.tar.gz
  FIND_PACKAGE_ARGS)
FetchContent_Declare(Catch2
  URL https://github.com/catchorg/Catch2/archive/refs/tags/v3.7.1.tar.gz
  FIND_PACKAGE_ARGS 3)
FetchContent_MakeAvailable(simdjson Catch2)

add_compile_options(-Wall -Wextra)

add_library(latcore src/venues.cpp)
target_include_directories(latcore PUBLIC src)
target_link_libraries(latcore PUBLIC simdjson::simdjson)

add_library(latnet src/net.cpp)
target_include_directories(latnet PUBLIC src)
target_link_libraries(latnet PUBLIC OpenSSL::SSL OpenSSL::Crypto CURL::libcurl)

add_executable(latcap src/main.cpp)
target_link_libraries(latcap PRIVATE latcore latnet Threads::Threads)

enable_testing()
add_executable(tests tests/test_parse.cpp tests/test_venues.cpp tests/test_net.cpp)
target_link_libraries(tests PRIVATE latcore latnet Catch2::Catch2WithMain Threads::Threads)
target_compile_definitions(tests PRIVATE SAMPLES_DIR="${CMAKE_CURRENT_SOURCE_DIR}/tests/samples")
add_test(NAME tests COMMAND tests)
