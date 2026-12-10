cmake_minimum_required(VERSION 3.20)
project(minikv VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(MINIKV_SANITIZE "Build with AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
option(MINIKV_TSAN "Build with ThreadSanitizer" OFF)

add_compile_options(-Wall -Wextra -Wpedantic -Wshadow -Wconversion -Werror)
if(MINIKV_SANITIZE)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -fno-sanitize-recover=undefined)
  add_link_options(-fsanitize=address,undefined)
endif()
if(MINIKV_TSAN)
  add_compile_options(-fsanitize=thread)
  add_link_options(-fsanitize=thread)
endif()

add_library(minikv_core STATIC
  src/resp.cpp
  src/store.cpp
  src/commands.cpp
  src/aof.cpp
  src/server.cpp)
target_include_directories(minikv_core PUBLIC src)

add_executable(minikv src/main.cpp)
target_link_libraries(minikv PRIVATE minikv_core)

add_executable(minikv_bench bench/bench.cpp)
target_link_libraries(minikv_bench PRIVATE minikv_core pthread)

enable_testing()
add_executable(minikv_tests
  tests/main.cpp
  tests/resp_test.cpp
  tests/store_test.cpp
  tests/commands_test.cpp
  tests/aof_test.cpp
  tests/server_test.cpp)
target_include_directories(minikv_tests PRIVATE tests)
target_link_libraries(minikv_tests PRIVATE minikv_core pthread)
add_test(NAME all COMMAND minikv_tests)
