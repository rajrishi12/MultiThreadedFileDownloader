# =============================================================================
# CMakeLists.txt — Multi-Threaded File Downloader
# =============================================================================
cmake_minimum_required(VERSION 3.15)
project(MultiThreadedFileDownloader CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Default to a Release build with optimizations unless the user specifies
# otherwise, since this project's whole point is performance comparison.
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

add_compile_options(-Wall -Wextra -O2)

# -----------------------------------------------------------------------------
# libcurl is optional: the project fully builds and runs (in --benchmark
# mode, against the offline MockHttpClient) without it. If libcurl
# development files are found, real network downloads via CurlHttpClient are
# additionally enabled.
# -----------------------------------------------------------------------------
find_package(CURL QUIET)

add_executable(downloader
    src/main.cpp
    src/downloader.cpp
    src/thread_manager.cpp
    src/http_client.cpp
)

target_include_directories(downloader PRIVATE src)

# pthreads (required by std::thread on Linux/macOS with GCC/Clang).
find_package(Threads REQUIRED)
target_link_libraries(downloader PRIVATE Threads::Threads)

if(CURL_FOUND)
    message(STATUS "libcurl found — building with real network download support (USE_LIBCURL).")
    target_compile_definitions(downloader PRIVATE USE_LIBCURL)
    target_include_directories(downloader PRIVATE ${CURL_INCLUDE_DIRS})
    target_link_libraries(downloader PRIVATE ${CURL_LIBRARIES})
else()
    message(WARNING
        "libcurl NOT found — building WITHOUT real network download support.\n"
        "   The 'downloader' binary will still build and run in --benchmark mode\n"
        "   using the offline MockHttpClient. Install libcurl4-openssl-dev (Debian/Ubuntu),\n"
        "   libcurl-devel (Fedora/RHEL), or curl (Homebrew on macOS) and re-run cmake to\n"
        "   enable real downloads.")
endif()

# Filesystem library: needed explicitly on some older GCC versions.
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS "9.0")
    target_link_libraries(downloader PRIVATE stdc++fs)
endif()

# -----------------------------------------------------------------------------
# Convenience target: `cmake --build . --target benchmark` builds and
# immediately runs the offline benchmark with sensible defaults.
# -----------------------------------------------------------------------------
add_custom_target(benchmark
    COMMAND downloader --benchmark 50 8
    DEPENDS downloader
    COMMENT "Running offline single-vs-multi-threaded benchmark (50 MB, 8 threads)"
)
