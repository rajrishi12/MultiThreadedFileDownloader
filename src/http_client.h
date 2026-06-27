// =============================================================================
// http_client.h
//
// Concrete implementations of IHttpClient.
//
//   CurlHttpClient  — production backend using libcurl. Performs a HEAD
//                     request to discover Content-Length, then issues
//                     ranged GET requests ("Range: bytes=start-end") for
//                     each chunk. This is the class you use against a real
//                     server. Requires libcurl development headers
//                     (CMake's find_package(CURL) locates them).
//
//   MockHttpClient  — offline simulation backend. Generates deterministic
//                     pseudo-random bytes for a virtual file of a given
//                     size and "downloads" ranges from an in-memory buffer
//                     with an artificial per-byte delay. This lets the
//                     entire multithreading / synchronization / merging
//                     pipeline be exercised, benchmarked, and unit-tested
//                     without any network access — and is what the
//                     benchmark in main.cpp uses to produce reproducible
//                     single-thread-vs-multi-thread timing comparisons.
//
// Only one of these needs to be compiled depending on build configuration;
// CMakeLists.txt wires this up via the USE_LIBCURL option.
// =============================================================================

#ifndef HTTP_CLIENT_H
#define HTTP_CLIENT_H

#include <cstdint>
#include <random>
#include <vector>

#include "downloader.h"

#ifdef USE_LIBCURL

// -----------------------------------------------------------------------------
// CurlHttpClient — real network I/O via libcurl.
// -----------------------------------------------------------------------------
class CurlHttpClient : public IHttpClient {
public:
    CurlHttpClient();
    ~CurlHttpClient() override;

    std::optional<uint64_t> getContentLength(const std::string& url) override;

    bool downloadRange(const std::string& url,
                        uint64_t rangeStart,
                        uint64_t rangeEnd,
                        const std::string& outputPath,
                        const std::function<void(uint64_t)>& onBytesReceived) override;

private:
    // libcurl's global init/cleanup is process-wide and NOT thread-safe to
    // call concurrently; we call curl_global_init once in the constructor
    // (object is constructed on the main thread before any workers start)
    // and curl_global_cleanup once in the destructor (after all workers
    // have joined). Each thread creates its own CURL* easy handle inside
    // downloadRange, since CURL* handles are not safe to share across
    // threads without external locking.
};

#endif  // USE_LIBCURL

// -----------------------------------------------------------------------------
// MockHttpClient — deterministic, in-memory stand-in for a remote server.
//
// Thread-safety: the underlying data_ buffer is read-only after
// construction, so concurrent reads from multiple worker threads in
// downloadRange are inherently safe without any additional locking
// (read-only shared data is one of the few cases where "no lock needed" is
// actually correct, not just convenient).
// -----------------------------------------------------------------------------
class MockHttpClient : public IHttpClient {
public:
    // totalSizeBytes: size of the simulated remote file.
    // simulatedLatencyUsPerKB: artificial delay per KB transferred, used to
    //   make single-vs-multi-thread timing differences observable in a
    //   benchmark without needing an actual slow network.
    explicit MockHttpClient(uint64_t totalSizeBytes, int simulatedLatencyUsPerKB = 150);

    std::optional<uint64_t> getContentLength(const std::string& url) override;

    bool downloadRange(const std::string& url,
                        uint64_t rangeStart,
                        uint64_t rangeEnd,
                        const std::string& outputPath,
                        const std::function<void(uint64_t)>& onBytesReceived) override;

    // Allows the benchmark to ask the mock to fail a specific byte range
    // once, to exercise the retry path deterministically.
    void injectFailureOnce(uint64_t atRangeStart);

private:
    std::vector<uint8_t> data_;          // Immutable "remote file" content.
    int simulatedLatencyUsPerKB_;
    std::mutex injectMutex_;             // Guards the small injected-failure set below.
    std::vector<uint64_t> pendingFailures_;
};

#endif  // HTTP_CLIENT_H
