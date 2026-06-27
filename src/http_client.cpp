// =============================================================================
// http_client.cpp
//
// See http_client.h for design rationale. This file contains both backends;
// CurlHttpClient's body is compiled only when USE_LIBCURL is defined.
// =============================================================================

#include "http_client.h"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <fstream>
#include <iostream>
#include <thread>

#ifdef USE_LIBCURL
#include <curl/curl.h>

// -----------------------------------------------------------------------------
// libcurl write callback: appends received bytes to the open output file
// stream and invokes the progress callback. `userdata` packs both the
// ofstream pointer and the progress callback together.
// -----------------------------------------------------------------------------
namespace {
struct WriteContext {
    std::ofstream* out;
    const std::function<void(uint64_t)>* onBytesReceived;
};

size_t curlWriteCallback(char* ptr, size_t size, size_t nmemb, void* userdata) {
    auto* ctx = static_cast<WriteContext*>(userdata);
    const size_t bytes = size * nmemb;
    ctx->out->write(ptr, static_cast<std::streamsize>(bytes));
    // ctx->onBytesReceived always points to a valid std::function object
    // (the address of the caller's reference parameter), so checking the
    // pointer itself is never useful — what matters is whether that
    // std::function holds a callable target. Callers that don't care about
    // progress (e.g. the single-threaded baseline) pass an empty
    // std::function (constructed implicitly from nullptr); invoking an
    // empty std::function throws std::bad_function_call, so we must check
    // for emptiness via operator bool on the function itself, not the
    // pointer to it.
    if (ctx->onBytesReceived && *ctx->onBytesReceived) {
        (*ctx->onBytesReceived)(bytes);
    }
    return bytes;
}

// HEAD response header callback, used only to capture Content-Length.
size_t curlHeaderCallback(char* buffer, size_t size, size_t nitems, void* userdata) {
    auto* outLen = static_cast<uint64_t*>(userdata);
    const size_t totalSize = size * nitems;
    std::string header(buffer, totalSize);
    const std::string key = "content-length:";
    std::string lowerHeader = header;
    std::transform(lowerHeader.begin(), lowerHeader.end(), lowerHeader.begin(), ::tolower);
    auto pos = lowerHeader.find(key);
    if (pos != std::string::npos) {
        try {
            *outLen = std::stoull(header.substr(pos + key.size()));
        } catch (...) {
            // Ignore malformed header; getContentLength will report nullopt.
        }
    }
    return totalSize;
}
}  // namespace

CurlHttpClient::CurlHttpClient() {
    curl_global_init(CURL_GLOBAL_DEFAULT);
}

CurlHttpClient::~CurlHttpClient() {
    curl_global_cleanup();
}

std::optional<uint64_t> CurlHttpClient::getContentLength(const std::string& url) {
    CURL* curl = curl_easy_init();
    if (!curl) return std::nullopt;

    uint64_t contentLength = 0;
    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_NOBODY, 1L);  // HEAD request
    curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);
    curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, curlHeaderCallback);
    curl_easy_setopt(curl, CURLOPT_HEADERDATA, &contentLength);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 30L);

    CURLcode res = curl_easy_perform(curl);
    curl_easy_cleanup(curl);

    if (res != CURLE_OK || contentLength == 0) {
        return std::nullopt;
    }
    return contentLength;
}

bool CurlHttpClient::downloadRange(const std::string& url,
                                    uint64_t rangeStart,
                                    uint64_t rangeEnd,
                                    const std::string& outputPath,
                                    const std::function<void(uint64_t)>& onBytesReceived) {
    // Each call creates its own easy handle — CURL* handles must not be
    // shared across threads, but creating one per call is cheap and safe.
    CURL* curl = curl_easy_init();
    if (!curl) return false;

    std::ofstream out(outputPath, std::ios::binary | std::ios::trunc);
    if (!out) {
        curl_easy_cleanup(curl);
        return false;
    }

    const std::string rangeHeader =
        std::to_string(rangeStart) + "-" + std::to_string(rangeEnd);

    WriteContext ctx{&out, &onBytesReceived};

    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_RANGE, rangeHeader.c_str());
    curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, curlWriteCallback);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &ctx);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 120L);
    curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT, 20L);

    CURLcode res = curl_easy_perform(curl);
    long httpCode = 0;
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &httpCode);
    curl_easy_cleanup(curl);
    out.close();

    // 206 Partial Content is the expected success code for a Range
    // request; some servers/proxies return 200 if they ignore the Range
    // header entirely, which we still accept as long as curl succeeded.
    const bool httpOk = (httpCode == 206 || httpCode == 200);
    return res == CURLE_OK && httpOk;
}

#endif  // USE_LIBCURL

// =============================================================================
// MockHttpClient
// =============================================================================

MockHttpClient::MockHttpClient(uint64_t totalSizeBytes, int simulatedLatencyUsPerKB)
    : simulatedLatencyUsPerKB_(simulatedLatencyUsPerKB) {
    // Generate deterministic pseudo-random content so repeated benchmark
    // runs are reproducible and comparable.
    data_.resize(totalSizeBytes);
    std::mt19937 rng(42);
    std::uniform_int_distribution<int> dist(0, 255);
    for (uint64_t i = 0; i < totalSizeBytes; ++i) {
        data_[i] = static_cast<uint8_t>(dist(rng));
    }
}

std::optional<uint64_t> MockHttpClient::getContentLength(const std::string& /*url*/) {
    return data_.size();
}

void MockHttpClient::injectFailureOnce(uint64_t atRangeStart) {
    std::lock_guard<std::mutex> lock(injectMutex_);
    pendingFailures_.push_back(atRangeStart);
}

bool MockHttpClient::downloadRange(const std::string& /*url*/,
                                    uint64_t rangeStart,
                                    uint64_t rangeEnd,
                                    const std::string& outputPath,
                                    const std::function<void(uint64_t)>& onBytesReceived) {
    // Check (and consume) any injected failure for this range start, used
    // by the benchmark/demo to deterministically exercise the retry path.
    {
        std::lock_guard<std::mutex> lock(injectMutex_);
        auto it = std::find(pendingFailures_.begin(), pendingFailures_.end(), rangeStart);
        if (it != pendingFailures_.end()) {
            pendingFailures_.erase(it);
            return false;  // Simulate a transient network failure.
        }
    }

    if (rangeStart >= data_.size() || rangeEnd >= data_.size() || rangeStart > rangeEnd) {
        return false;
    }

    std::ofstream out(outputPath, std::ios::binary | std::ios::trunc);
    if (!out) return false;

    // Stream out in small bursts so progress updates arrive incrementally
    // (mirrors how a real network transfer reports partial progress),
    // with an artificial delay proportional to bytes transferred to make
    // multi-threaded speedup observable and measurable.
    constexpr uint64_t kBurstSize = 8192;  // 8 KB per burst
    uint64_t pos = rangeStart;

    while (pos <= rangeEnd) {
        uint64_t burstEnd = std::min(rangeEnd, pos + kBurstSize - 1);
        uint64_t burstLen = burstEnd - pos + 1;

        out.write(reinterpret_cast<const char*>(&data_[pos]), static_cast<std::streamsize>(burstLen));

        if (onBytesReceived) {
            onBytesReceived(burstLen);
        }

        // Artificial network latency, scaled by data volume so total wall
        // time for N threads splitting the file is roughly (single-thread
        // time / N), letting the benchmark demonstrate real speedup.
        double kb = static_cast<double>(burstLen) / 1024.0;
        auto delay = std::chrono::microseconds(
            static_cast<long long>(kb * simulatedLatencyUsPerKB_));
        std::this_thread::sleep_for(delay);

        pos = burstEnd + 1;
    }

    return true;
}
