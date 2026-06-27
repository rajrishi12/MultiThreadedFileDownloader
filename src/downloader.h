// =============================================================================
// downloader.h
//
// Declares the core download engine for the Multi-Threaded File Downloader.
//
// Design summary:
//   - FileDownloader owns the high-level download workflow: probing the
//     remote file size, splitting it into byte-range "chunks", spinning up
//     worker threads (delegated to ThreadManager) to fetch each chunk via
//     HTTP Range requests, tracking progress safely across threads, and
//     finally merging the chunk files into the destination file.
//   - All shared mutable state (progress counters, error list, console
//     output) is protected by mutexes. A counting semaphore bounds how many
//     workers may be "active" at once, independent of how many std::thread
//     objects exist, which keeps the design flexible for thread-pool style
//     reuse.
//   - Networking is performed through the IHttpClient interface so the
//     engine itself has no compile-time dependency on a specific HTTP
//     library. CurlHttpClient is the production implementation (libcurl);
//     a MockHttpClient is provided for offline testing/benchmarking.
// =============================================================================

#ifndef DOWNLOADER_H
#define DOWNLOADER_H

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

// -----------------------------------------------------------------------------
// Lightweight counting semaphore.
//
// std::counting_semaphore is C++20; this project targets C++17, so we
// implement a minimal, correct counting semaphore on top of std::mutex and
// std::condition_variable. It is used to cap the number of concurrently
// *active* network operations, independent of thread count, which is a
// classic use case for a semaphore as distinct from a mutex (mutex = mutual
// exclusion of 1; semaphore = bounded concurrency of N).
// -----------------------------------------------------------------------------
class Semaphore {
public:
    explicit Semaphore(int initialCount) : count_(initialCount) {}

    // Blocks until a permit is available, then consumes one.
    void acquire() {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait(lock, [this] { return count_ > 0; });
        --count_;
    }

    // Releases a permit and wakes one waiter.
    void release() {
        std::unique_lock<std::mutex> lock(mutex_);
        ++count_;
        cv_.notify_one();
    }

private:
    std::mutex mutex_;
    std::condition_variable cv_;
    int count_;
};

// -----------------------------------------------------------------------------
// IHttpClient — minimal abstraction over an HTTP client capable of:
//   1) Retrieving the size of a remote resource (Content-Length via HEAD).
//   2) Downloading a byte range [start, end] (inclusive) of a resource into
//      a local file.
//
// This indirection means downloader.cpp / thread_manager.cpp contain zero
// references to any specific networking library, which keeps the
// concurrency logic unit-testable with MockHttpClient and swappable to any
// HTTP backend (libcurl, WinHTTP, Boost.Beast, etc.) without touching the
// threading code.
// -----------------------------------------------------------------------------
class IHttpClient {
public:
    virtual ~IHttpClient() = default;

    // Returns the total size in bytes of the resource at `url`, or
    // std::nullopt if it could not be determined (server doesn't support
    // range requests, network error, etc.).
    virtual std::optional<uint64_t> getContentLength(const std::string& url) = 0;

    // Downloads the inclusive byte range [rangeStart, rangeEnd] of `url`
    // and writes it to `outputPath`. Returns true on success.
    // `onBytesReceived` is invoked periodically with the number of *new*
    // bytes written, so callers can update progress without the HTTP
    // client needing to know about progress tracking itself.
    virtual bool downloadRange(const std::string& url,
                                uint64_t rangeStart,
                                uint64_t rangeEnd,
                                const std::string& outputPath,
                                const std::function<void(uint64_t)>& onBytesReceived) = 0;
};

// -----------------------------------------------------------------------------
// ChunkInfo — describes one slice of the target file.
// -----------------------------------------------------------------------------
struct ChunkInfo {
    int index = 0;              // Chunk ordinal, used to reassemble in order.
    uint64_t startByte = 0;      // Inclusive start offset in the source file.
    uint64_t endByte = 0;        // Inclusive end offset in the source file.
    std::string tempFilePath;    // Where this chunk is written on disk.

    uint64_t size() const { return endByte - startByte + 1; }
};

// -----------------------------------------------------------------------------
// ChunkResult — outcome of attempting to download one chunk. Workers report
// this back to the coordinator so failures can be retried or surfaced
// without crashing other in-flight downloads.
// -----------------------------------------------------------------------------
struct ChunkResult {
    int index = 0;
    bool success = false;
    std::string errorMessage;
    int attempts = 0;
};

// -----------------------------------------------------------------------------
// DownloadStats — snapshot of overall progress, safe to read/print from the
// main thread while workers update it concurrently (guarded internally by
// FileDownloader's mutex, exposed here as a plain data snapshot).
// -----------------------------------------------------------------------------
struct DownloadStats {
    uint64_t totalBytes = 0;
    uint64_t downloadedBytes = 0;
    int totalChunks = 0;
    int completedChunks = 0;
    int failedChunks = 0;
    double elapsedSeconds = 0.0;

    double percentComplete() const {
        return totalBytes == 0 ? 0.0
                                : (static_cast<double>(downloadedBytes) / totalBytes) * 100.0;
    }
};

// -----------------------------------------------------------------------------
// FileDownloader — orchestrates the full multi-threaded download pipeline.
// -----------------------------------------------------------------------------
class FileDownloader {
public:
    // httpClient: networking backend (ownership stays with the caller).
    // threadCount: number of worker threads used to download chunks
    //              concurrently (also used as the semaphore's permit count).
    // maxRetries: per-chunk retry attempts before the chunk is marked failed.
    FileDownloader(IHttpClient& httpClient, int threadCount, int maxRetries = 3);

    // Runs the complete download: probe size -> split into chunks -> launch
    // workers -> merge chunks -> cleanup. Returns true if the final file was
    // assembled successfully (i.e. every chunk eventually succeeded).
    bool download(const std::string& url,
                   const std::string& outputPath,
                   const std::string& tempDir = "./.chunks");

    // Thread-safe snapshot of current progress. Safe to call from the main
    // thread at any time while download() runs on... actually download()
    // itself blocks the caller; in interactive use this is read from a
    // dedicated progress-printing thread instead. See ThreadManager.
    DownloadStats getStats() const;

    // Returns true once every launched chunk has finished (success or
    // permanent failure) — used by the progress-printer thread to know when
    // to stop polling.
    bool isFinished() const;

private:
    // Splits [0, totalSize-1] into `threadCount` contiguous, near-equal
    // byte ranges.
    std::vector<ChunkInfo> planChunks(uint64_t totalSize, const std::string& tempDir) const;

    // Downloads a single chunk, retrying up to maxRetries_ times on failure.
    // This is the function executed by each worker thread.
    ChunkResult downloadChunkWithRetry(const std::string& url, const ChunkInfo& chunk);

    // Concatenates all chunk files (in index order) into outputPath, then
    // removes the temporary chunk files and directory.
    bool mergeChunks(const std::vector<ChunkInfo>& chunks, const std::string& outputPath) const;

    // Thread-safe progress update, called from worker threads as bytes
    // arrive. Protected by statsMutex_.
    void addDownloadedBytes(uint64_t newBytes);

    // Thread-safe completion bookkeeping for a finished chunk.
    void recordChunkResult(const ChunkResult& result);

    IHttpClient& httpClient_;
    int threadCount_;
    int maxRetries_;

    // --- Shared mutable state, guarded by statsMutex_ -----------------------
    // Mutex protects the *stats* (counters) — a classic critical section
    // guarding plain data that multiple threads read-modify-write.
    mutable std::mutex statsMutex_;
    DownloadStats stats_;
    std::vector<std::string> errors_;   // Collected failure messages.
    std::chrono::steady_clock::time_point startTime_;
    std::atomic<bool> finished_{false};

    // Caps concurrent *active* network operations at threadCount_, even if
    // more worker threads exist than that (kept 1:1 here, but the semaphore
    // is what makes the bound explicit and adjustable independent of
    // std::thread count).
    Semaphore activeSlots_;
};

#endif // DOWNLOADER_H
