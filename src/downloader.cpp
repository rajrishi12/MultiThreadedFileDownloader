// =============================================================================
// downloader.cpp
//
// Implements FileDownloader's chunk planning, per-chunk retry logic,
// thread-safe progress tracking, and final merge step.
//
// Concurrency notes (read this before modifying):
//   - statsMutex_ guards `stats_` and `errors_` ONLY. It is never held while
//     performing network I/O or file I/O, which is what prevents one slow
//     download from blocking every other thread's progress update
//     (a classic cause of artificial serialization / lock contention).
//   - The semaphore `activeSlots_` is acquired before a worker starts
//     network I/O and released immediately after, bounding concurrent
//     connections to threadCount_ regardless of how the caller schedules
//     threads. This is a deliberate second layer of control independent of
//     however many std::thread objects ThreadManager happens to spawn.
//   - No two locks are ever held at once in this file, which makes lock
//     ordering trivially deadlock-free (a single mutex can't deadlock with
//     itself, and the semaphore's internal mutex is private to it).
// =============================================================================

#include "downloader.h"

#include <algorithm>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <thread>

namespace fs = std::filesystem;

FileDownloader::FileDownloader(IHttpClient& httpClient, int threadCount, int maxRetries)
    : httpClient_(httpClient),
      threadCount_(std::max(1, threadCount)),
      maxRetries_(std::max(1, maxRetries)),
      activeSlots_(std::max(1, threadCount)) {}

// -----------------------------------------------------------------------------
// planChunks: divide [0, totalSize-1] into threadCount_ contiguous ranges.
// The last chunk absorbs any remainder from integer division so every byte
// is covered exactly once with no gaps or overlaps.
// -----------------------------------------------------------------------------
std::vector<ChunkInfo> FileDownloader::planChunks(uint64_t totalSize,
                                                   const std::string& tempDir) const {
    std::vector<ChunkInfo> chunks;
    const int numChunks = (totalSize < static_cast<uint64_t>(threadCount_))
                              ? static_cast<int>(totalSize == 0 ? 1 : totalSize)
                              : threadCount_;

    const uint64_t baseSize = totalSize / numChunks;
    uint64_t offset = 0;

    for (int i = 0; i < numChunks; ++i) {
        ChunkInfo chunk;
        chunk.index = i;
        chunk.startByte = offset;

        // Last chunk takes whatever remains so total coverage is exact.
        const bool isLast = (i == numChunks - 1);
        const uint64_t thisSize = isLast ? (totalSize - offset) : baseSize;

        chunk.endByte = offset + thisSize - 1;
        chunk.tempFilePath = tempDir + "/chunk_" + std::to_string(i) + ".part";

        chunks.push_back(chunk);
        offset += thisSize;
    }

    return chunks;
}

// -----------------------------------------------------------------------------
// addDownloadedBytes: critical section is intentionally tiny — increment a
// counter and return. No I/O happens under the lock.
// -----------------------------------------------------------------------------
void FileDownloader::addDownloadedBytes(uint64_t newBytes) {
    std::lock_guard<std::mutex> lock(statsMutex_);
    stats_.downloadedBytes += newBytes;
}

void FileDownloader::recordChunkResult(const ChunkResult& result) {
    std::lock_guard<std::mutex> lock(statsMutex_);
    if (result.success) {
        ++stats_.completedChunks;
    } else {
        ++stats_.failedChunks;
        errors_.push_back("Chunk " + std::to_string(result.index) + " failed after " +
                           std::to_string(result.attempts) + " attempt(s): " + result.errorMessage);
    }
}

// -----------------------------------------------------------------------------
// downloadChunkWithRetry: executed on a worker thread. Acquires a semaphore
// permit before touching the network so total concurrent connections never
// exceed threadCount_, retries transient failures with simple backoff, and
// reports progress via the onBytesReceived callback (which itself just
// calls the thread-safe addDownloadedBytes — no raw shared state is ever
// touched directly from the HTTP client).
// -----------------------------------------------------------------------------
ChunkResult FileDownloader::downloadChunkWithRetry(const std::string& url,
                                                     const ChunkInfo& chunk) {
    ChunkResult result;
    result.index = chunk.index;

    for (int attempt = 1; attempt <= maxRetries_; ++attempt) {
        result.attempts = attempt;

        // --- Bounded concurrency: wait for a free "connection slot" -------
        activeSlots_.acquire();

        bool ok = false;
        std::string err;
        try {
            ok = httpClient_.downloadRange(
                url, chunk.startByte, chunk.endByte, chunk.tempFilePath,
                [this](uint64_t bytes) { addDownloadedBytes(bytes); });
        } catch (const std::exception& e) {
            ok = false;
            err = e.what();
        } catch (...) {
            ok = false;
            err = "unknown exception";
        }

        // Release the slot as soon as network/file I/O is done, regardless
        // of outcome, so a failing thread doesn't starve the others.
        activeSlots_.release();

        if (ok) {
            result.success = true;
            return result;
        }

        result.errorMessage = err.empty() ? "transfer error" : err;

        // Simple linear backoff before retrying (avoids hammering a
        // struggling server immediately after a failure).
        if (attempt < maxRetries_) {
            std::this_thread::sleep_for(std::chrono::milliseconds(200 * attempt));
        }
    }

    result.success = false;
    return result;
}

// -----------------------------------------------------------------------------
// mergeChunks: concatenate chunk files in index order into the final output
// file using binary streams, then clean up temp files. Runs single-threaded
// after all workers have joined — no synchronization needed here because no
// other thread is active at this point.
// -----------------------------------------------------------------------------
bool FileDownloader::mergeChunks(const std::vector<ChunkInfo>& chunks,
                                  const std::string& outputPath) const {
    std::ofstream out(outputPath, std::ios::binary | std::ios::trunc);
    if (!out) {
        std::cerr << "[merge] Failed to open output file: " << outputPath << "\n";
        return false;
    }

    // Chunks are already ordered by construction, but sort defensively in
    // case callers ever reorder the vector.
    std::vector<ChunkInfo> ordered = chunks;
    std::sort(ordered.begin(), ordered.end(),
              [](const ChunkInfo& a, const ChunkInfo& b) { return a.index < b.index; });

    constexpr size_t kBufSize = 1 << 20;  // 1 MB copy buffer
    std::vector<char> buffer(kBufSize);

    for (const auto& chunk : ordered) {
        std::ifstream in(chunk.tempFilePath, std::ios::binary);
        if (!in) {
            std::cerr << "[merge] Missing chunk file: " << chunk.tempFilePath << "\n";
            return false;
        }
        while (in) {
            in.read(buffer.data(), static_cast<std::streamsize>(buffer.size()));
            std::streamsize got = in.gcount();
            if (got > 0) {
                out.write(buffer.data(), got);
            }
        }
    }

    out.close();

    // Cleanup: remove temp chunk files and their directory.
    for (const auto& chunk : ordered) {
        std::error_code ec;
        fs::remove(chunk.tempFilePath, ec);
    }
    if (!ordered.empty()) {
        std::error_code ec;
        fs::remove(fs::path(ordered.front().tempFilePath).parent_path(), ec);
    }

    return true;
}

// -----------------------------------------------------------------------------
// download: the public entry point. Orchestrates the full pipeline.
//
// Threading model:
//   - This function runs on the calling (main) thread.
//   - It plans chunks, then hands them to worker lambdas executed via
//     std::thread (spawned here directly so this class has no hidden
//     dependency on ThreadManager — main.cpp wires the two together for
//     live progress display, but FileDownloader is fully self-sufficient).
// -----------------------------------------------------------------------------
bool FileDownloader::download(const std::string& url,
                               const std::string& outputPath,
                               const std::string& tempDir) {
    finished_ = false;
    startTime_ = std::chrono::steady_clock::now();

    // --- Step 1: discover total file size via HEAD / Content-Length -------
    auto sizeOpt = httpClient_.getContentLength(url);
    if (!sizeOpt.has_value() || sizeOpt.value() == 0) {
        std::cerr << "[downloader] Could not determine remote file size for: " << url << "\n";
        return false;
    }
    const uint64_t totalSize = sizeOpt.value();

    {
        std::lock_guard<std::mutex> lock(statsMutex_);
        stats_ = DownloadStats{};
        stats_.totalBytes = totalSize;
    }

    // --- Step 2: prepare temp directory and plan chunks ---------------------
    std::error_code ec;
    fs::create_directories(tempDir, ec);
    std::vector<ChunkInfo> chunks = planChunks(totalSize, tempDir);

    {
        std::lock_guard<std::mutex> lock(statsMutex_);
        stats_.totalChunks = static_cast<int>(chunks.size());
    }

    // --- Step 3: launch one worker thread per chunk -------------------------
    // Concurrent connections are still capped by activeSlots_ inside
    // downloadChunkWithRetry, so it's safe to spawn a thread per chunk even
    // if chunk count exceeds threadCount_ (e.g. very small files split
    // finely) — excess threads simply block on the semaphore.
    std::vector<std::thread> workers;
    std::vector<ChunkResult> results(chunks.size());
    workers.reserve(chunks.size());

    for (size_t i = 0; i < chunks.size(); ++i) {
        workers.emplace_back([this, &url, &chunks, &results, i] {
            results[i] = downloadChunkWithRetry(url, chunks[i]);
            recordChunkResult(results[i]);
        });
    }

    // --- Step 4: join all workers --------------------------------------------
    for (auto& t : workers) {
        if (t.joinable()) t.join();
    }

    {
        std::lock_guard<std::mutex> lock(statsMutex_);
        stats_.elapsedSeconds =
            std::chrono::duration<double>(std::chrono::steady_clock::now() - startTime_).count();
    }
    finished_ = true;

    // --- Step 5: verify all chunks succeeded before merging ------------------
    bool allOk = std::all_of(results.begin(), results.end(),
                              [](const ChunkResult& r) { return r.success; });

    if (!allOk) {
        std::cerr << "\n[downloader] One or more chunks failed permanently:\n";
        std::lock_guard<std::mutex> lock(statsMutex_);
        for (const auto& e : errors_) {
            std::cerr << "  - " << e << "\n";
        }
        return false;
    }

    // --- Step 6: merge chunks into the final file ----------------------------
    return mergeChunks(chunks, outputPath);
}

DownloadStats FileDownloader::getStats() const {
    std::lock_guard<std::mutex> lock(statsMutex_);
    return stats_;
}

bool FileDownloader::isFinished() const {
    return finished_.load();
}
