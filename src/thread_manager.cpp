// =============================================================================
// thread_manager.cpp
//
// Implements ThreadManager. Two responsibilities live here:
//
//   1) runChunkDownloads — schedules worker callables onto std::thread via
//      std::packaged_task/std::future so exceptions thrown inside a worker
//      are captured (not propagated as std::terminate) and turned into a
//      failed ChunkResult. This demonstrates graceful handling of thread
//      failures: one chunk throwing never brings down the whole program or
//      blocks collection of the other chunks' results.
//
//   2) The progress reporter — a single dedicated thread that owns all
//      writes to stdout for status updates, so worker threads never write
//      progress output directly (eliminating interleaved/garbled console
//      lines, a common multi-threaded console bug).
// =============================================================================

#include "thread_manager.h"

#include <iomanip>
#include <iostream>
#include <sstream>

std::mutex ThreadManager::coutMutex_;

ThreadManager::ThreadManager(int threadCount) : threadCount_(std::max(1, threadCount)) {}

ThreadManager::~ThreadManager() {
    stopProgressReporter();
}

// -----------------------------------------------------------------------------
// runChunkDownloads
//
// Wraps each worker invocation in a std::packaged_task so its return value
// (or thrown exception) is captured into a std::future. We then join every
// thread and pull results out of the futures. If a worker threw, future::get
// rethrows here on the *calling* thread, where we catch it and synthesize a
// failed ChunkResult — so a single misbehaving worker can never crash the
// whole download or silently disappear.
// -----------------------------------------------------------------------------
std::vector<ChunkResult> ThreadManager::runChunkDownloads(
    const std::vector<ChunkInfo>& chunks,
    const std::function<ChunkResult(const ChunkInfo&)>& worker) {
    std::vector<std::packaged_task<ChunkResult()>> tasks;
    std::vector<std::future<ChunkResult>> futures;
    std::vector<std::thread> threads;

    tasks.reserve(chunks.size());
    futures.reserve(chunks.size());
    threads.reserve(chunks.size());

    for (const auto& chunk : chunks) {
        std::packaged_task<ChunkResult()> task([&worker, chunk] { return worker(chunk); });
        futures.push_back(task.get_future());
        tasks.push_back(std::move(task));
    }

    // Launch each packaged_task on its own thread. (Actual concurrent
    // network connections are still capped by FileDownloader's internal
    // semaphore — this layer only concerns itself with thread lifecycle and
    // exception safety.)
    for (auto& task : tasks) {
        threads.emplace_back(std::move(task));
    }

    for (auto& t : threads) {
        if (t.joinable()) t.join();
    }

    std::vector<ChunkResult> results;
    results.reserve(futures.size());
    for (size_t i = 0; i < futures.size(); ++i) {
        try {
            results.push_back(futures[i].get());
        } catch (const std::exception& e) {
            ChunkResult failed;
            failed.index = chunks[i].index;
            failed.success = false;
            failed.errorMessage = std::string("worker threw exception: ") + e.what();
            results.push_back(failed);
        } catch (...) {
            ChunkResult failed;
            failed.index = chunks[i].index;
            failed.success = false;
            failed.errorMessage = "worker threw unknown exception";
            results.push_back(failed);
        }
    }

    return results;
}

// -----------------------------------------------------------------------------
// Progress bar rendering helpers (free functions, no shared state).
// -----------------------------------------------------------------------------
namespace {

std::string formatBytes(uint64_t bytes) {
    constexpr double KB = 1024.0, MB = KB * 1024.0, GB = MB * 1024.0;
    std::ostringstream oss;
    oss << std::fixed << std::setprecision(2);
    if (bytes >= static_cast<uint64_t>(GB)) {
        oss << (bytes / GB) << " GB";
    } else if (bytes >= static_cast<uint64_t>(MB)) {
        oss << (bytes / MB) << " MB";
    } else if (bytes >= static_cast<uint64_t>(KB)) {
        oss << (bytes / KB) << " KB";
    } else {
        oss << bytes << " B";
    }
    return oss.str();
}

std::string renderBar(double percent, int width = 30) {
    int filled = static_cast<int>((percent / 100.0) * width);
    filled = std::max(0, std::min(width, filled));
    std::string bar(filled, '#');
    bar.append(width - filled, '-');
    return bar;
}

}  // namespace

// -----------------------------------------------------------------------------
// startProgressReporter: spawns a background thread that polls stats and
// renders a self-overwriting progress line ("\r...") every 150ms until
// stopProgressReporter() is called or the downloader reports finished.
// -----------------------------------------------------------------------------
void ThreadManager::startProgressReporter(const FileDownloader& downloader) {
    reportingActive_ = true;

    progressThread_ = std::thread([this, &downloader] {
        while (reportingActive_.load() && !downloader.isFinished()) {
            DownloadStats s = downloader.getStats();
            {
                std::lock_guard<std::mutex> lock(coutMutex_);
                std::cout << "\r[Progress] " << std::fixed << std::setprecision(1)
                          << s.percentComplete() << "% "
                          << "[" << renderBar(s.percentComplete()) << "] "
                          << formatBytes(s.downloadedBytes) << " / " << formatBytes(s.totalBytes)
                          << "  chunks: " << s.completedChunks << "/" << s.totalChunks
                          << (s.failedChunks > 0 ? ("  failed: " + std::to_string(s.failedChunks))
                                                  : "")
                          << std::flush;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(150));
        }
    });
}

void ThreadManager::stopProgressReporter() {
    reportingActive_ = false;
    if (progressThread_.joinable()) {
        progressThread_.join();
    }
    // stopProgressReporter() is only ever called by main.cpp after
    // downloader.download() has fully returned on the calling thread, so
    // by the time we get here the download's final, fully-populated stats
    // are already known to the caller. We deliberately don't try to print
    // a "final" progress line from inside the background thread's own
    // loop, because that thread's first scheduled run can legitimately
    // happen at an arbitrary time relative to download()'s start — on a
    // very fast download (a few milliseconds), the OS may not schedule it
    // at all before this function is called, so any logic that depended
    // on the background thread observing a populated state could
    // silently print nothing. Instead, the caller (main.cpp) prints the
    // authoritative final summary using the FileDownloader's stats
    // directly once this call returns. Here we just stop the thread
    // cleanly and move the cursor off the progress line.
    std::lock_guard<std::mutex> lock(coutMutex_);
    std::cout << "\n";
}
