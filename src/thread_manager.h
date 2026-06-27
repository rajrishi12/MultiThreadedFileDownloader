// =============================================================================
// thread_manager.h
//
// Declares ThreadManager: the component responsible for actually launching,
// joining, and supervising the worker threads that download chunks, plus a
// dedicated progress-reporting thread that prints live status without
// interleaving output from worker threads (preventing garbled console
// output, a common concurrency bug).
//
// Why separate this from FileDownloader?
//   FileDownloader knows *what* needs downloading (chunk planning, merging,
//   stats bookkeeping). ThreadManager knows *how* work gets scheduled onto
//   std::thread objects and how results/exceptions flow back to the
//   coordinator safely. Keeping these concerns apart makes both classes
//   easier to test and reason about independently.
// =============================================================================

#ifndef THREAD_MANAGER_H
#define THREAD_MANAGER_H

#include <atomic>
#include <functional>
#include <future>
#include <mutex>
#include <thread>
#include <vector>

#include "downloader.h"

// -----------------------------------------------------------------------------
// ThreadManager — runs a set of worker functions concurrently and collects
// their results without losing exceptions or letting one thread's failure
// silently kill the others.
// -----------------------------------------------------------------------------
class ThreadManager {
public:
    explicit ThreadManager(int threadCount);
    ~ThreadManager();

    // Launches one worker per chunk, but never more than `threadCount_`
    // running concurrently (enforced inside FileDownloader's semaphore, and
    // additionally batched here so we never spawn more std::thread objects
    // than necessary for very large chunk counts).
    //
    // `worker` is invoked once per chunk with that chunk's ChunkInfo and
    // must return a ChunkResult. std::future/std::async-style exception
    // propagation is used internally (via std::packaged_task) so that an
    // exception thrown inside a worker is captured and surfaced as a failed
    // ChunkResult instead of calling std::terminate.
    std::vector<ChunkResult> runChunkDownloads(
        const std::vector<ChunkInfo>& chunks,
        const std::function<ChunkResult(const ChunkInfo&)>& worker);

    // Starts a background thread that polls `downloader.getStats()` at a
    // fixed interval and renders a single-line, self-overwriting progress
    // bar to stdout. Safe to call once per download; stop with
    // stopProgressReporter().
    void startProgressReporter(const FileDownloader& downloader);

    // Signals the reporter thread to print a final summary line and stop.
    void stopProgressReporter();

private:
    int threadCount_;

    std::thread progressThread_;
    std::atomic<bool> reportingActive_{false};

    // Guards stdout so the progress thread and any error logging from
    // worker threads never interleave mid-line (std::cout is not
    // line-atomic across threads by itself).
    static std::mutex coutMutex_;
};

#endif // THREAD_MANAGER_H
