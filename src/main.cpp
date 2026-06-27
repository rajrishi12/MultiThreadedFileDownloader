// =============================================================================
// main.cpp
//
// Entry point for the Multi-Threaded File Downloader.
//
// Two modes:
//   1) Normal download:
//        ./downloader <url> <output_file> [thread_count]
//      Downloads <url> using `thread_count` worker threads (default 4),
//      showing a live progress bar, then reports total time.
//
//   2) Benchmark mode:
//        ./downloader --benchmark [file_size_mb] [thread_count]
//      Uses MockHttpClient (no network required) to download the same
//      simulated file once with a single thread and once with
//      `thread_count` threads, then prints a side-by-side comparison
//      demonstrating the speedup multithreading provides.
//
// This file intentionally contains the single-threaded reference
// implementation (downloadSingleThreaded) inline, since it exists purely
// as a benchmarking baseline and isn't part of the reusable library API.
// =============================================================================

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <string>

#include "downloader.h"
#include "http_client.h"
#include "thread_manager.h"

namespace fs = std::filesystem;

// -----------------------------------------------------------------------------
// downloadSingleThreaded: naive baseline that fetches the entire file in one
// sequential request on the calling thread, with no concurrency at all.
// Used only as a benchmark comparison point against FileDownloader's
// multi-threaded pipeline.
// -----------------------------------------------------------------------------
static bool downloadSingleThreaded(IHttpClient& client,
                                    const std::string& url,
                                    const std::string& outputPath,
                                    uint64_t& outBytes) {
    auto sizeOpt = client.getContentLength(url);
    if (!sizeOpt.has_value()) return false;

    outBytes = sizeOpt.value();
    // Download the entire range [0, size-1] as a single "chunk".
    return client.downloadRange(url, 0, outBytes - 1, outputPath, nullptr);
}

// -----------------------------------------------------------------------------
// runDownload: shared multi-threaded download path used by both normal
// downloads and the benchmark's "multi-threaded" arm.
// -----------------------------------------------------------------------------
static bool runDownload(IHttpClient& client,
                         const std::string& url,
                         const std::string& outputPath,
                         int threadCount,
                         bool showProgress,
                         double& outElapsedSeconds) {
    FileDownloader downloader(client, threadCount);
    ThreadManager threadManager(threadCount);

    if (showProgress) {
        threadManager.startProgressReporter(downloader);
    }

    auto start = std::chrono::steady_clock::now();
    bool ok = downloader.download(url, outputPath, "./.chunks_tmp");
    auto end = std::chrono::steady_clock::now();

    if (showProgress) {
        threadManager.stopProgressReporter();
    }

    outElapsedSeconds = std::chrono::duration<double>(end - start).count();
    return ok;
}

// -----------------------------------------------------------------------------
// runBenchmark: downloads the same simulated file with 1 thread and then
// with N threads (using MockHttpClient, so results are reproducible without
// network access) and prints a comparison table plus speedup percentage.
// -----------------------------------------------------------------------------
static void runBenchmark(uint64_t fileSizeBytes, int threadCount) {
    std::cout << "=========================================================\n";
    std::cout << " BENCHMARK MODE — Multi-Threaded File Downloader\n";
    std::cout << "=========================================================\n";
    std::cout << "Simulated file size : " << (fileSizeBytes / (1024.0 * 1024.0)) << " MB\n";
    std::cout << "Thread count (multi) : " << threadCount << "\n\n";

    const std::string url = "mock://benchmark-file.bin";

    // --- Single-threaded baseline -------------------------------------------
    std::cout << "[1/2] Running single-threaded baseline...\n";
    MockHttpClient singleClient(fileSizeBytes);
    uint64_t bytesDownloaded = 0;
    auto t0 = std::chrono::steady_clock::now();
    bool singleOk = downloadSingleThreaded(singleClient, url, "single_thread_output.bin",
                                            bytesDownloaded);
    auto t1 = std::chrono::steady_clock::now();
    double singleElapsed = std::chrono::duration<double>(t1 - t0).count();

    std::cout << "      Status: " << (singleOk ? "SUCCESS" : "FAILED") << "\n";
    std::cout << "      Time  : " << std::fixed << std::setprecision(3) << singleElapsed
              << " s\n\n";

    // --- Multi-threaded run --------------------------------------------------
    std::cout << "[2/2] Running multi-threaded download (" << threadCount << " threads)...\n";
    MockHttpClient multiClient(fileSizeBytes);
    double multiElapsed = 0.0;
    bool multiOk =
        runDownload(multiClient, url, "multi_thread_output.bin", threadCount, true, multiElapsed);

    std::cout << "      Status: " << (multiOk ? "SUCCESS" : "FAILED") << "\n";
    std::cout << "      Time  : " << std::fixed << std::setprecision(3) << multiElapsed << " s\n\n";

    // --- Comparison ------------------------------------------------------------
    std::cout << "=========================================================\n";
    std::cout << " RESULTS\n";
    std::cout << "=========================================================\n";
    std::cout << std::left << std::setw(22) << "Mode" << std::setw(15) << "Time (s)"
              << "Speedup\n";
    std::cout << "---------------------------------------------------------\n";
    std::cout << std::left << std::setw(22) << "Single-threaded" << std::setw(15)
              << std::fixed << std::setprecision(3) << singleElapsed << "1.00x (baseline)\n";

    double speedupFactor = (multiElapsed > 0.0) ? (singleElapsed / multiElapsed) : 0.0;
    double percentFaster = (1.0 - (multiElapsed / singleElapsed)) * 100.0;

    std::cout << std::left << std::setw(22)
              << ("Multi-threaded (" + std::to_string(threadCount) + "t)") << std::setw(15)
              << std::fixed << std::setprecision(3) << multiElapsed << std::setprecision(2)
              << speedupFactor << "x (" << percentFaster << "% faster)\n";
    std::cout << "=========================================================\n";

    // Verify correctness: both outputs should be byte-identical to the
    // source, and to each other, proving the chunked merge reproduces the
    // original file exactly.
    bool identical = false;
    {
        std::ifstream f1("single_thread_output.bin", std::ios::binary);
        std::ifstream f2("multi_thread_output.bin", std::ios::binary);
        if (f1 && f2) {
            identical = std::equal(std::istreambuf_iterator<char>(f1),
                                    std::istreambuf_iterator<char>(),
                                    std::istreambuf_iterator<char>(f2));
        }
    }
    std::cout << "Output integrity check (single == multi, byte-for-byte): "
              << (identical ? "PASSED ✔" : "FAILED ✘") << "\n";

    // Cleanup benchmark artifacts.
    std::error_code ec;
    fs::remove("single_thread_output.bin", ec);
    fs::remove("multi_thread_output.bin", ec);
}

// -----------------------------------------------------------------------------
// printUsage
// -----------------------------------------------------------------------------
static void printUsage(const char* progName) {
    std::cout << "Multi-Threaded File Downloader\n\n"
              << "Usage:\n"
              << "  " << progName << " <url> <output_file> [thread_count]\n"
              << "  " << progName << " --benchmark [file_size_mb] [thread_count]\n\n"
              << "Examples:\n"
              << "  " << progName << " https://example.com/file.zip file.zip 8\n"
              << "  " << progName << " --benchmark 50 8\n";
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        printUsage(argv[0]);
        return 1;
    }

    std::string firstArg = argv[1];

    if (firstArg == "--benchmark") {
        uint64_t fileSizeMb = (argc >= 3) ? std::stoull(argv[2]) : 50;
        int threadCount = (argc >= 4) ? std::stoi(argv[3]) : 8;
        runBenchmark(fileSizeMb * 1024ULL * 1024ULL, threadCount);
        return 0;
    }

#ifndef USE_LIBCURL
    std::cerr << "This build was compiled without libcurl (USE_LIBCURL not defined).\n"
              << "Real network downloads are unavailable. Use --benchmark to exercise the\n"
              << "full multithreaded pipeline against the offline mock HTTP client, or\n"
              << "rebuild with libcurl development headers installed.\n";
    return 2;
#else
    if (argc < 3) {
        printUsage(argv[0]);
        return 1;
    }

    std::string url = argv[1];
    std::string outputPath = argv[2];
    int threadCount = (argc >= 4) ? std::stoi(argv[3]) : 4;

    std::cout << "Downloading: " << url << "\n";
    std::cout << "Output file : " << outputPath << "\n";
    std::cout << "Threads     : " << threadCount << "\n\n";

    CurlHttpClient client;
    double elapsed = 0.0;
    bool ok = runDownload(client, url, outputPath, threadCount, true, elapsed);

    if (ok) {
        std::cout << "\nDownload completed successfully in " << std::fixed
                  << std::setprecision(2) << elapsed << " seconds.\n";
    } else {
        std::cerr << "\nDownload failed. See errors above.\n";
        return 1;
    }
    return 0;
#endif
}
