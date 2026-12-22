#include "../include/storage/storage_engine.h"

#include <cassert>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <vector>

int main() {
    // Uses the default 64-record / 5 ms durability policy.
    const std::string path = "/tmp/streaming-platform-storage-test";
    std::filesystem::remove_all(path);

    {
        StorageEngine storage(path, 20);
        assert(storage.append("orders", 0, "one") == 0);
        assert(storage.append("orders", 0, "two") == 1);
        assert(storage.append("orders", 0, "three") == 2);
        storage.flush("orders", 0);
    }

    const std::string benchmark_path = path + "-benchmark";
    std::filesystem::remove_all(benchmark_path);
    // Durable appends fsync every 64 records. Warm up first so the timed
    // section is the sustained rate, then time the trailing flush alone.
    constexpr size_t kBatch = 256;
    constexpr size_t kWarmupBatches = 4;
    constexpr size_t kTimedBatches = 32;
    const std::string payload(131072, 'x');
    std::vector<std::string> batch(kBatch, payload);
    {
        StorageEngine storage(benchmark_path, 1024 * 1024);
        for (size_t i = 0; i < kWarmupBatches; ++i) storage.append_batch("benchmark", 0, batch);
        const auto append_started = std::chrono::steady_clock::now();
        for (size_t i = 0; i < kTimedBatches; ++i) storage.append_batch("benchmark", 0, batch);
        const double append_seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - append_started).count();
        const auto flush_started = std::chrono::steady_clock::now();
        storage.flush("benchmark", 0);
        const double flush_ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - flush_started).count();
        const double messages = static_cast<double>(kTimedBatches * kBatch);
        const double bytes = messages * static_cast<double>(payload.size());
        std::cout << "segment append throughput: " << (messages / append_seconds) << " msgs/s, "
                  << (bytes / 1024.0 / 1024.0 / append_seconds) << " MiB/s\n";
        std::cout << "segment flush: " << flush_ms << " ms\n";
    }
    std::filesystem::remove_all(benchmark_path);

    // Rebuilding the offset index from segmented, durable records preserves
    // ordering and offsets after a process restart.
    {
        StorageEngine storage(path, 20);
        assert(storage.append("orders", 0, "four") == 3);
        assert(storage.fetch("orders", 0, 0) == "one");
        assert(storage.fetch("orders", 0, 2) == "three");
        assert(storage.fetch("orders", 0, 3) == "four");
    }

    std::filesystem::remove_all(path);
    std::cout << "storage_test passed\n";
}
