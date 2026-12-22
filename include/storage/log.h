#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "log_segment.h"

struct LogIndexEntry {
    uint64_t offset;
    size_t segment_index;
    uint64_t byte_position;
};

class Log {
public:
    Log(const std::string& log_directory, size_t max_segment_size, size_t sync_batch_size);
    ~Log();

    uint64_t append(const std::string& message);
    std::vector<uint64_t> append_batch(const std::vector<std::string>& messages);
    std::string fetch(uint64_t offset);
    void flush();

private:
    void load_existing_segments();
    void rebuild_index_from_segment(size_t segment_index);
    void recover_wal();
    void sync_pending();
    void rotate_segment();
    void append_chunk(
        const std::vector<std::string>& messages,
        size_t begin,
        size_t end,
        std::vector<uint64_t>& offsets
    );

    std::string log_directory_;
    std::vector<std::unique_ptr<LogSegment>> segments;
    // Checkpoints trade a small sequential scan for dramatically lower index
    // memory use on long-lived partitions.
    std::vector<LogIndexEntry> index_;
    static constexpr uint64_t kIndexStride = 64;
    LogSegment* active_segment;
    size_t active_segment_index_;
    uint64_t next_offset_;
    size_t max_segment_size_;
    std::string wal_path_;
    int wal_fd_;
    size_t sync_batch_size_;
    size_t pending_appends_;
    // First segment that has been written since the last durable sync.
    size_t first_unsynced_segment_index_;
    std::mutex mutex_;
};
