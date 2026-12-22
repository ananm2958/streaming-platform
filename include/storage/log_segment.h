#pragma once

#include <cstdint>
#include <string>

class LogSegment {
public:
    explicit LogSegment(const std::string& path);
    ~LogSegment();

    LogSegment(const LogSegment&) = delete;
    LogSegment& operator=(const LogSegment&) = delete;

    uint64_t append(const std::string& message);
    // Writes an already-encoded run of records at the end of the segment.
    uint64_t append_bytes(const char* data, size_t length);
    std::string read(uint64_t position);
    void flush();
    void sync();
    void truncate(uint64_t size);
    uint64_t sizes() const;

private:
    int fd_;
    std::string filePath;
    uint64_t base_offset;
    uint64_t current_size;
};
