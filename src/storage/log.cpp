#include "log.h"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <vector>

namespace fs = std::filesystem;

namespace {

constexpr size_t kMaxChunkBytes = 1024 * 1024;

bool write_full(int fd, const char* data, size_t length) {
    size_t written = 0;
    while (written < length) {
        const ssize_t n = write(fd, data + written, length - written);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (n == 0) return false;
        written += static_cast<size_t>(n);
    }
    return true;
}

bool pread_full(int fd, void* buffer, size_t length, uint64_t offset) {
    size_t received = 0;
    auto* bytes = static_cast<char*>(buffer);
    while (received < length) {
        const ssize_t n = pread(
            fd,
            bytes + received,
            length - received,
            static_cast<off_t>(offset + received)
        );
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (n == 0) return false;
        received += static_cast<size_t>(n);
    }
    return true;
}

}  // namespace

Log::Log(const std::string& log_directory, size_t max_segment_size, size_t sync_batch_size)
    : log_directory_(log_directory),
      active_segment(nullptr),
      active_segment_index_(0),
      next_offset_(0),
      max_segment_size_(max_segment_size),
      wal_path_((fs::path(log_directory) / "append.wal").string()),
      wal_fd_(-1),
      sync_batch_size_(std::max<size_t>(1, sync_batch_size)),
      pending_appends_(0),
      first_unsynced_segment_index_(0) {
    fs::create_directories(log_directory_);
    wal_fd_ = open(wal_path_.c_str(), O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (wal_fd_ < 0) throw std::runtime_error("unable to open WAL: " + wal_path_);
    load_existing_segments();
    recover_wal();
    first_unsynced_segment_index_ = active_segment_index_;
}

Log::~Log() {
    if (wal_fd_ >= 0) close(wal_fd_);
}

void Log::load_existing_segments() {
    std::vector<fs::path> segment_paths;
    for (const auto& entry : fs::directory_iterator(log_directory_)) {
        if (!entry.is_regular_file()) {
            continue;
        }

        const std::string filename = entry.path().filename().string();
        if (filename.rfind("segment-", 0) == 0 &&
            filename.size() > 8 &&
            filename.substr(filename.size() - 4) == ".log") {
            segment_paths.push_back(entry.path());
        }
    }

    std::sort(segment_paths.begin(), segment_paths.end());

    if (segment_paths.empty()) {
        const std::string path = (fs::path(log_directory_) / "segment-0.log").string();
        segments.push_back(std::make_unique<LogSegment>(path));
        active_segment = segments.back().get();
        active_segment_index_ = 0;
        return;
    }

    for (const fs::path& path : segment_paths) {
        segments.push_back(std::make_unique<LogSegment>(path.string()));
        rebuild_index_from_segment(segments.size() - 1);
    }

    active_segment_index_ = segments.size() - 1;
    active_segment = segments[active_segment_index_].get();
}

void Log::rebuild_index_from_segment(size_t segment_index) {
    LogSegment* segment = segments[segment_index].get();
    uint64_t position = 0;

    while (position < segment->sizes()) {
        try {
            const std::string message = segment->read(position);
            if (next_offset_ % kIndexStride == 0 || position == 0) {
                index_.push_back(LogIndexEntry{next_offset_, segment_index, position});
            }
            ++next_offset_;
            position += sizeof(uint64_t) + static_cast<uint64_t>(message.size());
        } catch (const std::exception&) {
            // A crash can leave a partially-written tail. It was never indexed
            // and is safely removed; a durable WAL entry will restore it.
            segment->truncate(position);
            break;
        }
    }
}

uint64_t Log::append(const std::string& message) {
    const std::vector<uint64_t> offsets = append_batch(std::vector<std::string>{message});
    if (offsets.empty()) throw std::runtime_error("append failed");
    return offsets.front();
}

std::vector<uint64_t> Log::append_batch(const std::vector<std::string>& messages) {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<uint64_t> offsets;
    offsets.reserve(messages.size());
    size_t index = 0;
    while (index < messages.size()) {
        const size_t begin = index;
        uint64_t simulated_size = active_segment->sizes();
        size_t chunk_bytes = 0;
        while (index < messages.size() &&
               pending_appends_ + (index - begin) < sync_batch_size_) {
            if (index > begin && chunk_bytes >= kMaxChunkBytes) break;
            const size_t record_bytes = sizeof(uint64_t) + messages[index].size();
            chunk_bytes += record_bytes;
            simulated_size += record_bytes;
            ++index;
            // A segment rolls after the record that fills it, matching append.
            if (simulated_size >= max_segment_size_) break;
        }
        append_chunk(messages, begin, index, offsets);
    }
    return offsets;
}

void Log::append_chunk(
    const std::vector<std::string>& messages,
    size_t begin,
    size_t end,
    std::vector<uint64_t>& offsets
) {
    const size_t count = end - begin;
    size_t segment_bytes = 0;
    size_t wal_bytes = 0;
    for (size_t i = begin; i < end; ++i) {
        segment_bytes += sizeof(uint64_t) + messages[i].size();
        wal_bytes += sizeof(uint64_t) * 2 + messages[i].size();
    }

    std::string segment_buf(segment_bytes, '\0');
    std::string wal_buf(wal_bytes, '\0');
    uint64_t position = active_segment->sizes();
    size_t segment_pos = 0;
    size_t wal_pos = 0;
    for (size_t i = begin; i < end; ++i) {
        const uint64_t offset = next_offset_;
        const uint64_t length = messages[i].size();
        offsets.push_back(offset);
        if (offset % kIndexStride == 0 || position == 0) {
            index_.push_back(LogIndexEntry{offset, active_segment_index_, position});
        }

        std::memcpy(wal_buf.data() + wal_pos, &offset, sizeof(offset));
        wal_pos += sizeof(offset);
        std::memcpy(wal_buf.data() + wal_pos, &length, sizeof(length));
        wal_pos += sizeof(length);
        if (length > 0) {
            std::memcpy(wal_buf.data() + wal_pos, messages[i].data(), length);
            wal_pos += length;
        }

        std::memcpy(segment_buf.data() + segment_pos, &length, sizeof(length));
        segment_pos += sizeof(length);
        if (length > 0) {
            std::memcpy(segment_buf.data() + segment_pos, messages[i].data(), length);
            segment_pos += length;
        }

        position += sizeof(uint64_t) + length;
        ++next_offset_;
    }

    if (!write_full(wal_fd_, wal_buf.data(), wal_buf.size())) {
        throw std::runtime_error("unable to write WAL");
    }
    active_segment->append_bytes(segment_buf.data(), segment_buf.size());
    pending_appends_ += count;
    if (active_segment->sizes() >= max_segment_size_) rotate_segment();
    if (pending_appends_ >= sync_batch_size_) sync_pending();
}

void Log::rotate_segment() {
    const std::string path = (fs::path(log_directory_) /
                              ("segment-" + std::to_string(segments.size()) + ".log"))
                                 .string();
    segments.push_back(std::make_unique<LogSegment>(path));
    active_segment_index_ = segments.size() - 1;
    active_segment = segments[active_segment_index_].get();
}

std::string Log::fetch(uint64_t offset) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (offset >= next_offset_) {
        throw std::out_of_range("Invalid offset");
    }

    auto it = std::upper_bound(index_.begin(), index_.end(), offset,
        [](uint64_t value, const LogIndexEntry& entry) { return value < entry.offset; });
    if (it == index_.begin()) throw std::out_of_range("missing sparse index checkpoint");
    --it;

    uint64_t current_offset = it->offset;
    size_t segment_index = it->segment_index;
    uint64_t position = it->byte_position;
    while (true) {
        const std::string record = segments[segment_index]->read(position);
        if (current_offset == offset) return record;
        ++current_offset;
        position += sizeof(uint64_t) + record.size();
        if (position == segments[segment_index]->sizes() && segment_index + 1 < segments.size()) {
            ++segment_index;
            position = 0;
        }
        if (current_offset > offset || segment_index >= segments.size()) {
            throw std::out_of_range("invalid sparse index traversal");
        }
    }
}

void Log::flush() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (pending_appends_ > 0) sync_pending();
}

void Log::sync_pending() {
    // WAL reaches stable storage before any corresponding segment data.
    // Only segments written since the previous barrier are synced.
    if (fdatasync(wal_fd_) != 0) throw std::runtime_error("WAL fsync failed");
    for (size_t i = first_unsynced_segment_index_; i < segments.size(); ++i) {
        segments[i]->sync();
    }
    if (ftruncate(wal_fd_, 0) != 0) throw std::runtime_error("unable to clear WAL");
    pending_appends_ = 0;
    first_unsynced_segment_index_ = active_segment_index_;
}

void Log::recover_wal() {
    const off_t end = lseek(wal_fd_, 0, SEEK_END);
    if (end <= 0) return;

    bool appended = false;
    const size_t recovery_start = active_segment_index_;
    uint64_t position = 0;
    while (position < static_cast<uint64_t>(end)) {
        uint64_t offset = 0;
        uint64_t length = 0;
        if (!pread_full(wal_fd_, &offset, sizeof(offset), position)) break;
        position += sizeof(offset);
        if (!pread_full(wal_fd_, &length, sizeof(length), position) || length > 16 * 1024 * 1024) break;
        position += sizeof(length);
        std::string message(length, '\0');
        if (length > 0 && !pread_full(wal_fd_, message.data(), length, position)) break;
        position += length;
        if (offset == next_offset_) {
            const uint64_t byte_position = active_segment->append(message);
            if (next_offset_ % kIndexStride == 0 || byte_position == 0) {
                index_.push_back(LogIndexEntry{next_offset_, active_segment_index_, byte_position});
            }
            ++next_offset_;
            appended = true;
            if (active_segment->sizes() >= max_segment_size_) rotate_segment();
        }
    }
    if (appended) {
        for (size_t i = recovery_start; i < segments.size(); ++i) segments[i]->sync();
    }
    if (ftruncate(wal_fd_, 0) != 0) throw std::runtime_error("unable to clear WAL");
}
