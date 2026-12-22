#include "log_segment.h"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <stdexcept>
#include <unistd.h>

namespace {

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

LogSegment::LogSegment(const std::string& path)
    : fd_(-1),
      filePath(path),
      base_offset(0),
      current_size(0) {
    std::filesystem::create_directories(std::filesystem::path(filePath).parent_path());
    fd_ = open(filePath.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd_ < 0) throw std::runtime_error("unable to open log segment: " + filePath);

    const off_t end = lseek(fd_, 0, SEEK_END);
    if (end < 0) {
        close(fd_);
        fd_ = -1;
        throw std::runtime_error("unable to open log segment: " + filePath);
    }
    current_size = static_cast<uint64_t>(end);
}

LogSegment::~LogSegment() {
    if (fd_ >= 0) close(fd_);
}

uint64_t LogSegment::append_bytes(const char* data, size_t length) {
    const uint64_t position = current_size;
    size_t written = 0;
    while (written < length) {
        const ssize_t n = pwrite(
            fd_,
            data + written,
            length - written,
            static_cast<off_t>(position + written)
        );
        if (n < 0) {
            if (errno == EINTR) continue;
            throw std::runtime_error("log segment write failed");
        }
        if (n == 0) throw std::runtime_error("log segment write failed");
        written += static_cast<size_t>(n);
    }
    current_size += length;
    return position;
}

uint64_t LogSegment::append(const std::string& message) {
    const uint64_t length = message.size();
    std::string encoded(sizeof(length) + message.size(), '\0');
    std::memcpy(encoded.data(), &length, sizeof(length));
    if (!message.empty()) {
        std::memcpy(encoded.data() + sizeof(length), message.data(), message.size());
    }
    return append_bytes(encoded.data(), encoded.size());
}

std::string LogSegment::read(uint64_t position) {
    if (position > current_size || current_size - position < sizeof(uint64_t)) {
        throw std::out_of_range("invalid record position");
    }

    uint64_t length = 0;
    if (!pread_full(fd_, &length, sizeof(length), position) ||
        length > current_size - position - sizeof(length)) {
        throw std::out_of_range("incomplete record");
    }

    std::string message(length, '\0');
    if (length > 0 && !pread_full(fd_, message.data(), length, position + sizeof(length))) {
        throw std::out_of_range("incomplete record");
    }
    return message;
}

void LogSegment::flush() {}

void LogSegment::sync() {
    if (fdatasync(fd_) != 0) throw std::runtime_error("segment fsync failed");
}

void LogSegment::truncate(uint64_t size) {
    if (ftruncate(fd_, static_cast<off_t>(size)) != 0) {
        throw std::runtime_error("segment truncate failed");
    }
    current_size = size;
}

uint64_t LogSegment::sizes() const {
    return current_size;
}
