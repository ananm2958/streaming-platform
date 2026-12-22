#include "../include/protocol/frame.h"
#include "../include/protocol/protocol.h"

#include <arpa/inet.h>
#include <chrono>
#include <csignal>
#include <filesystem>
#include <iostream>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

namespace {
constexpr int kPort = 19100;
constexpr size_t kMessages = 256;
constexpr int kWarmupBatches = 4;
constexpr int kTimedBatches = 32;
const char* kDataDir = "/tmp/streaming-platform-perf";

int connect_client() {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int nodelay = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(kPort);
    inet_pton(AF_INET, "127.0.0.1", &address.sin_addr);
    if (connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

bool wait_until_ready(pid_t broker) {
    for (int attempt = 0; attempt < 100; ++attempt) {
        int status = 0;
        if (waitpid(broker, &status, WNOHANG) == broker) return false;
        const int fd = connect_client();
        if (fd >= 0) {
            close(fd);
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return false;
}

Response round_trip(int fd, const Request& request) {
    if (!write_frame(fd, encode_request(request))) return {false, "write_failed", uint64_t(-1)};
    std::string payload;
    if (!read_frame(fd, payload)) return {false, "read_failed", uint64_t(-1)};
    return parse_response(payload);
}
}

int main() {
    std::filesystem::remove_all(kDataDir);
    const pid_t broker = fork();
    if (broker == 0) {
        execl("./broker", "./broker", "--id", "10", "--port", "19100", "--host", "127.0.0.1", "--role", "leader", "--data-dir", kDataDir, nullptr);
        _exit(1);
    }
    if (!wait_until_ready(broker)) {
        kill(broker, SIGTERM);
        waitpid(broker, nullptr, 0);
        return 1;
    }

    const int fd = connect_client();
    if (fd < 0) {
        kill(broker, SIGTERM);
        waitpid(broker, nullptr, 0);
        return 1;
    }

    const std::string message(512, 'p');
    Request batch{RequestType::BATCH_PRODUCE, "throughput", 0, "", 0, 0};
    batch.messages.assign(kMessages, message);

    for (int i = 0; i < kWarmupBatches; ++i) {
        const Response warmup = round_trip(fd, batch);
        if (!warmup.success || warmup.appended_offsets.size() != kMessages) {
            close(fd);
            kill(broker, SIGTERM);
            waitpid(broker, nullptr, 0);
            return 1;
        }
    }

    const auto started = std::chrono::steady_clock::now();
    for (int i = 0; i < kTimedBatches; ++i) {
        const Response response = round_trip(fd, batch);
        if (!response.success || response.appended_offsets.size() != kMessages) {
            close(fd);
            kill(broker, SIGTERM);
            waitpid(broker, nullptr, 0);
            return 1;
        }
    }
    const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();
    const double messages = static_cast<double>(kTimedBatches * kMessages);
    const double bytes = messages * static_cast<double>(message.size());
    std::cout << "localhost TCP batched 512-byte throughput: "
              << (messages / seconds) << " msgs/s, "
              << (bytes / 1024.0 / 1024.0 / seconds) << " MiB/s\n";
    close(fd);
    kill(broker, SIGTERM);
    waitpid(broker, nullptr, 0);
    return 0;
}
