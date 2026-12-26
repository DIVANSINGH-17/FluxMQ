#include "net/tcp.hpp"

#include "bytes.hpp"
#include "net/log.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>

#include <array>
#include <cerrno>
#include <condition_variable>
#include <iostream>
#include <mutex>
#include <optional>
#include <queue>
#include <stdexcept>
#include <stop_token>
#include <system_error>
#include <thread>
#include <utility>

namespace fluxmq::net {
namespace {

constexpr std::size_t worker_count = 4;
constexpr std::size_t queue_capacity = 8;

class ConnectionQueue {
public:
    // The accept loop is the only producer. When the last slot fills, pause
    // here so it cannot accept another socket until a worker takes one.
    void submit(Socket client) {
        std::unique_lock lock(mutex_);
        waiting_.push(std::move(client));
        has_work_.notify_one();
        has_space_.wait(lock, [this] { return waiting_.size() < queue_capacity; });
    }

    std::optional<Socket> take(std::stop_token stop) {
        std::unique_lock lock(mutex_);
        has_work_.wait(lock, stop, [this] { return !waiting_.empty(); });
        if (stop.stop_requested()) {
            return std::nullopt;
        }
        Socket client = std::move(waiting_.front());
        waiting_.pop();
        has_space_.notify_one();
        return client;
    }

private:
    std::queue<Socket> waiting_;
    std::mutex mutex_;
    std::condition_variable_any has_work_;
    std::condition_variable has_space_;
};

sockaddr_in loopback(std::uint16_t port) {
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(port);
    return address;
}

void set_timeouts(int fd, int seconds) {
    const timeval timeout{seconds, 0};
    check_call(::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)), "receive timeout");
    check_call(::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)), "send timeout");
}

// Each call can transfer fewer bytes than requested. Only advance by the actual count.
void send_all(int fd, std::string_view bytes) {
    while (!bytes.empty()) {
        const auto count = ::send(fd, bytes.data(), bytes.size(), 0);
        if (count == -1 && errno == EINTR) {
            continue;
        }
        if (count <= 0) {
            throw std::system_error(count == 0 ? EPIPE : errno, std::generic_category(), "send");
        }
        bytes.remove_prefix(static_cast<std::size_t>(count));
    }
}

bool receive_exact(int fd, char* destination, std::size_t remaining) {
    while (remaining > 0) {
        const auto count = ::recv(fd, destination, remaining, 0);
        if (count == -1 && errno == EINTR) {
            continue;
        }
        if (count == 0) {
            return false;
        }
        if (count == -1) {
            throw std::system_error(errno, std::generic_category(), "receive");
        }
        destination += count;
        remaining -= static_cast<std::size_t>(count);
    }
    return true;
}

void send_frame(int fd, std::string_view body) {
    // One send for the whole frame. A separate small header costs a system call
    // and can wait for the peer's delayed acknowledgement on a reused connection.
    std::string frame;
    frame.reserve(4 + body.size());
    append_integer(frame, body.size(), 4);
    frame.append(body);
    send_all(fd, frame);
}

std::optional<std::string> receive_frame(int fd, std::size_t limit = max_body_size) {
    std::uint32_t header{};
    if (!receive_exact(fd, reinterpret_cast<char*>(&header), sizeof(header))) {
        return std::nullopt;
    }
    const auto length = ntohl(header);
    // Check the peer's length before allocating any body storage.
    if (length == 0 || length > limit) {
        throw std::runtime_error("invalid frame length");
    }
    std::string body(length, '\0');
    if (!receive_exact(fd, body.data(), body.size())) {
        return std::nullopt;
    }
    return body;
}

void run_worker(std::stop_token stop, ConnectionQueue& queue, Broker& broker, Replication* replication) {
    // Roles can change while this worker runs, so every replica allows a copy header.
    const auto extra = replication ? Replication::peer_header_size : 0;
    while (auto client = queue.take(stop)) {
        // Interrupt a blocking socket call if the pool unwinds after a server error.
        std::stop_callback interrupt(stop, [fd = client->fd()] { ::shutdown(fd, SHUT_RDWR); });
        try {
            set_timeouts(client->fd(), 10);
            while (const auto body = receive_frame(client->fd(), max_body_size + extra)) {
                send_frame(client->fd(), handle_request(broker, replication, *body));
            }
        } catch (const std::runtime_error& error) {
            log_line("Connection closed", error.what());
        }
    }
}

} // namespace

void serve(std::uint16_t port, std::optional<std::filesystem::path> data_dir,
           std::optional<ReplicationConfig> config) {
    if (config && (!data_dir || config->follower_port == 0 || config->follower_port == port)) {
        throw std::invalid_argument("replication requires a data directory and a distinct nonzero follower port");
    }
    if (!config && data_dir && has_replica_state(*data_dir)) {
        // Writing alone here would bypass the fence and split the history.
        throw std::runtime_error("this directory belongs to a replicated topic, "
                                 "start it with --leader or --follower");
    }
    const Socket listener(::socket(AF_INET, SOCK_STREAM, 0));
    const int reuse = 1;
    check_call(::setsockopt(listener.fd(), SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)), "reuse address");
    auto address = loopback(port);
    check_call(::bind(listener.fd(), reinterpret_cast<sockaddr*>(&address), sizeof(address)), "bind");
    socklen_t size = sizeof(address);
    check_call(::getsockname(listener.fd(), reinterpret_cast<sockaddr*>(&address), &size), "getsockname");
    if (config && config->follower_port == ntohs(address.sin_port)) {
        throw std::invalid_argument("leader cannot replicate to its own port");
    }
    // Recover and rebuild the replica position before accepting any clients.
    Broker broker(data_dir);
    std::optional<Replication> replication;
    if (config) {
        replication.emplace(broker, std::move(*config), *data_dir, ntohs(address.sin_port));
    }
    check_call(::listen(listener.fd(), SOMAXCONN), "listen");
    // Workers join before their shared queue, replication state and broker are destroyed.
    ConnectionQueue queue;
    std::array<std::jthread, worker_count> workers;
    for (auto& worker : workers) {
        worker = std::jthread([&queue, &broker, &replication](std::stop_token stop) {
            run_worker(stop, queue, broker, replication ? &*replication : nullptr);
        });
    }

    std::cout << "Listening on 127.0.0.1:" << ntohs(address.sin_port) << std::endl;
    for (;;) {
        const int fd = ::accept(listener.fd(), nullptr, nullptr);
        if (fd == -1 && (errno == EINTR || errno == ECONNABORTED)) {
            continue;
        }
        queue.submit(Socket(fd));
    }
}

Connection::Connection(std::uint16_t port, int timeout_seconds)
    : socket_(::socket(AF_INET, SOCK_STREAM, 0)) {
    set_timeouts(socket_.fd(), timeout_seconds);
    auto address = loopback(port);
    check_call(::connect(socket_.fd(), reinterpret_cast<sockaddr*>(&address), sizeof(address)), "connect");
}

std::string Connection::exchange(std::string_view body, std::size_t response_limit) {
    send_frame(socket_.fd(), body);
    auto response = receive_frame(socket_.fd(), response_limit);
    if (!response) {
        throw std::runtime_error("connection closed before a complete response arrived");
    }
    return std::move(*response);
}

Response send_request(std::uint16_t port, const Request& request) {
    const auto body = encode_request(request);
    // A maximum-size Phase 5 record must still fit with its delivery metadata.
    const auto extra = request.operation == Operation::poll ? delivery_metadata_size : 0;
    return decode_response(request.operation, Connection(port, 10).exchange(body, max_body_size + extra));
}

} // namespace fluxmq::net
