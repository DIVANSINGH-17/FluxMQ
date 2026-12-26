// Drives one running server and prints a single line of results:
// operations per second, median latency and 99th percentile latency.
#include "net/tcp.hpp"

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <future>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using namespace fluxmq::net;
using Clock = std::chrono::steady_clock;
// Each closed connection holds a local port for a while. Stay far below the limit.
constexpr std::size_t max_reconnects = 1000;
using Latencies = std::vector<double>; // Microseconds.

fluxmq::Offset preload(std::uint16_t port, const std::string& topic, const std::string& payload) {
    constexpr fluxmq::Offset records = 2000;
    Connection connection(port, 10);
    const auto body = encode_request({Operation::append, topic, payload});
    for (fluxmq::Offset i = 0; i < records; ++i) {
        if (decode_response(Operation::append, connection.exchange(body, max_body_size)).status != Status::ok) {
            throw std::runtime_error("preload failed");
        }
    }
    return records;
}

Latencies run_client(std::uint16_t port, Request request, bool reconnect,
                     fluxmq::Offset records, unsigned id, Clock::time_point deadline) {
    Latencies latencies;
    latencies.reserve(1 << 18);
    std::optional<Connection> connection;
    for (std::uint64_t i = id * 7919; Clock::now() < deadline; ++i) {
        if (reconnect && latencies.size() == max_reconnects) {
            break;
        }
        if (request.operation == Operation::read) {
            request.offset = i % records;
        }
        const auto start = Clock::now();
        if (!connection || reconnect) {
            connection.emplace(port, 10);
        }
        const auto reply = connection->exchange(encode_request(request), max_body_size);
        latencies.push_back(std::chrono::duration<double, std::micro>(Clock::now() - start).count());
        if (decode_response(request.operation, reply).status != Status::ok) {
            throw std::runtime_error("operation failed with status " + std::to_string(reply[0]));
        }
    }
    return latencies;
}

} // namespace

int main(int argc, char* argv[]) {
    if (argc != 8) {
        std::cerr << "Usage: fluxmq_load PORT TOPIC append|read CLIENTS BYTES SECONDS keep|reconnect\n";
        return EXIT_FAILURE;
    }
    std::signal(SIGPIPE, SIG_IGN);
    try {
        const auto port = static_cast<std::uint16_t>(std::stoul(argv[1]));
        const std::string topic = argv[2];
        const bool read = std::string_view{argv[3]} == "read";
        const auto clients = static_cast<unsigned>(std::stoul(argv[4]));
        const std::string payload(std::stoul(argv[5]), 'x');
        const std::chrono::duration<double> seconds(std::stod(argv[6]));
        const bool reconnect = std::string_view{argv[7]} == "reconnect";
        const auto records = read ? preload(port, topic, payload) : 0;
        const Request request{read ? Operation::read : Operation::append, topic,
                              read ? std::string_view{} : std::string_view{payload}};

        const auto start = Clock::now();
        const auto deadline = start + std::chrono::duration_cast<Clock::duration>(seconds);
        std::vector<std::future<Latencies>> running;
        for (unsigned id = 0; id < clients; ++id) {
            running.push_back(std::async(std::launch::async, run_client, port, request, reconnect,
                                         records, id, deadline));
        }
        Latencies all;
        for (auto& client : running) {
            const auto part = client.get();
            all.insert(all.end(), part.begin(), part.end());
        }
        const std::chrono::duration<double> elapsed = Clock::now() - start;
        if (all.empty()) {
            throw std::runtime_error("no operation finished");
        }
        std::sort(all.begin(), all.end());
        std::cout << static_cast<double>(all.size()) / elapsed.count() << ' ' << all[all.size() / 2]
                  << ' ' << all[all.size() * 99 / 100] << '\n';
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return EXIT_FAILURE;
    }
    return EXIT_SUCCESS;
}
