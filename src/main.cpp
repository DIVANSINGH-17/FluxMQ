#include "net/tcp.hpp"

#include <charconv>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string_view>

namespace {

using fluxmq::net::Operation;
using fluxmq::net::Request;
using fluxmq::net::Role;
using fluxmq::net::Status;

template<class Integer>
Integer parse_number(std::string_view text, const char* error) {
    Integer number{};
    const auto end = text.data() + text.size();
    const auto result = std::from_chars(text.data(), end, number);
    if (result.ec != std::errc{} || result.ptr != end) {
        throw std::invalid_argument(error);
    }
    return number;
}

int run_client(std::uint16_t port, Request request) {
    if (port == 0) {
        throw std::invalid_argument("client port must be 1 to 65535");
    }
    auto response = fluxmq::net::send_request(port, request);
    // Each request performs one bounded catch-up step. Stopping here is safe:
    // the next sync asks the follower where to resume.
    while (request.operation == Operation::sync && response.status == Status::ok &&
           (response.offset != response.target || !response.payload.empty())) {
        if (response.payload.empty()) {
            std::cout << "catching up, follower has " << response.offset << " of "
                      << response.target << " records" << std::endl;
        } else {
            std::cout << "copying group positions" << std::endl;
        }
        const auto resume_group = std::move(response.payload);
        request.group = resume_group;
        response = fluxmq::net::send_request(port, request);
    }
    switch (response.status) {
    case Status::ok:
        switch (request.operation) {
        case Operation::create:
            std::cout << "created\n";
            break;
        case Operation::partitions:
            std::cout << response.partition_count << '\n';
            break;
        case Operation::sync:
            std::cout << "synced, next offset: " << response.offset << '\n';
            break;
        case Operation::promote:
            std::cout << "promoted, leader in term " << response.replica.term << '\n';
            break;
        case Operation::role:
            if (response.replica.role == Role::leader) {
                std::cout << "leader, term " << response.replica.term << ", next offset "
                          << response.offset << ", follower port " << response.follower_port << '\n';
            } else {
                std::cout << "follower, term " << response.replica.term << ", next offset "
                          << response.offset << (response.replica.role == Role::ready
                                 ? ", ready to promote\n" : ", not ready to promote\n");
            }
            break;
        case Operation::append:
            std::cout << response.offset << '\n';
            break;
        case Operation::read:
            std::cout << "record: " << response.payload << '\n';
            break;
        case Operation::poll:
            std::cout << "offset: " << response.offset << '\n'
                      << "receipt: " << response.receipt << '\n'
                      << "record: " << response.payload << '\n';
            break;
        case Operation::commit:
        case Operation::position:
            std::cout << "next offset: " << response.offset << '\n';
            break;
        }
        return EXIT_SUCCESS;
    case Status::topic_exists:
        std::cout << "topic already exists\n";
        return EXIT_SUCCESS;
    case Status::end_of_log:
        std::cout << "caught up\n";
        return EXIT_SUCCESS;
    case Status::unknown_topic:
        std::cerr << "unknown topic\n";
        break;
    case Status::invalid_offset:
        std::cerr << "offset beyond end of topic\n";
        break;
    case Status::invalid_request:
        std::cerr << "invalid request\n";
        break;
    case Status::storage_error:
        std::cerr << "storage error, check the server data directory before retrying\n";
        break;
    case Status::group_busy:
        std::cerr << "group busy, a delivery is in progress\n";
        break;
    case Status::invalid_receipt:
        std::cerr << "stale or invalid delivery receipt or offset\n";
        break;
    case Status::invalid_partition:
        std::cerr << "invalid partition for this topic\n";
        break;
    case Status::partition_count_mismatch:
        std::cerr << "topic already exists with a different partition count\n";
        break;
    case Status::wrong_role:
        std::cerr << (request.operation == Operation::promote || request.operation == Operation::role
                          ? "this server does not replicate a topic\n"
                          : "this operation requires the leader of a replicated topic\n");
        break;
    case Status::replica_unavailable:
        std::cerr << "follower unavailable or rejected the request, check the peer and run sync\n";
        break;
    case Status::replica_conflict:
        std::cerr << "replica histories disagree, inspect both logs\n";
        break;
    case Status::replica_behind:
        std::cerr << (request.operation == Operation::promote
                          ? "this follower may lack confirmed records, finish sync from its leader first\n"
                          : "follower is behind, record not stored. Run sync, then retry the append.\n");
        break;
    case Status::stale_leader:
        std::cerr << "a newer leader exists, this broker is now a follower. Use the new leader.\n";
        break;
    case Status::replication_uncertain:
        std::cerr << "stored on leader, follower confirmation uncertain. Run sync. "
                     "Repeating append may duplicate the record.\n";
        break;
    }
    return EXIT_FAILURE;
}

} // namespace

int main(int argc, char* argv[]) {
    if (argc == 2 && std::string_view{argv[1]} == "--version") {
        std::cout << "FluxMQ " << FLUXMQ_VERSION << '\n';
        return EXIT_SUCCESS;
    }

    // Every acknowledged write is already synced, so stopping at once is safe. As a
    // container's first process, FluxMQ would otherwise ignore these signals.
    for (const int signal : {SIGTERM, SIGINT}) {
        std::signal(signal, [](int) { std::_Exit(EXIT_SUCCESS); });
    }
    // A peer can disconnect during send(). Handle EPIPE through the normal error path.
    std::signal(SIGPIPE, SIG_IGN);
    try {
        if (argc >= 3) {
            const std::string_view command = argv[1];
            const auto port = parse_number<std::uint16_t>(argv[2], "invalid port");
            if (command == "serve" && argc == 3) {
                fluxmq::net::serve(port);
                return EXIT_SUCCESS;
            }
            if (command == "serve" && argc == 5 && std::string_view{argv[3]} == "--data-dir") {
                fluxmq::net::serve(port, std::filesystem::path(argv[4]));
                return EXIT_SUCCESS;
            }
            if (command == "serve" && argc >= 7 && std::string_view{argv[3]} == "--data-dir") {
                const std::string_view role = argv[5];
                if (role == "--follower" && argc == 7) {
                    fluxmq::net::serve(port, argv[4], fluxmq::net::ReplicationConfig{argv[6], std::nullopt});
                    return EXIT_SUCCESS;
                }
                if (role == "--leader" && argc == 8) {
                    const auto peer = parse_number<std::uint16_t>(argv[7], "invalid follower port");
                    fluxmq::net::serve(port, argv[4], fluxmq::net::ReplicationConfig{argv[6], peer});
                    return EXIT_SUCCESS;
                }
            }
            if (command == "create" && (argc == 4 ||
                (argc == 6 && std::string_view{argv[4]} == "--partitions"))) {
                Request request{Operation::create, argv[3]};
                if (argc == 6) {
                    request.partition_count = parse_number<std::uint16_t>(argv[5], "invalid partition count");
                }
                return run_client(port, request);
            }
            if (command == "partitions" && argc == 4) {
                return run_client(port, {Operation::partitions, argv[3]});
            }
            if (command == "role" && argc == 4) {
                return run_client(port, {Operation::role, argv[3]});
            }
            if (command == "promote" && argc == 5) {
                Request request{Operation::promote, argv[3]};
                request.follower_port = parse_number<std::uint16_t>(argv[4], "invalid follower port");
                return run_client(port, request);
            }
            if (command == "sync" && argc == 4) {
                return run_client(port, {Operation::sync, argv[3]});
            }

            // Only inspect extra arguments. The topic or payload itself may be "--partition".
            fluxmq::PartitionId partition = 0;
            const int positional = command == "commit" ? 7 : 5;
            if (argc == positional + 2 && std::string_view{argv[positional]} == "--partition") {
                partition = parse_number<fluxmq::PartitionId>(argv[positional + 1], "invalid partition");
                argc = positional;
            }
            if (command == "append" && argc == 5) {
                return run_client(port, {.operation = Operation::append, .topic = argv[3],
                                         .payload = argv[4], .partition = partition});
            }
            if (command == "read" && argc == 5) {
                const auto offset = parse_number<fluxmq::Offset>(argv[4], "invalid offset");
                return run_client(port, {.operation = Operation::read, .topic = argv[3],
                                         .offset = offset, .partition = partition});
            }
            if ((command == "poll" || command == "position") && argc == 5) {
                const auto operation = command == "poll" ? Operation::poll : Operation::position;
                return run_client(port, {.operation = operation, .topic = argv[3],
                                         .group = argv[4], .partition = partition});
            }
            if (command == "commit" && argc == 7) {
                const auto offset = parse_number<fluxmq::Offset>(argv[5], "invalid offset");
                const auto receipt = parse_number<fluxmq::Receipt>(argv[6], "invalid receipt");
                return run_client(port, {.operation = Operation::commit, .topic = argv[3],
                                         .offset = offset, .group = argv[4], .receipt = receipt,
                                         .partition = partition});
            }
        }
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return EXIT_FAILURE;
    }

    std::cerr << "Usage: fluxmq --version\n"
                 "       fluxmq serve PORT [--data-dir DIR]\n"
                 "       fluxmq serve PORT --data-dir DIR --follower TOPIC\n"
                 "       fluxmq serve PORT --data-dir DIR --leader TOPIC FOLLOWER_PORT\n"
                 "       fluxmq sync PORT TOPIC\n"
                 "       fluxmq promote PORT TOPIC FOLLOWER_PORT\n"
                 "       fluxmq role PORT TOPIC\n"
                 "       fluxmq create PORT TOPIC [--partitions COUNT]\n"
                 "       fluxmq partitions PORT TOPIC\n"
                 "       fluxmq append PORT TOPIC PAYLOAD [--partition ID]\n"
                 "       fluxmq read PORT TOPIC OFFSET [--partition ID]\n"
                 "       fluxmq poll PORT TOPIC GROUP [--partition ID]\n"
                 "       fluxmq commit PORT TOPIC GROUP PROCESSED_OFFSET RECEIPT [--partition ID]\n"
                 "       fluxmq position PORT TOPIC GROUP [--partition ID]\n";
    return EXIT_FAILURE;
}
