#pragma once

#include "core/broker.hpp"
#include "net/replica_state.hpp"

#include <cstddef>
#include <string>
#include <string_view>

namespace fluxmq::net {

class Replication;

// The four-byte length prefix is separate from this budget.
inline constexpr std::size_t max_body_size = 1024 * 1024;
inline constexpr std::size_t delivery_metadata_size = 16; // Offset and receipt.

enum class Operation : char {
    create = 1, append = 2, read = 3, poll = 4, commit = 5, position = 6, partitions = 7,
    sync = 8, promote = 11, role = 12 // The peer protocol uses 9, 10 and 13.
};
enum class Status : char {
    ok = 0,
    topic_exists = 1,
    end_of_log = 2,
    unknown_topic = 3,
    invalid_offset = 4,
    invalid_request = 5,
    storage_error = 6,
    group_busy = 7,
    invalid_receipt = 8,
    invalid_partition = 9,
    partition_count_mismatch = 10,
    wrong_role = 11,
    replica_unavailable = 12,
    replica_conflict = 13,
    replication_uncertain = 14,
    replica_behind = 15,
    stale_leader = 16,
};

// The synchronous client borrows its input and owns the decoded reply.
struct Request {
    Operation operation;
    std::string_view topic;
    std::string_view payload{};
    Offset offset{};
    std::string_view group{};
    Receipt receipt{};
    PartitionId partition = 0;
    std::uint16_t partition_count = 1;
    std::uint16_t follower_port = 0;
};

struct Response {
    Status status;
    std::string payload{};
    Offset offset{};
    Receipt receipt{};
    std::uint16_t partition_count{};
    Offset target{}; // The leader's next offset in a sync reply.
    ReplicaState replica{};
    std::uint16_t follower_port{};
};

std::string encode_request(const Request& request);
std::string handle_request(Broker& broker, Replication* replication, std::string_view body);
Response decode_response(Operation operation, std::string_view body);

} // namespace fluxmq::net
