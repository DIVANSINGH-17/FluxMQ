#include "net/protocol.hpp"
#include "net/log.hpp"
#include "net/replication.hpp"
#include "bytes.hpp"
#include "topic_prefix.hpp"

#include <limits>
#include <stdexcept>

namespace fluxmq::net {
namespace {

std::string reply(Status status) {
    return std::string(1, static_cast<char>(status));
}

std::string offset_reply(Offset offset) {
    auto response = reply(Status::ok);
    append_integer(response, offset, 8);
    return response;
}

} // namespace

std::string encode_request(const Request& request) {
    if (request.topic.empty() || request.topic.size() > std::numeric_limits<std::uint16_t>::max()) {
        throw std::invalid_argument("topic must contain 1 to 65535 bytes");
    }
    const bool create = request.operation == Operation::create;
    if (request.partition_count == 0 || request.partition_count > Broker::max_partitions) {
        throw std::invalid_argument("partition count must be 1 to " + std::to_string(Broker::max_partitions));
    }
    const bool topic_only = create || request.operation == Operation::partitions ||
                            request.operation == Operation::sync ||
                            request.operation == Operation::promote ||
                            request.operation == Operation::role;
    if ((!create && request.partition_count != 1) || (topic_only && request.partition != 0)) {
        throw std::invalid_argument("unexpected partition option");
    }
    auto body = encode_topic_prefix(static_cast<char>(request.operation), request.topic,
                                    create ? request.partition_count : request.partition,
                                    create ? 1 : 0);
    if (request.operation == Operation::append) {
        if (request.payload.size() > max_body_size - body.size()) {
            throw std::invalid_argument("request exceeds 1 MiB");
        }
        body.append(request.payload);
    } else if (request.operation == Operation::read) {
        append_integer(body, request.offset, 8);
    } else if (request.operation == Operation::promote) {
        append_integer(body, request.follower_port, 2);
    } else if (request.operation == Operation::sync) {
        body.append(request.group); // Continue after this group. Usually empty.
    } else if (!topic_only) {
        if (request.group.empty() || request.group.size() > std::numeric_limits<std::uint16_t>::max()) {
            throw std::invalid_argument("group must contain 1 to 65535 bytes");
        }
        append_integer(body, request.group.size(), 2);
        body.append(request.group);
        if (request.operation == Operation::commit) {
            append_integer(body, request.offset, 8);
            append_integer(body, request.receipt, 8);
        }
    }
    return body;
}

Response decode_response(Operation operation, std::string_view body) {
    if (body.empty()) {
        throw std::runtime_error("empty response");
    }
    const auto status = static_cast<Status>(body.front());
    body.remove_prefix(1);
    if (status == Status::ok) {
        if (operation == Operation::read) {
            return {status, std::string(body)};
        }
        if (operation == Operation::poll && body.size() >= delivery_metadata_size) {
            return {status, std::string(body.substr(delivery_metadata_size)),
                    read_integer(body.substr(0, 8)), read_integer(body.substr(8, 8))};
        }
        if ((operation == Operation::append || operation == Operation::commit ||
             operation == Operation::position) && body.size() == 8) {
            return {status, {}, read_integer(body)};
        }
        if (operation == Operation::sync && body.size() >= 16) {
            return {.status = status, .payload = std::string(body.substr(16)), .offset = read_integer(body.substr(0, 8)),
                    .target = read_integer(body.substr(8, 8))};
        }
        if (operation == Operation::promote && body.size() == 8) {
            return {.status = status, .replica = {read_integer(body), Role::leader}};
        }
        if (operation == Operation::role && body.size() == 19 &&
            body[0] >= static_cast<char>(Role::behind) && body[0] <= static_cast<char>(Role::leader)) {
            return {.status = status, .offset = read_integer(body.substr(9, 8)),
                    .replica = {read_integer(body.substr(1, 8)), static_cast<Role>(body[0])},
                    .follower_port = static_cast<std::uint16_t>(read_integer(body.substr(17, 2)))};
        }
        if (operation == Operation::create && body.empty()) {
            return {status};
        }
        if (operation == Operation::partitions && body.size() == 2) {
            const auto count = read_integer(body);
            if (count > 0 && count <= Broker::max_partitions) {
                return {.status = status, .partition_count = static_cast<std::uint16_t>(count)};
            }
        }
        throw std::runtime_error("invalid success response");
    }

    // Every other status is a single byte and applies to specific operations.
    if (!body.empty()) {
        throw std::runtime_error("unexpected data after response status");
    }
    switch (status) {
    case Status::topic_exists:
    case Status::partition_count_mismatch:
        if (operation == Operation::create) {
            return {status};
        }
        break;
    case Status::end_of_log:
        if (operation == Operation::read || operation == Operation::poll) {
            return {status};
        }
        break;
    case Status::group_busy:
        if (operation == Operation::poll) {
            return {status};
        }
        break;
    case Status::invalid_receipt:
        if (operation == Operation::commit) {
            return {status};
        }
        break;
    case Status::invalid_offset:
        if (operation == Operation::read) {
            return {status};
        }
        break;
    case Status::invalid_partition:
        switch (operation) {
        case Operation::append:
        case Operation::read:
        case Operation::poll:
        case Operation::commit:
        case Operation::position:
            return {status};
        default:
            break;
        }
        break;
    case Status::unknown_topic:
    case Status::wrong_role:
        return {status};
    case Status::replica_unavailable:
    case Status::replica_conflict:
    case Status::stale_leader:
        if (operation == Operation::append || operation == Operation::sync ||
            (operation == Operation::commit && status == Status::stale_leader)) {
            return {status};
        }
        break;
    case Status::replication_uncertain:
        if (operation == Operation::append) {
            return {status};
        }
        break;
    case Status::replica_behind:
        if (operation == Operation::append || operation == Operation::promote) {
            return {status};
        }
        break;
    case Status::invalid_request:
    case Status::storage_error:
        return {status};
    default:
        break;
    }
    throw std::runtime_error("invalid response for this operation");
}

} // namespace fluxmq::net
