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

std::string handle_group_request(Broker& broker, Replication* replication, Operation operation, const std::string& topic,
                                 PartitionId partition, std::string_view data) {
    if (data.size() < 2) {
        return reply(Status::invalid_request);
    }
    const auto size = read_integer(data.substr(0, 2));
    data.remove_prefix(2);
    const auto trailing = operation == Operation::commit ? delivery_metadata_size : 0;
    if (size == 0 || data.size() != size + trailing) {
        return reply(Status::invalid_request);
    }
    const std::string group(data.substr(0, size));
    data.remove_prefix(size);
    if (operation == Operation::position) {
        return offset_reply(broker.position(topic, group, partition));
    }
    if (operation == Operation::commit) {
        const auto processed = read_integer(data.substr(0, 8));
        const auto receipt = read_integer(data.substr(8, 8));
        if (replication && partition == 0) {
            return offset_reply(replication->commit(group, processed, receipt));
        }
        return offset_reply(broker.commit(topic, group, processed, receipt, partition));
    }
    const auto delivery = broker.poll(topic, group, partition);
    if (!delivery) {
        return reply(Status::end_of_log);
    }
    auto response = offset_reply(delivery->offset);
    append_integer(response, delivery->receipt, 8);
    response.append(delivery->payload);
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

std::string handle_request(Broker& broker, Replication* replication, std::string_view body) {
    if (body.size() > max_body_size && body.front() != Replication::copy_record) {
        return reply(Status::invalid_request);
    }
    const auto prefix = take_topic_prefix(body);
    if (!prefix) {
        return reply(Status::invalid_request);
    }
    const auto operation = static_cast<Operation>(prefix->code);
    const std::string topic(prefix->topic);
    const auto partition = prefix->selector.value_or(0);

    try {
        if (replication && topic != replication->topic()) {
            return reply(Status::unknown_topic);
        }
        if (prefix->code == Replication::probe || prefix->code == Replication::copy_record ||
            prefix->code == Replication::copy_group) {
            if (!replication) {
                return reply(Status::wrong_role);
            }
            if (prefix->selector) {
                return reply(Status::invalid_request);
            }
            return replication->handle_peer(prefix->code, body);
        }
        const bool any_role = operation == Operation::read || operation == Operation::partitions ||
                              operation == Operation::promote || operation == Operation::role;
        if (replication && !replication->leading() && !any_role) {
            return reply(Status::wrong_role);
        }
        switch (operation) {
        case Operation::create:
            if (!body.empty()) {
                return reply(Status::invalid_request);
            }
            return reply(broker.create_topic(topic, prefix->selector.value_or(1))
                             ? Status::ok : Status::topic_exists);
        case Operation::partitions: {
            if (!body.empty() || prefix->selector) {
                return reply(Status::invalid_request);
            }
            auto response = reply(Status::ok);
            append_integer(response, broker.partition_count(topic), 2);
            return response;
        }
        case Operation::append:
            if (replication) {
                if (partition != 0) {
                    return reply(Status::invalid_partition);
                }
                return offset_reply(replication->append(body));
            }
            return offset_reply(broker.append(topic, std::string(body), partition));
        case Operation::sync: {
            if (prefix->selector || body.size() > std::numeric_limits<std::uint16_t>::max()) {
                return reply(Status::invalid_request);
            }
            if (!replication) {
                return reply(Status::wrong_role);
            }
            const auto progress = replication->sync(std::string(body));
            auto response = offset_reply(progress.follower_next);
            append_integer(response, progress.leader_next, 8);
            response.append(progress.resume_group);
            return response;
        }
        case Operation::promote:
        case Operation::role: {
            const bool promote = operation == Operation::promote;
            if (prefix->selector || body.size() != (promote ? 2 : 0)) {
                return reply(Status::invalid_request);
            }
            if (!replication) {
                return reply(Status::wrong_role);
            }
            if (promote) {
                return offset_reply(replication->promote(static_cast<std::uint16_t>(read_integer(body))));
            }
            const auto report = replication->report();
            auto response = reply(Status::ok);
            response.push_back(static_cast<char>(report.state.role));
            append_integer(response, report.state.term, 8);
            append_integer(response, report.next, 8);
            append_integer(response, report.follower_port, 2);
            return response;
        }
        case Operation::read: {
            if (body.size() != 8) {
                return reply(Status::invalid_request);
            }
            const auto record = broker.read(topic, read_integer(body), partition);
            if (!record) {
                return reply(Status::end_of_log);
            }
            return reply(Status::ok) + *record;
        }
        case Operation::poll:
        case Operation::commit:
        case Operation::position:
            return handle_group_request(broker, replication, operation, topic, partition, body);
        }
    } catch (const ReplicationError& error) {
        log_line("Replication error", error.what());
        return reply(error.status);
    } catch (const GroupBusy&) {
        return reply(Status::group_busy);
    } catch (const InvalidReceipt&) {
        return reply(Status::invalid_receipt);
    } catch (const InvalidOffset&) {
        return reply(Status::invalid_offset);
    } catch (const InvalidPartition&) {
        return reply(Status::invalid_partition);
    } catch (const PartitionCountMismatch&) {
        return reply(Status::partition_count_mismatch);
    } catch (const std::invalid_argument&) {
        return reply(Status::invalid_request);
    } catch (const std::out_of_range&) {
        return reply(Status::unknown_topic);
    } catch (const storage::StorageError& error) {
        log_line("Storage error", error.what());
        return reply(Status::storage_error);
    }
    return reply(Status::invalid_request);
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
