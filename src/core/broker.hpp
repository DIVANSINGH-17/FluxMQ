#pragma once

#include "storage/segmented_log.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <variant>
#include <vector>

namespace fluxmq {

using Offset = std::uint64_t;
using Receipt = std::uint64_t;
using PartitionId = std::uint16_t;

struct Delivery {
    Offset offset;
    Receipt receipt;
    std::string payload;
};

// A group's saved progress. The receipt lets its last commit be retried safely.
struct GroupPosition {
    std::string group;
    Offset next;
    Receipt receipt;
};

class GroupBusy : public std::runtime_error {
public:
    GroupBusy() : std::runtime_error("group already has a delivery in progress") {}
};

class InvalidReceipt : public std::runtime_error {
public:
    InvalidReceipt() : std::runtime_error("stale or invalid delivery receipt") {}
};

class InvalidOffset : public std::out_of_range {
public:
    InvalidOffset() : std::out_of_range("offset exceeds the end of the partition") {}
};

class InvalidPartition : public std::out_of_range {
public:
    InvalidPartition() : std::out_of_range("partition outside the topic's range") {}
};

class PartitionCountMismatch : public std::invalid_argument {
public:
    PartitionCountMismatch() : std::invalid_argument("topic has a different partition count") {}
};

// Each operation on a shared broker is synchronized. Offsets are local to a partition.
class Broker {
public:
    using Clock = std::chrono::steady_clock;
    using Now = std::function<Clock::time_point()>;
    static constexpr auto lease_duration = std::chrono::seconds(60);
    static constexpr std::uint16_t max_partitions = 1024;

    Broker() : Broker(std::nullopt) {}
    explicit Broker(const std::optional<std::filesystem::path>& data_dir, Now now = Clock::now);

    // Repeating the same creation returns false. A different count is an error.
    [[nodiscard]] bool create_topic(const std::string& topic, std::uint16_t count = 1);
    [[nodiscard]] std::uint16_t partition_count(const std::string& topic) const;

    // Requires an existing topic. Returns the offset assigned to the payload.
    [[nodiscard]] Offset append(const std::string& topic, std::string payload,
                                PartitionId partition = 0);

    // Requires an existing topic. At the end, returns nullopt. Beyond it, throws InvalidOffset.
    [[nodiscard]] std::optional<std::string> read(const std::string& topic, Offset offset,
                                                  PartitionId partition = 0) const;

    // One live delivery per (topic, partition, group). Only commit advances the next offset.
    [[nodiscard]] std::optional<Delivery> poll(const std::string& topic, const std::string& group,
                                               PartitionId partition = 0);
    [[nodiscard]] Offset commit(const std::string& topic, const std::string& group,
                                Offset processed, Receipt receipt, PartitionId partition = 0);
    [[nodiscard]] Offset position(const std::string& topic, const std::string& group,
                                  PartitionId partition = 0) const;

    // For replication of partition 0. Groups are visited in name order, starting
    // after the given name. Groups without a commit are skipped.
    [[nodiscard]] std::optional<GroupPosition> next_group(const std::string& topic,
                                                          const std::string& after) const;
    // Moves a group forward to a copied position. An older position is ignored.
    void advance_group(const std::string& topic, const GroupPosition& position);

private:
    using Record = std::variant<std::string, storage::Location>;
    struct Lease {
        Receipt receipt;
        Clock::time_point expires;
    };
    struct Group {
        Offset next = 0;
        Receipt last_committed = 0;
        std::optional<Lease> active;
    };
    struct Partition {
        std::vector<Record> records;
        std::map<std::string, Group> groups;
    };
    using Topic = std::vector<Partition>;

    void restore(const std::string& topic, const storage::Entry& entry);
    std::string load_record(const Record& record) const;

    mutable std::mutex mutex_;
    std::unordered_map<std::string, Topic> topics_;
    std::optional<storage::SegmentedLog> disk_;
    Now now_;
    Receipt sequence_;
};

} // namespace fluxmq
