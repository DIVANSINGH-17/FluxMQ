#include "core/broker.hpp"

#include <limits>
#include <random>
#include <stdexcept>
#include <utility>

namespace fluxmq {
namespace {

// Preserve const access for reads. A missing topic and a bad partition are
// distinct client errors, even though both lookups use container indices.
auto& partition_at(auto& topic, PartitionId id) {
    if (id >= topic.size()) {
        throw InvalidPartition{};
    }
    return topic[id];
}

// Start each broker at a fresh point so receipts from before a restart
// are unlikely to match a newly issued delivery for the same offset.
Receipt initial_sequence() {
    std::random_device random;
    return (static_cast<Receipt>(random()) << 32) | random();
}

} // namespace

Broker::Broker(const std::optional<std::filesystem::path>& data_dir, Now now)
    : now_(std::move(now)), sequence_(initial_sequence()) {
    if (!data_dir) {
        return;
    }
    disk_.emplace(*data_dir);
    disk_->recover([this](const std::string& topic, const storage::Entry& entry) {
        restore(topic, entry);
    });
}

void Broker::restore(const std::string& topic, const storage::Entry& entry) {
    if (const auto* created = std::get_if<storage::TopicCreated>(&entry)) {
        if (created->count == 0 || created->count > max_partitions) {
            throw storage::StorageError("invalid partition count in log");
        }
        if (!topics_.try_emplace(topic, created->count).second) {
            throw storage::StorageError("duplicate topic creation in log");
        }
        return;
    }
    const auto it = topics_.find(topic);
    if (it == topics_.end()) {
        throw storage::StorageError("record before topic creation in log");
    }
    const auto* append = std::get_if<storage::Appended>(&entry);
    const auto id = append ? append->partition : std::get<storage::GroupCommit>(entry).partition;
    if (id >= it->second.size()) {
        throw storage::StorageError("invalid partition in log");
    }
    auto& state = it->second[id];
    if (append) {
        state.records.emplace_back(append->location);
        return;
    }
    const auto& progress = std::get<storage::GroupCommit>(entry);
    auto& group = state.groups[progress.group];
    const bool forward = progress.copied ? progress.next > group.next : progress.next == group.next + 1;
    if (!forward || progress.next > state.records.size()) {
        throw storage::StorageError("invalid group progress in log");
    }
    group.next = progress.next;
    group.last_committed = progress.receipt;
}

bool Broker::create_topic(const std::string& topic, std::uint16_t count) {
    if (topic.empty()) {
        throw std::invalid_argument("topic name must be nonempty");
    }
    if (count == 0 || count > max_partitions) {
        throw std::invalid_argument("invalid partition count");
    }
    const std::lock_guard lock(mutex_);
    const auto [it, created] = topics_.try_emplace(topic, count);
    if (it->second.size() != count) {
        throw PartitionCountMismatch{};
    }
    if (created && disk_) {
        try {
            disk_->write_topic(topic, count);
        } catch (...) {
            topics_.erase(it);
            throw;
        }
    }
    return created;
}

std::uint16_t Broker::partition_count(const std::string& topic) const {
    const std::lock_guard lock(mutex_);
    return static_cast<std::uint16_t>(topics_.at(topic).size());
}

Offset Broker::append(const std::string& topic, std::string payload, PartitionId partition) {
    // Choosing the offset and inserting its record form one operation.
    const std::lock_guard lock(mutex_);
    auto& log = partition_at(topics_.at(topic), partition).records;
    const Offset offset = log.size();
    if (disk_) {
        // Allocate the index slot before writing. The lock hides it until sync succeeds.
        log.emplace_back();
        try {
            log.back() = disk_->write_append(topic, partition, payload);
        } catch (...) {
            log.pop_back();
            throw;
        }
    } else {
        log.emplace_back(std::move(payload));
    }
    return offset;
}

std::optional<std::string> Broker::read(const std::string& topic, Offset offset,
                                        PartitionId partition) const {
    const std::lock_guard lock(mutex_);
    const auto& log = partition_at(topics_.at(topic), partition).records;
    if (offset == log.size()) {
        return std::nullopt;
    }
    if (offset > log.size()) {
        throw InvalidOffset{};
    }
    return load_record(log[static_cast<std::size_t>(offset)]);
}

std::string Broker::load_record(const Record& record) const {
    if (disk_) {
        return disk_->read(std::get<storage::Location>(record));
    }
    return std::get<std::string>(record);
}

} // namespace fluxmq
