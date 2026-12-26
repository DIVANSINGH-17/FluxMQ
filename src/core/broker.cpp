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

void validate_group(const std::string& group) {
    if (group.empty() || group.size() > std::numeric_limits<std::uint16_t>::max()) {
        throw std::invalid_argument("group must contain 1 to 65535 bytes");
    }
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

std::optional<Delivery> Broker::poll(const std::string& topic, const std::string& group,
                                     PartitionId partition) {
    validate_group(group);
    const std::lock_guard lock(mutex_);
    auto& state = partition_at(topics_.at(topic), partition);
    if (state.records.empty()) {
        return std::nullopt;
    }
    auto& progress = state.groups[group];
    if (progress.next == state.records.size()) {
        return std::nullopt;
    }
    if (progress.active && now_() < progress.active->expires) {
        throw GroupBusy{};
    }
    auto payload = load_record(state.records[progress.next]);
    const Receipt receipt = ++sequence_;
    progress.active = Lease{receipt, now_() + lease_duration};
    return Delivery{progress.next, receipt, std::move(payload)};
}

Offset Broker::commit(const std::string& topic, const std::string& group,
                      Offset processed, Receipt receipt, PartitionId partition) {
    validate_group(group);
    const std::lock_guard lock(mutex_);
    auto& groups = partition_at(topics_.at(topic), partition).groups;
    const auto it = groups.find(group);
    if (it == groups.end()) {
        throw InvalidReceipt{};
    }
    auto& progress = it->second;
    // The client may have lost the previous reply. Preserve any newer lease.
    if (progress.next > 0 && processed == progress.next - 1 && receipt == progress.last_committed) {
        return progress.next;
    }
    if (processed != progress.next || !progress.active || progress.active->receipt != receipt
        || now_() >= progress.active->expires) {
        throw InvalidReceipt{};
    }
    const Offset next = processed + 1;
    if (disk_) {
        disk_->write_commit(topic, {partition, group, next, receipt});
    }
    progress.next = next;
    progress.last_committed = receipt;
    progress.active.reset();
    return next;
}

Offset Broker::position(const std::string& topic, const std::string& group, PartitionId partition) const {
    validate_group(group);
    const std::lock_guard lock(mutex_);
    const auto& groups = partition_at(topics_.at(topic), partition).groups;
    const auto it = groups.find(group);
    return it == groups.end() ? 0 : it->second.next;
}

std::optional<GroupPosition> Broker::next_group(const std::string& topic, const std::string& after) const {
    const std::lock_guard lock(mutex_);
    const auto& groups = partition_at(topics_.at(topic), 0).groups;
    for (auto it = groups.upper_bound(after); it != groups.end(); ++it) {
        if (it->second.next > 0) {
            return GroupPosition{it->first, it->second.next, it->second.last_committed};
        }
    }
    return std::nullopt;
}

void Broker::advance_group(const std::string& topic, const GroupPosition& position) {
    validate_group(position.group);
    const std::lock_guard lock(mutex_);
    auto& state = partition_at(topics_.at(topic), 0);
    if (position.next > state.records.size()) {
        throw InvalidOffset{};
    }
    auto& progress = state.groups[position.group];
    if (position.next <= progress.next) {
        return;
    }
    if (disk_) {
        disk_->write_commit(topic, {0, position.group, position.next, position.receipt, true});
    }
    progress.next = position.next;
    progress.last_committed = position.receipt;
    progress.active.reset();
}

} // namespace fluxmq
