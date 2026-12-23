#pragma once

#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>

namespace fluxmq::storage {

class StorageError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// One entry in a partition's offset index. Only the record body lives at this position.
struct Location {
    std::uint64_t segment;
    std::uint32_t position;
    std::uint32_t length;
    std::uint32_t checksum;
};

struct TopicCreated {
    std::uint16_t count;
};

struct Appended {
    std::uint16_t partition;
    Location location;
};

struct GroupCommit {
    std::uint16_t partition;
    std::string group;
    std::uint64_t next;
    std::uint64_t receipt;
    bool copied = false; // From a leader. It may move forward by more than one.
};

using Entry = std::variant<TopicCreated, Appended, GroupCommit>;

class Segment;

// One writer per directory. The owning Broker serializes access.
class SegmentedLog {
public:
    using Replay = std::function<void(const std::string&, const Entry&)>;

    explicit SegmentedLog(const std::filesystem::path& directory);
    ~SegmentedLog();
    SegmentedLog(const SegmentedLog&) = delete;
    SegmentedLog& operator=(const SegmentedLog&) = delete;

    void recover(const Replay& replay);
    void write_topic(const std::string& topic, std::uint16_t count);
    Location write_append(const std::string& topic, std::uint16_t partition, std::string_view payload);
    void write_commit(const std::string& topic, const GroupCommit& commit);
    std::string read(Location location) const;

private:
    Location write_record(char kind, const std::string& topic, std::uint16_t selector,
                          std::string_view data);
    std::filesystem::path directory_;
    int directory_fd_;
    std::uint64_t base_ = 0;
    std::uint32_t size_ = 0;
    bool writable_ = false;
    // The segment of the latest read stays open, since consumers read in order.
    // Writes reopen their file each time to notice if it was moved or replaced.
    mutable std::unique_ptr<Segment> reading_;
    mutable std::uint64_t reading_base_ = 0;
};

} // namespace fluxmq::storage
