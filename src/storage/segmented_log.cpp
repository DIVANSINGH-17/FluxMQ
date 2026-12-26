#include "storage/segmented_log.hpp"
#include "bytes.hpp"
#include "crc32.hpp"
#include "topic_prefix.hpp"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <limits>
#include <system_error>
#include <vector>

namespace fluxmq::storage {
namespace {

constexpr std::string_view magic = "FMQ1";
constexpr std::uint32_t header_size = 16;
constexpr std::uint32_t max_body = 1024 * 1024;
constexpr std::uint32_t segment_limit = 2 * 1024 * 1024;
constexpr char create = 1;
constexpr char append = 2;
constexpr char commit = 3;
constexpr char copied_commit = 4;

[[noreturn]] void io_error(const std::string& action) {
    const int error = errno;
    throw StorageError(action + ": " + std::generic_category().message(error));
}

std::string segment_name(std::uint64_t base) {
    const auto digits = std::to_string(base);
    return std::string(20 - digits.size(), '0') + digits + ".fmq";
}

void sync_file(int fd) {
    while (::fsync(fd) == -1) {
        if (errno != EINTR) {
            io_error("fsync");
        }
    }
}

} // namespace

class Segment {
public:
    Segment(int directory, const std::string& name, int flags)
        : fd_(::openat(directory, name.c_str(), flags | O_CLOEXEC | O_NOFOLLOW, 0600)) {
        if (fd_ == -1) {
            io_error("open " + name);
        }
    }
    ~Segment() { ::close(fd_); }
    Segment(const Segment&) = delete;
    Segment& operator=(const Segment&) = delete;

    std::uint32_t size() const {
        struct stat info{};
        if (::fstat(fd_, &info) == -1) {
            io_error("stat segment");
        }
        if (!S_ISREG(info.st_mode) || info.st_size < 0 || info.st_size > segment_limit) {
            throw StorageError("invalid segment type or size");
        }
        return static_cast<std::uint32_t>(info.st_size);
    }

    std::string read(std::uint32_t position, std::uint32_t length) const {
        std::string bytes(length, '\0');
        std::size_t done = 0;
        while (done < length) {
            const auto count = ::pread(fd_, bytes.data() + done, length - done, position + done);
            if (count == -1 && errno == EINTR) {
                continue;
            }
            if (count == -1) {
                io_error("read segment");
            }
            if (count == 0) {
                throw StorageError("unexpected end of segment");
            }
            done += static_cast<std::size_t>(count);
        }
        return bytes;
    }

    void append_and_sync(std::string_view bytes) {
        while (!bytes.empty()) {
            const auto count = ::write(fd_, bytes.data(), bytes.size());
            if (count == -1 && errno == EINTR) {
                continue;
            }
            if (count == -1) {
                io_error("write segment");
            }
            if (count == 0) {
                throw StorageError("segment write made no progress");
            }
            bytes.remove_prefix(static_cast<std::size_t>(count));
        }
        sync_file(fd_);
    }

    void truncate_tail(std::uint32_t end) {
        if (::ftruncate(fd_, end) == -1) {
            io_error("truncate incomplete record");
        }
        sync_file(fd_);
    }

private:
    int fd_;
};

namespace {

std::string read_body(const Segment& file, Location location) {
    auto body = file.read(location.position, location.length);
    if (crc32(body) != location.checksum) {
        throw StorageError("record checksum mismatch in " + segment_name(location.segment)
                           + " at byte " + std::to_string(location.position));
    }
    return body;
}

void replay_body(std::string_view data, Location location, const SegmentedLog::Replay& replay) {
    const auto prefix = take_topic_prefix(data);
    if (!prefix) {
        throw StorageError("invalid topic prefix in log");
    }
    const std::string topic(prefix->topic);
    if (prefix->code == create && data.empty()) {
        replay(topic, TopicCreated{prefix->selector.value_or(1)});
    } else if (prefix->code == append) {
        replay(topic, Appended{prefix->selector.value_or(0), location});
    } else if ((prefix->code == commit || prefix->code == copied_commit) && data.size() >= 18) {
        const auto group_size = read_integer(data.substr(0, 2));
        if (group_size == 0 || data.size() != 2 + group_size + 16) {
            throw StorageError("invalid group commit in log");
        }
        replay(topic, GroupCommit{prefix->selector.value_or(0), std::string(data.substr(2, group_size)),
                                  read_integer(data.substr(2 + group_size, 8)),
                                  read_integer(data.substr(2 + group_size + 8, 8)),
                                  prefix->code == copied_commit});
    } else {
        throw StorageError("invalid operation in log");
    }
}

std::uint32_t scan_segment(Segment& file, std::uint64_t base, bool newest,
                           const SegmentedLog::Replay& replay) {
    const auto end = file.size();
    std::uint32_t position = 0;
    while (position < end) {
        const auto remaining = end - position;
        const auto header = file.read(position, std::min(remaining, header_size));
        if (!header.starts_with(magic.substr(0, header.size()))) {
            throw StorageError("invalid record magic in " + segment_name(base));
        }
        if (remaining < header_size) {
            break;
        }
        const std::string_view fields(header);
        if (crc32(fields.substr(0, 12)) != read_integer(fields.substr(12, 4))) {
            throw StorageError("header checksum mismatch in " + segment_name(base));
        }
        const auto length = static_cast<std::uint32_t>(read_integer(fields.substr(4, 4)));
        const auto checksum = static_cast<std::uint32_t>(read_integer(fields.substr(8, 4)));
        if (length < 4 || length > max_body || position + header_size + length > segment_limit) {
            throw StorageError("invalid record length in " + segment_name(base));
        }
        if (length > remaining - header_size) {
            break;
        }
        const Location location{base, position + header_size, length, checksum};
        replay_body(read_body(file, location), location, replay);
        position = location.position + location.length;
    }
    if (!newest && (position != end || end == 0)) {
        throw StorageError("incomplete older segment " + segment_name(base));
    }
    if (position != end) {
        file.truncate_tail(position);
    }
    return position;
}

} // namespace

SegmentedLog::SegmentedLog(const std::filesystem::path& directory) : directory_(directory) {
    std::filesystem::create_directories(directory_);
    directory_fd_ = ::open(directory_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (directory_fd_ == -1) {
        io_error("open data directory");
    }
}

SegmentedLog::~SegmentedLog() {
    ::close(directory_fd_);
}

void SegmentedLog::recover(const Replay& replay) {
    if (::flock(directory_fd_, LOCK_EX | LOCK_NB) == -1) {
        io_error("lock data directory");
    }
    std::vector<std::string> names;
    for (const auto& entry : std::filesystem::directory_iterator(directory_)) {
        if (entry.path().extension() == ".fmq") {
            if (!std::filesystem::is_regular_file(entry.symlink_status())) {
                throw StorageError("expected a regular segment file");
            }
            names.push_back(entry.path().filename().string());
        }
    }
    std::sort(names.begin(), names.end());
    for (const auto& name : names) {
        base_ += size_;
        if (name != segment_name(base_)) {
            throw StorageError("missing or misplaced segment, expected " + segment_name(base_));
        }
        const bool newest = name == names.back();
        Segment file(directory_fd_, name, newest ? O_RDWR : O_RDONLY);
        size_ = scan_segment(file, base_, newest, replay);
    }
    writable_ = true;
}

void SegmentedLog::write_topic(const std::string& topic, std::uint16_t count) {
    write_record(create, topic, count, {});
}

Location SegmentedLog::write_append(const std::string& topic, std::uint16_t partition,
                                    std::string_view payload) {
    return write_record(append, topic, partition, payload);
}

void SegmentedLog::write_commit(const std::string& topic, const GroupCommit& progress) {
    if (progress.group.empty() || progress.group.size() > std::numeric_limits<std::uint16_t>::max()) {
        throw StorageError("invalid group size");
    }
    std::string data;
    append_integer(data, progress.group.size(), 2);
    data.append(progress.group);
    append_integer(data, progress.next, 8);
    append_integer(data, progress.receipt, 8);
    write_record(progress.copied ? copied_commit : commit, topic, progress.partition, data);
}

Location SegmentedLog::write_record(char kind, const std::string& topic, std::uint16_t selector,
                                    std::string_view data) {
    if (!writable_) {
        throw StorageError("storage needs recovery before further writes");
    }
    if (topic.empty() || topic.size() > std::numeric_limits<std::uint16_t>::max()) {
        throw StorageError("invalid topic size");
    }
    auto body = encode_topic_prefix(kind, topic, selector, kind == create ? 1 : 0);
    if (data.size() > max_body - body.size()) {
        throw StorageError("invalid record size");
    }
    body.append(data);
    const auto checksum = crc32(body);
    std::string record(magic);
    append_integer(record, body.size(), 4);
    append_integer(record, checksum, 4);
    append_integer(record, crc32(record), 4);
    record.append(body);

    // A failed write or sync may leave an uncertain tail. Only recovery can
    // decide where the next record belongs, so block further writes on error.
    writable_ = false;
    if (size_ + record.size() > segment_limit) {
        base_ += size_;
        size_ = 0;
    }
    const bool first = size_ == 0;
    Segment file(directory_fd_, segment_name(base_), O_WRONLY | O_APPEND | (first ? O_CREAT : 0));
    if (file.size() != size_) {
        throw StorageError("segment size changed unexpectedly");
    }
    file.append_and_sync(record);
    if (first) {
        sync_file(directory_fd_);
    }
    const Location location{base_, size_ + header_size, static_cast<std::uint32_t>(body.size()), checksum};
    size_ += static_cast<std::uint32_t>(record.size());
    writable_ = true;
    return location;
}

std::string SegmentedLog::read(Location location) const {
    if (!reading_ || reading_base_ != location.segment) {
        reading_ = std::make_unique<Segment>(directory_fd_, segment_name(location.segment), O_RDONLY);
        reading_base_ = location.segment;
    }
    const auto body = read_body(*reading_, location);
    std::string_view payload(body);
    const auto prefix = take_topic_prefix(payload);
    if (!prefix || prefix->code != append) {
        throw StorageError("invalid append record in log");
    }
    return std::string(payload);
}

} // namespace fluxmq::storage
