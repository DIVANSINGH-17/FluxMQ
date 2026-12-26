#include "net/replica_state.hpp"

#include "bytes.hpp"
#include "crc32.hpp"
#include "storage/segmented_log.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <fstream>
#include <iterator>
#include <system_error>

namespace fluxmq::net {
namespace {

using storage::StorageError;

constexpr std::string_view magic = "FMR1";
constexpr std::size_t fixed_size = 4 + 8 + 1 + 4; // Magic, term, role, CRC.

std::filesystem::path state_path(const std::filesystem::path& directory) {
    return directory / "replica.state";
}

[[noreturn]] void io_error(const std::string& action) {
    const int error = errno;
    throw StorageError(action + ": " + std::generic_category().message(error));
}

class File {
public:
    File(const std::filesystem::path& path, int flags)
        : fd_(::open(path.c_str(), flags | O_CLOEXEC, 0600)) {
        if (fd_ == -1) {
            io_error("open " + path.filename().string());
        }
    }
    ~File() { ::close(fd_); }
    File(const File&) = delete;
    File& operator=(const File&) = delete;

    void write(std::string_view bytes) {
        while (!bytes.empty()) {
            const auto count = ::write(fd_, bytes.data(), bytes.size());
            if (count == -1 && errno == EINTR) {
                continue;
            }
            if (count <= 0) {
                io_error("write replica state");
            }
            bytes.remove_prefix(static_cast<std::size_t>(count));
        }
    }

    void sync() {
        while (::fsync(fd_) == -1) {
            if (errno != EINTR) {
                io_error("sync replica state");
            }
        }
    }

private:
    int fd_;
};

} // namespace

bool has_replica_state(const std::filesystem::path& directory) {
    return std::filesystem::exists(state_path(directory));
}

std::optional<ReplicaState> load_replica_state(const std::filesystem::path& directory,
                                               const std::string& topic) {
    if (!has_replica_state(directory)) {
        return std::nullopt;
    }
    std::ifstream file(state_path(directory), std::ios::binary);
    const std::string bytes{std::istreambuf_iterator<char>(file), {}};
    const std::string_view view(bytes);
    // Never guess a term. A lower one could let this broker accept an old leader.
    if (!file || view.size() < fixed_size || !view.starts_with(magic) ||
        crc32(view.substr(0, view.size() - 4)) != read_integer(view.substr(view.size() - 4)) ||
        view[12] < static_cast<char>(Role::behind) || view[12] > static_cast<char>(Role::leader)) {
        throw StorageError("replica.state is unreadable or damaged");
    }
    if (view.substr(13, view.size() - fixed_size) != topic) {
        throw StorageError("replica.state belongs to a different topic");
    }
    return ReplicaState{read_integer(view.substr(4, 8)), static_cast<Role>(view[12])};
}

void save_replica_state(const std::filesystem::path& directory, const std::string& topic,
                        ReplicaState state) {
    std::string bytes(magic);
    append_integer(bytes, state.term, 8);
    bytes.push_back(static_cast<char>(state.role));
    bytes.append(topic);
    append_integer(bytes, crc32(bytes), 4);

    // Sync the contents before the rename, and the directory after it, so the
    // name never refers to a file whose bytes are still missing.
    const auto path = state_path(directory);
    auto temporary = path;
    temporary += ".tmp";
    {
        File file(temporary, O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW);
        file.write(bytes);
        file.sync();
    }
    if (std::rename(temporary.c_str(), path.c_str()) == -1) {
        io_error("replace replica state");
    }
    File(directory, O_RDONLY | O_DIRECTORY).sync();
}

} // namespace fluxmq::net
