#pragma once

#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>

namespace fluxmq::net {

// Each promotion starts a new term. A higher term always overrides a lower one.
using Term = std::uint64_t;

enum class Role : char {
    behind = 0, // Follower that may lack records its leader has.
    ready = 1,  // Follower that holds everything its last known leader had.
    leader = 2,
};

struct ReplicaState {
    Term term = 0; // Zero until a new follower first hears from a leader.
    Role role = Role::behind;
    bool operator==(const ReplicaState&) const = default;
};

// One small file beside the segments. The Broker's directory lock must be held.
// A missing file means the directory has never been part of a replicated pair.
bool has_replica_state(const std::filesystem::path& directory);
std::optional<ReplicaState> load_replica_state(const std::filesystem::path& directory,
                                               const std::string& topic);
// Replaces the file atomically. After a crash either the old or new state remains.
void save_replica_state(const std::filesystem::path& directory, const std::string& topic,
                        ReplicaState state);

} // namespace fluxmq::net
