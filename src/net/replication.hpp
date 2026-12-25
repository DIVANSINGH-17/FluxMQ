#pragma once

#include "net/connection.hpp"
#include "net/protocol.hpp"

#include <atomic>
#include <filesystem>
#include <mutex>
#include <optional>
#include <vector>

namespace fluxmq::net {

// The role requested at startup. An outgoing peer port asks to lead. The saved
// state can refuse that, and a promotion or a newer leader can change it later.
struct ReplicationConfig {
    std::string topic;
    std::optional<std::uint16_t> follower_port;
};

struct ReplicaPosition {
    Offset next = 0;
    std::uint32_t checksum = 0;
    bool operator==(const ReplicaPosition&) const = default;
};

// The follower's verified position after one catch-up step, and the leader's own.
// Equal offsets mean both histories match and producers can append again. Then the
// group positions follow. A nonempty name says after which group to continue.
struct SyncProgress {
    Offset follower_next;
    Offset leader_next;
    std::string resume_group{};
};

// What an operator needs to know before choosing a leader.
struct RoleReport {
    ReplicaState state;
    Offset next;
    std::uint16_t follower_port; // Zero on a follower.
};

class ReplicationError : public std::runtime_error {
public:
    ReplicationError(Status status, const std::string& reason)
        : std::runtime_error(reason), status(status) {}
    const Status status;
};

// One instance per replicated server, shared by its workers. The broker outlives it.
class Replication {
public:
    static constexpr char probe = 9;
    static constexpr char copy_record = 10;
    static constexpr char copy_group = 13;
    static constexpr std::size_t position_size = 12; // Next offset and prefix CRC.
    // Every peer request starts with the sender's term and a position. A probe
    // sends the leader's own position. A record copy sends the one before its record.
    // A group copy sends the group's next offset and the history up to it.
    static constexpr std::size_t peer_header_size = 8 + position_size;

    Replication(Broker& broker, ReplicationConfig config, std::filesystem::path directory,
                std::uint16_t own_port);
    // Lock-free so reads and group operations never wait for a peer. The answer can
    // be outdated on return, so append and sync check again under the mutex.
    bool leading() const { return role_ == Role::leader; }
    const std::string& topic() const { return topic_; }

    Offset append(std::string_view payload);
    // Saves progress locally, then tries to copy it. A failed copy is only logged:
    // it can cause a repeated delivery later, never a skipped record.
    Offset commit(const std::string& group, Offset processed, Receipt receipt);
    // Copies missing records, then group positions, for a bounded time. Repeat
    // with the returned group until the offsets agree and no group remains.
    SyncProgress sync(std::string resume_group = {});
    std::string handle_peer(char code, std::string_view data);
    // Starts a new term led by this broker. It does not contact any peer.
    Term promote(std::uint16_t follower_port);
    RoleReport report();

private:
    void require_leader() const;
    // Saves the new state before it takes effect. On failure nothing changes.
    void change_state(ReplicaState next);
    Role role_after_probe(ReplicaPosition leader) const;
    void advance(std::string_view payload);
    void store(std::string_view payload);
    ReplicaPosition current() const { return position_at(prefix_checksums_.size() - 1); }
    ReplicaPosition position_at(Offset next) const;
    // True when the follower holds an exact but shorter copy of this history.
    bool is_behind(ReplicaPosition remote) const;

    ReplicaPosition probe_peer();
    ReplicaPosition copy_to_peer(ReplicaPosition before, std::string_view payload);
    void copy_group_to_peer(const GroupPosition& position);
    std::string peer_request(char code, ReplicaPosition position) const;
    // Steps down if the peer has seen a newer term.
    ReplicaPosition request_peer(std::string_view body, bool retry);
    std::string exchange_with_peer(std::string_view body, bool retry);

    Broker& broker_;
    const std::string topic_;
    const std::filesystem::path directory_;
    const std::uint16_t own_port_;
    // Covers a whole ordered append or one catch-up step, including peer I/O.
    // Never hold the broker's own mutex across a network call. Reads bypass this mutex.
    std::mutex mutex_;
    // The mutex guards everything below. Only role_ is also read without it.
    Term term_ = 0;
    std::atomic<Role> role_ = Role::behind;
    std::uint16_t follower_port_ = 0; // Meaningful only while leading.
    // Kept open between requests. Dropped after any failure or change of state.
    std::optional<Connection> peer_;
    // Element n is the running checksum of the first n records, so any earlier
    // position can be checked without rereading the log. Four bytes per record.
    std::vector<std::uint32_t> prefix_checksums_{0};
};

} // namespace fluxmq::net
