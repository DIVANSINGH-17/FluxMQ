#include "net/replication.hpp"

#include "bytes.hpp"
#include "crc32.hpp"
#include "net/log.hpp"
#include "topic_prefix.hpp"

#include <chrono>
#include <limits>
#include <utility>

namespace fluxmq::net {
namespace {

constexpr int peer_timeout_seconds = 2;
// Well below the client's 10-second reply timeout. It also bounds how long a
// healthy catch-up step makes producers wait for the replication mutex.
constexpr auto sync_step = std::chrono::milliseconds(500);

void append_position(std::string& bytes, ReplicaPosition position) {
    append_integer(bytes, position.next, 8);
    append_integer(bytes, position.checksum, 4);
}

ReplicaPosition read_position(std::string_view bytes) {
    return {read_integer(bytes.substr(0, 8)),
            static_cast<std::uint32_t>(read_integer(bytes.substr(8, 4)))};
}

[[noreturn]] void conflict() {
    throw ReplicationError(Status::replica_conflict, "replica histories disagree");
}

std::string stale_term(Term newest) {
    std::string response(1, static_cast<char>(Status::stale_leader));
    append_integer(response, newest, 8);
    return response;
}

} // namespace

Replication::Replication(Broker& broker, ReplicationConfig config, std::filesystem::path directory,
                         std::uint16_t own_port)
    : broker_(broker), topic_(std::move(config.topic)), directory_(std::move(directory)),
      own_port_(own_port), follower_port_(config.follower_port.value_or(0)) {
    if (topic().empty() || topic().size() > std::numeric_limits<std::uint16_t>::max()) {
        throw std::invalid_argument("replicated topic must contain 1 to 65535 bytes");
    }
    const bool lead = config.follower_port.has_value();
    const auto saved = load_replica_state(directory_, topic());
    auto state = saved.value_or(lead ? ReplicaState{1, Role::leader} : ReplicaState{});
    if (lead && state.role != Role::leader) {
        // A startup flag must not undo a promotion that happened elsewhere.
        throw std::runtime_error("this directory is a follower in term " + std::to_string(state.term) +
                                 ", start it with --follower and use promote to change the leader");
    }
    if (!lead && state.role == Role::leader) {
        // It still holds every record it confirmed, so it can be promoted again.
        state.role = Role::ready;
    }
    // Also rejects an existing topic with more than one partition.
    (void)broker_.create_topic(topic(), 1);
    while (const auto record = broker_.read(topic(), current().next)) {
        advance(*record);
    }
    if (saved != state) {
        save_replica_state(directory_, topic(), state);
    }
    term_ = state.term;
    role_ = state.role;
}

void Replication::require_leader() const {
    if (!leading()) {
        throw ReplicationError(Status::wrong_role, "this broker is not the leader");
    }
}

void Replication::change_state(ReplicaState next) {
    if (next == ReplicaState{term_, role_}) {
        return;
    }
    save_replica_state(directory_, topic(), next);
    if (next.term != term_) {
        log_line("Term " + std::to_string(next.term),
                 next.role == Role::leader ? "this broker is now the leader"
                                           : "this broker is now a follower");
    }
    if (next.term != term_) {
        peer_.reset(); // It may lead to a different broker, or not be needed again.
    }
    term_ = next.term;
    role_ = next.role;
}

// A follower is ready when the leader's whole history is part of its own. A
// leader that lost its disk therefore cannot disqualify the only full copy.
Role Replication::role_after_probe(ReplicaPosition leader) const {
    const bool complete = leader.next <= current().next && leader == position_at(leader.next);
    return complete ? Role::ready : Role::behind;
}

ReplicaPosition Replication::position_at(Offset next) const {
    return {next, prefix_checksums_[static_cast<std::size_t>(next)]};
}

bool Replication::is_behind(ReplicaPosition remote) const {
    return remote.next < current().next && remote == position_at(remote.next);
}

void Replication::advance(std::string_view payload) {
    // Lengths distinguish ["A", "BC"] from ["AB", "C"]. Group commits and
    // physical segment boundaries are deliberately absent from this history.
    std::string length;
    append_integer(length, payload.size(), 4);
    prefix_checksums_.push_back(crc32(payload, crc32(length, prefix_checksums_.back())));
}

void Replication::store(std::string_view payload) {
    const auto expected = current().next;
    // Allocate the history entry before writing, so a stored record always has one.
    advance(payload);
    try {
        if (broker_.append(topic(), std::string(payload)) != expected) {
            throw std::logic_error("unexpected writer to replicated partition");
        }
    } catch (...) {
        prefix_checksums_.pop_back();
        throw;
    }
}

// The follower compares and appends under the same lock. A repeated copy of
// its last record must match both the preceding history and the actual bytes.
std::string Replication::handle_peer(char code, std::string_view data) {
    const std::lock_guard lock(mutex_);
    if (data.size() < peer_header_size || (code == probe && data.size() != peer_header_size)) {
        throw std::invalid_argument("invalid replication frame");
    }
    const Term term = read_integer(data.substr(0, 8));
    const auto expected = read_position(data.substr(8));
    data.remove_prefix(peer_header_size);
    // This check is the fence. An old leader needs this broker's confirmation
    // for every append, so refusing its term stops it from accepting records.
    if (term < term_) {
        return stale_term(term_);
    }
    if (term == term_ && leading()) {
        throw ReplicationError(Status::wrong_role, "two brokers lead the same term, promote one again");
    }
    if (code == probe) {
        change_state({term, role_after_probe(expected)});
    } else if (code == copy_group) {
        if (data.size() < sizeof(Receipt)) {
            throw std::invalid_argument("invalid replication frame");
        }
        // The matching history proves that the group processed these same records.
        if (term != term_ || expected.next > current().next || expected != position_at(expected.next)) {
            conflict();
        }
        broker_.advance_group(topic(), {std::string(data.substr(sizeof(Receipt))), expected.next,
                                        read_integer(data.substr(0, sizeof(Receipt)))});
    } else {
        if (term > term_) {
            change_state({term, Role::behind});
        }
        const auto next = current().next;
        if (expected == current()) {
            store(data);
        } else if (next == 0 || expected != position_at(next - 1) ||
                   broker_.read(topic(), expected.next) != data) {
            conflict();
        }
    }
    std::string response(1, static_cast<char>(Status::ok));
    append_position(response, current());
    return response;
}

Term Replication::promote(std::uint16_t follower_port) {
    if (follower_port == 0 || follower_port == own_port_) {
        throw std::invalid_argument("promotion requires another broker's port");
    }
    const std::lock_guard lock(mutex_);
    // A leader may also be promoted. That points it at another follower, or
    // settles a tie after two brokers were promoted from the same term.
    if (role_ == Role::behind) {
        throw ReplicationError(Status::replica_behind, "this follower may lack confirmed records");
    }
    change_state({term_ + 1, Role::leader});
    follower_port_ = follower_port;
    return term_;
}

RoleReport Replication::report() {
    const std::lock_guard lock(mutex_);
    return {{term_, role_}, current().next, leading() ? follower_port_ : std::uint16_t{0}};
}

// The follower closes a connection after ten idle seconds or a restart, and the
// leader only notices on its next request. A retry on a fresh connection covers that.
std::string Replication::exchange_with_peer(std::string_view body, bool retry) {
    try {
        if (peer_ && retry) {
            try {
                return peer_->exchange(body, 1 + position_size);
            } catch (const std::runtime_error&) {
                peer_.reset();
            }
        }
        if (!peer_) {
            peer_.emplace(follower_port_, peer_timeout_seconds);
        }
        return peer_->exchange(body, 1 + position_size);
    } catch (const std::runtime_error& error) {
        peer_.reset();
        throw ReplicationError(Status::replica_unavailable, error.what());
    }
}

std::string Replication::peer_request(char code, ReplicaPosition position) const {
    auto body = encode_topic_prefix(code, topic(), 0);
    append_integer(body, term_, 8);
    append_position(body, position);
    return body;
}

ReplicaPosition Replication::probe_peer() {
    return request_peer(peer_request(probe, current()), true);
}

ReplicaPosition Replication::copy_to_peer(ReplicaPosition before, std::string_view payload) {
    auto body = peer_request(copy_record, before);
    body.append(payload);
    // A probe has just used this connection. If it fails now, report it and let
    // the next probe find out whether the record arrived.
    return request_peer(body, false);
}

void Replication::copy_group_to_peer(const GroupPosition& position) {
    auto body = peer_request(copy_group, position_at(position.next));
    append_integer(body, position.receipt, sizeof(Receipt));
    body.append(position.group);
    (void)request_peer(body, true); // Repeating a position has no effect.
}

ReplicaPosition Replication::request_peer(std::string_view body, bool retry) {
    const auto response = exchange_with_peer(body, retry);
    if (response.size() == 1 && response.front() == static_cast<char>(Status::replica_conflict)) {
        conflict();
    }
    if (response.size() == 1 + sizeof(Term) && response.front() == static_cast<char>(Status::stale_leader)) {
        const Term newest = read_integer(std::string_view(response).substr(1));
        if (newest > term_) {
            change_state({newest, Role::behind});
            throw ReplicationError(Status::stale_leader, "a newer leader exists");
        }
    }
    if (response.size() == 1 && response.front() == static_cast<char>(Status::wrong_role)) {
        throw ReplicationError(Status::replica_unavailable, "the peer is not a follower in this term");
    }
    if (response.size() != 1 + position_size || response.front() != static_cast<char>(Status::ok)) {
        throw ReplicationError(Status::replica_unavailable, "invalid or unsuccessful follower reply");
    }
    return read_position(std::string_view(response).substr(1));
}

Offset Replication::append(std::string_view payload) {
    const std::lock_guard lock(mutex_);
    require_leader();
    // This check is the write gate. Accept a new order only when the follower
    // already holds every earlier one. Catch-up opens the gate by finishing.
    const auto before = current();
    const auto remote = probe_peer();
    if (remote != before) {
        if (is_behind(remote)) {
            throw ReplicationError(Status::replica_behind, "follower is missing earlier records");
        }
        conflict();
    }
    store(payload);
    try {
        if (copy_to_peer(before, payload) != current()) {
            conflict();
        }
    } catch (const ReplicationError& error) {
        // A promotion slipped in after the probe. The new leader refused this
        // record for certain, so only this broker's log contains it.
        if (error.status == Status::stale_leader) {
            throw;
        }
        // The leader already synced this offset. A missing reply cannot tell
        // us whether the follower wrote it. Never roll back or reuse it.
        throw ReplicationError(Status::replication_uncertain, error.what());
    }
    return before.next;
}

Offset Replication::commit(const std::string& group, Offset processed, Receipt receipt) {
    const std::lock_guard lock(mutex_);
    require_leader();
    const auto next = broker_.commit(topic(), group, processed, receipt);
    try {
        copy_group_to_peer({group, next, receipt});
    } catch (const ReplicationError& error) {
        if (error.status == Status::stale_leader) {
            throw; // The new leader does not know about this commit.
        }
        log_line("Group position not copied", error.what());
    }
    return next;
}

SyncProgress Replication::sync(std::string resume_group) {
    const std::lock_guard lock(mutex_);
    require_leader();
    const auto deadline = std::chrono::steady_clock::now() + sync_step;
    // Always start from the follower's own answer. No catch-up state is saved,
    // so an interrupted run and a fresh one follow the same path.
    auto remote = probe_peer();
    if (remote != current() && !is_behind(remote)) {
        conflict();
    }
    const bool level = remote == current();
    while (remote != current()) {
        const auto record = broker_.read(topic(), remote.next);
        const auto expected = position_at(remote.next + 1);
        if (!record || copy_to_peer(remote, *record) != expected) {
            conflict();
        }
        remote = expected;
        // Check after copying so that every successful step makes progress.
        if (remote != current() && std::chrono::steady_clock::now() >= deadline) {
            return {remote.next, current().next};
        }
    }
    // Tell the follower that it is level, which makes it eligible for promotion.
    if (!level && probe_peer() != current()) {
        conflict();
    }
    // The follower ignores positions it already has, so starting over is harmless.
    while (const auto position = broker_.next_group(topic(), resume_group)) {
        copy_group_to_peer(*position);
        resume_group = position->group;
        if (std::chrono::steady_clock::now() >= deadline) {
            return {remote.next, remote.next, std::move(resume_group)};
        }
    }
    return {remote.next, remote.next};
}

} // namespace fluxmq::net
