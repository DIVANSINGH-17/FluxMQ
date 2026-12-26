#pragma once

#include "net/connection.hpp"
#include "net/replication.hpp"

#include <cstdint>
#include <filesystem>
#include <optional>

namespace fluxmq::net {

// Bind to IPv4 loopback. Port zero lets the OS choose a free port.
void serve(std::uint16_t port, std::optional<std::filesystem::path> data_dir = std::nullopt,
           std::optional<ReplicationConfig> config = std::nullopt);
Response send_request(std::uint16_t port, const Request& request);

} // namespace fluxmq::net
