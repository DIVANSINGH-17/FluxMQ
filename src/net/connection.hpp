#pragma once

#include "net/socket.hpp"

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace fluxmq::net {

// A blocking client connection. Exchanges on it run in order, one at a time.
// Any failure leaves the stream position unknown, so discard the connection.
class Connection {
public:
    Connection(std::uint16_t port, int timeout_seconds);
    std::string exchange(std::string_view body, std::size_t response_limit);

private:
    Socket socket_;
};

} // namespace fluxmq::net
