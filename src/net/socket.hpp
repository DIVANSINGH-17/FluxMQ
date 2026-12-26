#pragma once

#include <unistd.h>

#include <cerrno>
#include <system_error>
#include <utility>

namespace fluxmq::net {

inline void check_call(int result, const char* operation) {
    if (result == -1) {
        throw std::system_error(errno, std::generic_category(), operation);
    }
}

// Sole owner of one socket descriptor. Moving transfers ownership.
class Socket {
public:
    explicit Socket(int descriptor) : fd_(descriptor) {
        check_call(fd_, "open socket");
    }
    ~Socket() {
        if (fd_ != -1) {
            ::close(fd_);
        }
    }

    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    Socket(Socket&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}

    int fd() const { return fd_; }

private:
    int fd_;
};

} // namespace fluxmq::net
