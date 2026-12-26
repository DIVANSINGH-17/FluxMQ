#pragma once

#include <iostream>
#include <mutex>
#include <string_view>

namespace fluxmq::net {

// Workers can fail at the same moment. One lock keeps each line whole and avoids
// relying on how a standard library synchronizes its stream formatting state.
inline void log_line(std::string_view context, std::string_view detail) {
    static std::mutex mutex;
    const std::lock_guard lock(mutex);
    std::cerr << context << ": " << detail << '\n';
}

} // namespace fluxmq::net
