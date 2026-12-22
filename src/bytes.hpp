#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace fluxmq {

// Both disk records and TCP frames use the most significant byte first.
inline void append_integer(std::string& output, std::uint64_t value, std::size_t width) {
    for (std::size_t i = width; i > 0; --i) {
        output.push_back(static_cast<char>((value >> (8 * (i - 1))) & 0xff));
    }
}

inline std::uint64_t read_integer(std::string_view bytes) {
    std::uint64_t value = 0;
    for (unsigned char byte : bytes) {
        value = (value << 8) | byte;
    }
    return value;
}

} // namespace fluxmq
