#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace fluxmq {
namespace detail {

// Table 0 advances the CRC by one byte. Table n advances it by n further zero
// bytes, so eight lookups can process eight input bytes at once.
constexpr auto make_crc_tables() {
    std::array<std::array<std::uint32_t, 256>, 8> tables{};
    for (std::uint32_t byte = 0; byte < 256; ++byte) {
        std::uint32_t crc = byte;
        for (int bit = 0; bit < 8; ++bit) {
            crc = (crc >> 1) ^ ((crc & 1u) ? 0xedb88320u : 0u);
        }
        tables[0][byte] = crc;
    }
    for (std::size_t n = 1; n < 8; ++n) {
        for (std::size_t byte = 0; byte < 256; ++byte) {
            const auto previous = tables[n - 1][byte];
            tables[n][byte] = (previous >> 8) ^ tables[0][previous & 0xff];
        }
    }
    return tables;
}

inline constexpr auto crc_tables = make_crc_tables();

} // namespace detail

// IEEE CRC-32. Passing the previous result extends the checksum over more bytes.
constexpr std::uint32_t crc32(std::string_view bytes, std::uint32_t previous = 0) {
    const auto& table = detail::crc_tables;
    const auto at = [&bytes](std::size_t i) { return static_cast<std::uint32_t>(static_cast<unsigned char>(bytes[i])); };
    std::uint32_t crc = ~previous;
    while (bytes.size() >= 8) {
        // Assemble bytes explicitly, so the result does not depend on the CPU's byte order.
        crc ^= at(0) | at(1) << 8 | at(2) << 16 | at(3) << 24;
        crc = table[7][crc & 0xff] ^ table[6][(crc >> 8) & 0xff] ^ table[5][(crc >> 16) & 0xff] ^
              table[4][crc >> 24] ^ table[3][at(4)] ^ table[2][at(5)] ^ table[1][at(6)] ^ table[0][at(7)];
        bytes.remove_prefix(8);
    }
    for (const char byte : bytes) {
        crc = (crc >> 8) ^ table[0][(crc ^ static_cast<unsigned char>(byte)) & 0xff];
    }
    return ~crc;
}

static_assert(crc32("123456789") == 0xcbf43926u); // The standard check value.
static_assert(crc32("6789", crc32("12345")) == crc32("123456789"));

} // namespace fluxmq
