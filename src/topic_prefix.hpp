#pragma once

#include "bytes.hpp"

#include <optional>

namespace fluxmq {

// TCP requests and FMQ1 bodies share this prefix. The selector is a partition
// count for creation and a partition ID for operations on a log.
inline constexpr char selector_flag = 0x40;

struct TopicPrefix {
    char code;
    std::string_view topic;
    std::optional<std::uint16_t> selector;
};

// Callers validate topic length before encoding. Keep the original layout
// for operations using the default count (1) or partition (0).
inline std::string encode_topic_prefix(char code, std::string_view topic,
                                       std::uint16_t selector, std::uint16_t default_value = 0) {
    const bool explicit_selector = selector != default_value;
    std::string body(1, explicit_selector ? static_cast<char>(code | selector_flag) : code);
    append_integer(body, topic.size(), 2);
    body.append(topic);
    if (explicit_selector) {
        append_integer(body, selector, 2);
    }
    return body;
}

// Both the returned topic and the remaining data borrow the caller's buffer.
inline std::optional<TopicPrefix> take_topic_prefix(std::string_view& body) {
    if (body.size() < 3) {
        return std::nullopt;
    }
    const auto size = read_integer(body.substr(1, 2));
    if (size == 0 || size > body.size() - 3) {
        return std::nullopt;
    }
    const bool explicit_selector = (body[0] & selector_flag) != 0;
    TopicPrefix prefix{static_cast<char>(body[0] & ~selector_flag), body.substr(3, size), {}};
    body.remove_prefix(3 + size);
    if (explicit_selector) {
        if (body.size() < 2) {
            return std::nullopt;
        }
        prefix.selector = static_cast<std::uint16_t>(read_integer(body.substr(0, 2)));
        body.remove_prefix(2);
    }
    return prefix;
}

} // namespace fluxmq
