#pragma once

// Field encodings shared by every message body (docs/contracts/wire-protocol.md,
// section 2), and the empty response body.
//
// Every message type follows one shape:
//
//   [[nodiscard]] Status validate() const;   // invalid_argument naming the rule
//   void encode(ByteWriter& out) const;       // precondition: validate() succeeds
//   [[nodiscard]] static Result<T> decode(ByteSpan body);  // protocol_error
//
// Senders validate at their boundary and get invalid_argument; encode() does
// not re-check, beyond the wire-width invariants ByteWriter asserts. decode()
// applies the same validate() to what it read, so a received body that breaks
// any rule is protocol_error. Request types also name their MessageType
// (kType) and response body type (Response).

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <format>
#include <iterator>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <rivet/error.hpp>

#include "base/bytes.hpp"
#include "base/try.hpp"

namespace rivet::protocol {

// Topic and group names. Equal to catalog::kMaxNameLength (delivery.md §14);
// the protocol cannot depend on the catalog, so the server checks they agree.
// Only the length is a wire rule; name syntax is checked by the server.
inline constexpr std::size_t kMaxNameSize = 200;

// Bounds every list of partitions of one topic. Equal to
// catalog::kMaxPartitionsPerTopic, with the same agreement check.
inline constexpr std::size_t kMaxPartitionsPerTopic = 1024;

// The body of a successful response that carries nothing (DeleteTopic,
// Heartbeat, CommitOffsets, LeaveGroup).
struct EmptyResponse {
    [[nodiscard]] Status validate() const { return {}; }
    void encode(ByteWriter& /*out*/) const {}
    [[nodiscard]] static Result<EmptyResponse> decode(ByteSpan body);

    friend bool operator==(const EmptyResponse&, const EmptyResponse&) = default;
};

namespace body {

// ---- Validation: sender-side rules, reported as invalid_argument. ----

[[nodiscard]] Status check_size(std::string_view field, std::size_t size, std::size_t max);
[[nodiscard]] Status check_count(std::string_view field, std::size_t count, std::size_t max);

// Wire enums are contiguous from 1; 0 and values past `last` are invalid.
template <typename Enum>
[[nodiscard]] Status check_enum(std::string_view field, Enum value, Enum last) {
    static_assert(std::is_same_v<std::underlying_type_t<Enum>, std::uint8_t>);
    const auto raw = static_cast<unsigned>(value);
    if (raw < 1 || raw > static_cast<unsigned>(last)) {
        return make_error(ErrorCode::invalid_argument, "{} has invalid value {}", field, raw);
    }
    return {};
}

// Lists that represent sets are sorted by `key`, strictly ascending, so each
// set has exactly one encoding. Strings compare byte-wise.
template <typename Range, typename Key>
[[nodiscard]] Status check_strictly_ascending(std::string_view field, const Range& items, Key key) {
    const auto out_of_order = std::ranges::adjacent_find(
        items, [&key](const auto& a, const auto& b) { return !(key(a) < key(b)); });
    if (out_of_order != std::ranges::end(items)) {
        const auto index = std::ranges::distance(std::ranges::begin(items), out_of_order) + 1;
        return make_error(ErrorCode::invalid_argument,
                          "{} must be sorted with no duplicates; entry {} does not follow entry {}",
                          field, index, index - 1);
    }
    return {};
}

// ---- Decoding: readers are created with protocol_error, and so are these errors. ----

// The encoded size of an empty string16: the smallest element of a string list.
inline constexpr std::size_t kMinStringSize = sizeof(std::uint16_t);

[[nodiscard]] Result<std::string> read_string(ByteReader& in, std::size_t max_size);

template <typename Enum>
[[nodiscard]] Result<Enum> read_enum(ByteReader& in) {
    RIVET_ASSIGN_OR_RETURN(const std::uint8_t raw, in.u8());
    return static_cast<Enum>(raw);  // validate() checks the domain
}

// Reads a u32 element count and rejects it, before anything is allocated, if
// it exceeds `max` or if the remaining bytes cannot hold that many elements
// of at least `min_encoded_size` bytes each.
[[nodiscard]] Result<std::uint32_t> read_count(ByteReader& in, std::size_t max,
                                               std::size_t min_encoded_size);

template <typename T, typename ReadOne>
[[nodiscard]] Result<std::vector<T>> read_list(ByteReader& in, std::size_t max,
                                               std::size_t min_encoded_size, ReadOne read_one) {
    RIVET_ASSIGN_OR_RETURN(const std::uint32_t count, read_count(in, max, min_encoded_size));
    std::vector<T> items;
    items.reserve(count);
    for (std::uint32_t i = 0; i < count; ++i) {
        RIVET_ASSIGN_OR_RETURN(T item, read_one(in));
        items.push_back(std::move(item));
    }
    return items;
}

template <typename T, typename ReadOne>
[[nodiscard]] Result<std::optional<T>> read_optional(ByteReader& in, ReadOne read_one) {
    RIVET_ASSIGN_OR_RETURN(const bool present, in.boolean());
    if (!present) {
        return std::optional<T>();
    }
    RIVET_ASSIGN_OR_RETURN(T value, read_one(in));
    return std::optional<T>(std::move(value));
}

// ---- Encoding. ----

// Precondition: count fits in u32 (validate() bounds every list far below).
void write_count(ByteWriter& out, std::size_t count);

template <typename Enum>
void write_enum(ByteWriter& out, Enum value) {
    out.u8(static_cast<std::uint8_t>(value));
}

template <typename Range, typename WriteOne>
void write_list(ByteWriter& out, const Range& items, WriteOne write_one) {
    write_count(out, std::ranges::size(items));
    for (const auto& item : items) {
        write_one(out, item);
    }
}

template <typename T, typename WriteOne>
void write_optional(ByteWriter& out, const std::optional<T>& value, WriteOne write_one) {
    out.boolean(value.has_value());
    if (value) {
        write_one(out, *value);
    }
}

// ---- Whole bodies. ----

// Reads a body with `read`, requires every byte to be consumed and the result
// to pass validate(). Every failure is protocol_error, prefixed with `what`.
template <typename Message, typename Read>
[[nodiscard]] Result<Message> decode_body(ByteSpan body, std::string_view what, Read read) {
    ByteReader in(body, ErrorCode::protocol_error);
    Result<Message> message = read(in);
    if (!message.ok()) {
        return with_context(std::move(message).error(), what);
    }
    if (Status end = in.expect_end(); !end.ok()) {
        return with_context(std::move(end).error(), what);
    }
    if (Status valid = message->validate(); !valid.ok()) {
        return Error(ErrorCode::protocol_error,
                     std::format("{}: {}", what, valid.error().message()));
    }
    return message;
}

}  // namespace body
}  // namespace rivet::protocol
