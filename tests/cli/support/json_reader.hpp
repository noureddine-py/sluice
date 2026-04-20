#pragma once

// A small strict JSON reader for checking rivetctl's --json output in tests:
// objects, arrays, strings (with \uXXXX escapes; code points up to 0xFF
// become one byte, as rivetctl escapes bytes), integers, booleans and null.
// Anything else, including trailing text, is a parse failure.

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace rivet::test {

struct JsonMember;

struct JsonValue {
    enum class Type : std::uint8_t { null, boolean, number, string, array, object };

    Type type = Type::null;
    bool boolean = false;
    std::string text;  // a string's value, or a number's digits
    std::vector<JsonValue> items;
    // In document order. A named struct rather than std::pair: a vector may
    // hold a type that is still incomplete here, but naming
    // std::pair<std::string, JsonValue> instantiates the pair while JsonValue
    // is incomplete, which Clang with libstdc++ rejects.
    std::vector<JsonMember> members;

    [[nodiscard]] bool is(Type t) const noexcept { return type == t; }
    [[nodiscard]] bool has(std::string_view key) const;
    // The member `key`, or a null value if there is none.
    [[nodiscard]] const JsonValue& operator[](std::string_view key) const;
    [[nodiscard]] std::uint64_t u64() const;
    [[nodiscard]] std::int64_t i64() const;
    // Member names in order.
    [[nodiscard]] std::vector<std::string> keys() const;
};

struct JsonMember {
    std::string name;
    JsonValue value;
};

[[nodiscard]] std::optional<JsonValue> parse_json(std::string_view text);

}  // namespace rivet::test
