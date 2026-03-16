#pragma once

// A small streaming JSON writer for rivet-admin's machine-readable output.
// The caller drives the structure (begin/end, key, value); the writer adds
// separators and escapes strings. Bytes outside printable ASCII are written
// as \u00XX, one escape per byte, so the output is always valid JSON even
// for non-UTF-8 names; binary payloads are base64-encoded by the caller.

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "base/bytes.hpp"

namespace rivet::operations {

class JsonWriter {
  public:
    explicit JsonWriter(std::string& out) noexcept : out_(&out) {}

    JsonWriter& begin_object();
    JsonWriter& end_object();
    JsonWriter& begin_array();
    JsonWriter& end_array();
    JsonWriter& key(std::string_view name);

    JsonWriter& string(std::string_view value);
    JsonWriter& number(std::uint64_t value);
    JsonWriter& number(std::int64_t value);
    // Shortest round-trip form; NaN and infinities, which JSON cannot
    // represent, are written as null.
    JsonWriter& real(double value);
    JsonWriter& boolean(bool value);
    JsonWriter& null();
    // A base64 string of `data` (RFC 4648, with padding).
    JsonWriter& base64(ByteSpan data);

  private:
    void separate();

    std::string* out_;
    std::vector<bool> has_members_;  // one per open object or array
    bool after_key_ = false;
};

// RFC 4648 base64 with padding.
[[nodiscard]] std::string base64_encode(ByteSpan data);

}  // namespace rivet::operations
