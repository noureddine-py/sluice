#include "operations/json_writer.hpp"

#include <cmath>
#include <format>

#include "base/assert.hpp"

namespace rivet::operations {

void JsonWriter::separate() {
    if (after_key_) {
        after_key_ = false;
        return;
    }
    if (!has_members_.empty()) {
        if (has_members_.back()) {
            out_->push_back(',');
        }
        has_members_.back() = true;
    }
}

JsonWriter& JsonWriter::begin_object() {
    separate();
    out_->push_back('{');
    has_members_.push_back(false);
    return *this;
}

JsonWriter& JsonWriter::end_object() {
    RIVET_ASSERT(!has_members_.empty() && !after_key_, "unbalanced JSON object");
    has_members_.pop_back();
    out_->push_back('}');
    return *this;
}

JsonWriter& JsonWriter::begin_array() {
    separate();
    out_->push_back('[');
    has_members_.push_back(false);
    return *this;
}

JsonWriter& JsonWriter::end_array() {
    RIVET_ASSERT(!has_members_.empty() && !after_key_, "unbalanced JSON array");
    has_members_.pop_back();
    out_->push_back(']');
    return *this;
}

JsonWriter& JsonWriter::key(std::string_view name) {
    RIVET_ASSERT(!after_key_, "two JSON keys in a row");
    string(name);
    out_->push_back(':');
    after_key_ = true;
    return *this;
}

JsonWriter& JsonWriter::string(std::string_view value) {
    separate();
    out_->push_back('"');
    for (const char c : value) {
        const auto byte = static_cast<unsigned char>(c);
        switch (c) {
            case '"':
                out_->append("\\\"");
                break;
            case '\\':
                out_->append("\\\\");
                break;
            case '\n':
                out_->append("\\n");
                break;
            case '\t':
                out_->append("\\t");
                break;
            default:
                if (byte < 0x20 || byte >= 0x7F) {
                    out_->append(std::format("\\u{:04x}", byte));
                } else {
                    out_->push_back(c);
                }
        }
    }
    out_->push_back('"');
    return *this;
}

JsonWriter& JsonWriter::number(std::uint64_t value) {
    separate();
    out_->append(std::to_string(value));
    return *this;
}

JsonWriter& JsonWriter::number(std::int64_t value) {
    separate();
    out_->append(std::to_string(value));
    return *this;
}

JsonWriter& JsonWriter::real(double value) {
    if (!std::isfinite(value)) {
        return null();
    }
    separate();
    out_->append(std::format("{}", value));
    return *this;
}

JsonWriter& JsonWriter::boolean(bool value) {
    separate();
    out_->append(value ? "true" : "false");
    return *this;
}

JsonWriter& JsonWriter::null() {
    separate();
    out_->append("null");
    return *this;
}

JsonWriter& JsonWriter::base64(ByteSpan data) {
    separate();
    out_->push_back('"');
    out_->append(base64_encode(data));
    out_->push_back('"');
    return *this;
}

std::string base64_encode(ByteSpan data) {
    static constexpr std::string_view kAlphabet =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    std::string out;
    out.reserve((data.size() + 2) / 3 * 4);
    std::size_t i = 0;
    for (; i + 3 <= data.size(); i += 3) {
        const std::uint32_t n = (std::to_integer<std::uint32_t>(data[i]) << 16U)
                                | (std::to_integer<std::uint32_t>(data[i + 1]) << 8U)
                                | std::to_integer<std::uint32_t>(data[i + 2]);
        out.push_back(kAlphabet[(n >> 18U) & 0x3FU]);
        out.push_back(kAlphabet[(n >> 12U) & 0x3FU]);
        out.push_back(kAlphabet[(n >> 6U) & 0x3FU]);
        out.push_back(kAlphabet[n & 0x3FU]);
    }
    const std::size_t rest = data.size() - i;
    if (rest > 0) {
        std::uint32_t n = std::to_integer<std::uint32_t>(data[i]) << 16U;
        if (rest == 2) {
            n |= std::to_integer<std::uint32_t>(data[i + 1]) << 8U;
        }
        out.push_back(kAlphabet[(n >> 18U) & 0x3FU]);
        out.push_back(kAlphabet[(n >> 12U) & 0x3FU]);
        out.push_back(rest == 2 ? kAlphabet[(n >> 6U) & 0x3FU] : '=');
        out.push_back('=');
    }
    return out;
}

}  // namespace rivet::operations
