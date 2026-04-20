#include "cli/support/json_reader.hpp"

#include <charconv>

namespace rivet::test {
namespace {

class Parser {
  public:
    explicit Parser(std::string_view text) : text_(text) {}

    std::optional<JsonValue> document() {
        std::optional<JsonValue> v = value();
        skip_space();
        if (!v || pos_ != text_.size()) {
            return std::nullopt;
        }
        return v;
    }

  private:
    void skip_space() {
        while (pos_ < text_.size()
               && (text_[pos_] == ' ' || text_[pos_] == '\n' || text_[pos_] == '\t'
                   || text_[pos_] == '\r')) {
            ++pos_;
        }
    }

    bool consume(std::string_view word) {
        if (text_.substr(pos_, word.size()) == word) {
            pos_ += word.size();
            return true;
        }
        return false;
    }

    std::optional<JsonValue> value() {
        skip_space();
        if (pos_ >= text_.size()) {
            return std::nullopt;
        }
        JsonValue v;
        const char c = text_[pos_];
        if (c == '{') {
            return object();
        }
        if (c == '[') {
            return array();
        }
        if (c == '"') {
            std::optional<std::string> s = string();
            if (!s) {
                return std::nullopt;
            }
            v.type = JsonValue::Type::string;
            v.text = std::move(*s);
            return v;
        }
        if (consume("true") || consume("false")) {
            v.type = JsonValue::Type::boolean;
            v.boolean = text_[pos_ - 1] == 'e' && text_[pos_ - 2] == 'u';
            return v;
        }
        if (consume("null")) {
            return v;
        }
        const std::size_t start = pos_;
        if (text_[pos_] == '-') {
            ++pos_;
        }
        while (pos_ < text_.size() && text_[pos_] >= '0' && text_[pos_] <= '9') {
            ++pos_;
        }
        if (pos_ == start || (pos_ == start + 1 && text_[start] == '-')) {
            return std::nullopt;
        }
        v.type = JsonValue::Type::number;
        v.text = std::string(text_.substr(start, pos_ - start));
        return v;
    }

    std::optional<std::string> string() {
        ++pos_;  // the opening quote
        std::string out;
        while (pos_ < text_.size()) {
            const char c = text_[pos_++];
            if (c == '"') {
                return out;
            }
            if (static_cast<unsigned char>(c) < 0x20) {
                return std::nullopt;  // control characters must be escaped
            }
            if (c != '\\') {
                out += c;
                continue;
            }
            if (pos_ >= text_.size()) {
                return std::nullopt;
            }
            const char e = text_[pos_++];
            switch (e) {
                case '"':
                case '\\':
                case '/':
                    out += e;
                    break;
                case 'n':
                    out += '\n';
                    break;
                case 't':
                    out += '\t';
                    break;
                case 'r':
                    out += '\r';
                    break;
                case 'b':
                    out += '\b';
                    break;
                case 'f':
                    out += '\f';
                    break;
                case 'u': {
                    unsigned code = 0;
                    const std::string_view hex = text_.substr(pos_, 4);
                    const auto [end, ec] =
                        std::from_chars(hex.data(), hex.data() + hex.size(), code, 16);
                    if (hex.size() != 4 || ec != std::errc() || end != hex.data() + 4
                        || code > 0xFF) {
                        return std::nullopt;
                    }
                    pos_ += 4;
                    out += static_cast<char>(code);
                    break;
                }
                default:
                    return std::nullopt;
            }
        }
        return std::nullopt;
    }

    std::optional<JsonValue> array() {
        ++pos_;
        JsonValue v;
        v.type = JsonValue::Type::array;
        skip_space();
        if (consume("]")) {
            return v;
        }
        for (;;) {
            std::optional<JsonValue> item = value();
            if (!item) {
                return std::nullopt;
            }
            v.items.push_back(std::move(*item));
            skip_space();
            if (consume("]")) {
                return v;
            }
            if (!consume(",")) {
                return std::nullopt;
            }
        }
    }

    std::optional<JsonValue> object() {
        ++pos_;
        JsonValue v;
        v.type = JsonValue::Type::object;
        skip_space();
        if (consume("}")) {
            return v;
        }
        for (;;) {
            skip_space();
            if (pos_ >= text_.size() || text_[pos_] != '"') {
                return std::nullopt;
            }
            std::optional<std::string> key = string();
            skip_space();
            if (!key || !consume(":")) {
                return std::nullopt;
            }
            std::optional<JsonValue> member = value();
            if (!member) {
                return std::nullopt;
            }
            v.members.push_back(JsonMember{.name = std::move(*key), .value = std::move(*member)});
            skip_space();
            if (consume("}")) {
                return v;
            }
            if (!consume(",")) {
                return std::nullopt;
            }
        }
    }

    std::string_view text_;
    std::size_t pos_ = 0;
};

const JsonValue& null_value() {
    static const JsonValue kNull;
    return kNull;
}

}  // namespace

bool JsonValue::has(std::string_view key) const {
    for (const auto& [name, member] : members) {
        if (name == key) {
            return true;
        }
    }
    return false;
}

const JsonValue& JsonValue::operator[](std::string_view key) const {
    for (const auto& [name, member] : members) {
        if (name == key) {
            return member;
        }
    }
    return null_value();
}

std::uint64_t JsonValue::u64() const {
    std::uint64_t v = 0;
    (void)std::from_chars(text.data(), text.data() + text.size(), v);
    return v;
}

std::int64_t JsonValue::i64() const {
    std::int64_t v = 0;
    (void)std::from_chars(text.data(), text.data() + text.size(), v);
    return v;
}

std::vector<std::string> JsonValue::keys() const {
    std::vector<std::string> out;
    out.reserve(members.size());
    for (const auto& [name, member] : members) {
        out.push_back(name);
    }
    return out;
}

std::optional<JsonValue> parse_json(std::string_view text) {
    return Parser(text).document();
}

}  // namespace rivet::test
