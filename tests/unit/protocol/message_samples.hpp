#pragma once

// Table-driven checks shared by the message-body tests. A Sample erases a
// message's type, so one table can hold every message of an area, and each
// check runs over the whole table.

#include <functional>
#include <string>
#include <utility>
#include <vector>

#include <rivet/error.hpp>

#include "base/bytes.hpp"

namespace rivet::protocol::test {

struct Sample {
    std::string name;
    std::function<Status()> validate;
    std::function<Bytes()> encode;  // unchecked: invalid samples encode too
    std::function<Status(ByteSpan)> decode;
    // Decodes `body` and reports whether the result equals the sampled value.
    std::function<Result<bool>(ByteSpan)> decodes_to_sample;
};

template <typename Message>
Sample sample(std::string name, Message message) {
    return Sample{
        .name = std::move(name),
        .validate = [message] { return message.validate(); },
        .encode =
            [message] {
                Bytes out;
                ByteWriter w(out);
                message.encode(w);
                return out;
            },
        .decode = [](ByteSpan body) -> Status {
            Result<Message> decoded = Message::decode(body);
            if (!decoded.ok()) {
                return std::move(decoded).error();
            }
            return {};
        },
        .decodes_to_sample = [message](ByteSpan body) -> Result<bool> {
            Result<Message> decoded = Message::decode(body);
            if (!decoded.ok()) {
                return std::move(decoded).error();
            }
            return *decoded == message;
        },
    };
}

// Pairs of samples exactly at a limit and one past it, built by `make(n)`:
// the first table must round-trip, the second must be rejected.
struct LimitTable {
    std::vector<Sample> at_limit;
    std::vector<Sample> over_limit;

    template <typename Make>
    void add(const std::string& name, std::size_t limit, Make make) {
        at_limit.push_back(sample(name + " at limit " + std::to_string(limit), make(limit)));
        over_limit.push_back(
            sample(name + " over limit " + std::to_string(limit), make(limit + 1)));
    }
};

// Each sample validates, and decoding its encoding yields an equal value.
void expect_round_trips(const std::vector<Sample>& samples);

// Every strict prefix of each encoding up to `max_prefix_checked_size` bytes,
// and every encoding with one extra byte, is rejected with protocol_error.
void expect_exact_length(const std::vector<Sample>& samples,
                         std::size_t max_prefix_checked_size = 2048);

// Each sample fails validate() with invalid_argument, and its unchecked
// encoding fails to decode with protocol_error.
void expect_rejected(const std::vector<Sample>& samples);

// Each sample encodes to a body ending in an empty list. Replacing that count
// with hostile values must fail with protocol_error, with no allocation of
// more than a few hundred bytes.
void expect_hostile_counts_rejected(const std::vector<Sample>& samples);

}  // namespace rivet::protocol::test
