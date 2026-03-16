// The JSON writer behind rivet-admin's machine-readable output.

#include "operations/json_writer.hpp"

#include <limits>

#include <gtest/gtest.h>

namespace rivet::operations {
namespace {

TEST(JsonWriterTest, Base64MatchesRfc4648Vectors) {
    const std::vector<std::pair<std::string, std::string>> vectors{{"", ""},
                                                                   {"f", "Zg=="},
                                                                   {"fo", "Zm8="},
                                                                   {"foo", "Zm9v"},
                                                                   {"foob", "Zm9vYg=="},
                                                                   {"fooba", "Zm9vYmE="},
                                                                   {"foobar", "Zm9vYmFy"}};
    for (const auto& [plain, encoded] : vectors) {
        EXPECT_EQ(base64_encode(as_bytes(plain)), encoded) << plain;
    }
}

TEST(JsonWriterTest, RealsRoundTripAndNonFiniteValuesBecomeNull) {
    std::string out;
    JsonWriter w(out);
    w.begin_array().real(0.1).real(1e21).real(-2.5).real(std::numeric_limits<double>::quiet_NaN());
    w.real(std::numeric_limits<double>::infinity()).end_array();
    EXPECT_EQ(out, "[0.1,1e+21,-2.5,null,null]");
}

TEST(JsonWriterTest, SeparatesMembersAndEscapesStrings) {
    std::string out;
    JsonWriter w(out);
    w.begin_object();
    w.key("a").number(std::uint64_t{1});
    w.key("b").begin_array().string("x\"y\\z\n").null().boolean(false).number(std::int64_t{-2});
    w.end_array();
    w.key("c").begin_object().end_object();
    w.key("bytes\x01\xC3").string("\x7F");
    w.end_object();
    EXPECT_EQ(out,
              "{\"a\":1,\"b\":[\"x\\\"y\\\\z\\n\",null,false,-2],\"c\":{},"
              "\"bytes\\u0001\\u00c3\":\"\\u007f\"}");
}

}  // namespace
}  // namespace rivet::operations
