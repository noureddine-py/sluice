#include <memory>
#include <string>

#include <gtest/gtest.h>

#include "base/try.hpp"

namespace rivet {
namespace {

Result<int> parse_positive(int v) {
    if (v <= 0) {
        return make_error(ErrorCode::invalid_argument, "value {} is not positive", v);
    }
    return v;
}

Result<int> doubled(int v) {
    RIVET_ASSIGN_OR_RETURN(const int x, parse_positive(v));
    return x * 2;
}

Status check_all(int a, int b) {
    RIVET_TRY(parse_positive(a));
    RIVET_TRY(parse_positive(b));
    return {};
}

TEST(Result, HoldsValue) {
    const Result<std::string> r = std::string("abc");
    ASSERT_TRUE(r.ok());
    EXPECT_EQ(r.value(), "abc");
    EXPECT_EQ(r->size(), 3U);
    EXPECT_EQ(r.code(), ErrorCode::ok);
}

TEST(Result, HoldsError) {
    const Result<int> r = parse_positive(-3);
    ASSERT_FALSE(r.ok());
    EXPECT_EQ(r.code(), ErrorCode::invalid_argument);
    EXPECT_EQ(r.error().message(), "value -3 is not positive");
    EXPECT_EQ(r.error().to_string(), "invalid_argument: value -3 is not positive");
    EXPECT_EQ(r.value_or(7), 7);
}

TEST(Result, WrongAccessThrowsLogicError) {
    const Result<int> failed = parse_positive(0);
    EXPECT_THROW((void)failed.value(), BadResultAccess);
    const Result<int> good = 1;
    EXPECT_THROW((void)good.error(), BadResultAccess);
    const Status ok;
    EXPECT_THROW((void)ok.error(), BadResultAccess);
}

TEST(Result, DefaultConstructedIsAnInternalError) {
    const Result<std::string> r;
    ASSERT_FALSE(r.ok());
    EXPECT_EQ(r.code(), ErrorCode::internal);
    EXPECT_THROW((void)r.value(), BadResultAccess);
}

TEST(Result, SupportsMoveOnlyValues) {
    Result<std::unique_ptr<int>> r = std::make_unique<int>(5);
    ASSERT_TRUE(r.ok());
    const std::unique_ptr<int> owned = std::move(r).value();
    EXPECT_EQ(*owned, 5);
}

TEST(Result, AssignOrReturnPropagatesErrorAndValue) {
    EXPECT_EQ(doubled(4).value(), 8);
    const Result<int> failed = doubled(-1);
    EXPECT_EQ(failed.code(), ErrorCode::invalid_argument);
}

TEST(Status, TryStopsAtFirstFailure) {
    EXPECT_TRUE(check_all(1, 2).ok());
    const Status s = check_all(1, -2);
    ASSERT_FALSE(s.ok());
    EXPECT_EQ(s.error().message(), "value -2 is not positive");
}

TEST(Error, WithContextKeepsCode) {
    const Error e = with_context(Error(ErrorCode::io_error, "EIO"), "sync segment 7");
    EXPECT_EQ(e.code(), ErrorCode::io_error);
    EXPECT_EQ(e.message(), "sync segment 7: EIO");
}

TEST(ErrorCode, NamesAreStableAndUnknownCodesPrintable) {
    EXPECT_EQ(to_string(ErrorCode::offset_out_of_range), "offset_out_of_range");
    EXPECT_EQ(to_string(ErrorCode::fenced), "fenced");
    EXPECT_EQ(to_string(error_code_from_wire(9999)), "unknown_error");
    // Wire values are part of the protocol contract.
    EXPECT_EQ(static_cast<int>(ErrorCode::corrupt_data), 20);
    EXPECT_EQ(static_cast<int>(ErrorCode::fenced), 40);
    EXPECT_EQ(static_cast<int>(ErrorCode::protocol_error), 50);
}

}  // namespace
}  // namespace rivet
